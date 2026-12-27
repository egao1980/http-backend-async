(in-package #:http-backend-async)

;;; Shared I/O loop (#105). A blocking SEND with no loop bound by the caller
;;; runs on an ASYNC-IO-GROUP: one I/O thread driving one long-lived event
;;; loop, shared by every thread that sends through it (Java HttpClient's
;;; selector thread, Python's run_coroutine_threadsafe onto a loop thread).
;;; The caller submits the request with WAKE-CALL and waits on a condition
;;; variable. Connections stay pinned to that loop (LOOP-POOL-KEY), so
;;; keep-alive and HTTP/2 streams are reused across calls and threads.
;;;
;;; A group holds a vector of workers (one thread + one loop each), a loop
;;; group as Netty's EventLoopGroup (#108). A request runs on the worker with
;;; the fewest requests in flight, the lowest index on a tie: one caller stays
;;; on worker 0 (one thread, its keep-alive connections reused), concurrent
;;; callers spread. A worker's thread starts with its first request. The
;;; in-flight limits are the group's, over all its workers.
;;;
;;; Which group: a client made with :IO-LOOP :OWN (or an in-flight limit)
;;; owns one, closed by CLOSE-ASYNC-CLIENT. Any other client uses the
;;; process-wide group of its event backend class (*EVENT-BACKEND-MAKER*):
;;; HTTP:REQUEST makes a client per call, so a group per client there would
;;; be a thread per call.

(defvar *io-threads* nil
  "I/O threads (workers) of a new ASYNC-IO-GROUP: the shared groups, and a
   client's own without :IO-THREADS. NIL: DEFAULT-IO-THREADS.")

(defun %cpu-count ()
  "Online processors, or NIL when unknown."
  (let ((n (ignore-errors (sysinfo-protocol:cpu-count))))
    (and (integerp n) (plusp n) n)))

(defun default-io-threads ()
  "I/O threads per group when *IO-THREADS* is NIL: the processor count, at
   most 4 (more did not add requests/s on loopback, #108). Every Lisp, CCL
   too since event-backend-libuv 0.2.9 / event-backend-libev 0.2.5 (#113)."
  (min 4 (or (%cpu-count) 2)))

(defun %io-threads-wanted (n)
  (let ((n (or n *io-threads* (default-io-threads))))
    (check-type n (integer 1))
    n))

(defvar *io-group-start-timeout* 10
  "Seconds to wait for a new I/O thread to make its loop.")

(defvar *io-group-close-timeout* 5
  "Seconds CLOSE-ASYNC-CLIENT waits for the I/O thread to end.")

(defvar *io-worker* nil
  "The IO-WORKER whose thread this is, or NIL.")

(defparameter +io-captured-specials+
  '(http-protocol:*default-connection-pool*
    http-protocol:*default-proxy-config*
    http-protocol:*http-backend*
    http-protocol:*http-client*
    http-protocol:*max-response-header-octets*
    http-protocol:*max-interim-responses*
    http-protocol:*max-response-body-octets*
    http-protocol:*max-content-codings*
    *async-body-queue-limit*
    *strict-tls-eof*
    *retry-stale-non-idempotent*
    *pool-idle-limit*
    *probe-idle-sockets*
    *h2-max-streams-per-connection*
    *h2-stream-wait-timeout*
    *h2-max-stream-waiters*)
  "Specials a request reads when it starts. The caller's values are bound
   on the I/O thread around SEND-ASYNC, so a LET in the caller still applies.
   A value read later, from an I/O callback, is the I/O thread's global one.")

(defun %capture-specials ()
  "+IO-CAPTURED-SPECIALS+ and the caller's cl+ssl global context (as
   *CARRIED-TLS-CONTEXT*, #123) → (values symbols values) for PROGV.
   The default proxy configuration is loaded here: loaded on the I/O thread it
   would be lost with that thread's binding, and loaded again by every request (#219)."
  (ensure-default-proxy-config)
  (loop for s in +io-captured-specials+
        when (boundp s) collect s into syms and collect (symbol-value s) into vals
        finally (return (values (cons '*carried-tls-context* syms)
                                (cons (%caller-tls-context) vals)))))

;;; ---------------------------------------------------------------------------
;;; Group and worker
;;; ---------------------------------------------------------------------------

(defclass async-io-group ()
  ((lock :initform (stack-concurrency:make-lock :name "async-io-group") :reader io-group-lock)
   (cv :initform (stack-concurrency:make-condition-variable :name "async-io-group")
       :reader io-group-cv)
   (name :initarg :name :initform "shared" :reader io-group-name)
   (shared-p :initarg :shared-p :initform nil :reader io-group-shared-p
             :documentation "A process-wide group: lives until exit, so it
does not track the pools its requests use.")
   (maker :initarg :maker :reader io-group-maker
          :documentation "Thunk → EVENT-BACKEND for a new worker's loop.")
   (workers :reader io-group-workers)
   (max-in-flight :initarg :max-in-flight :initform *max-in-flight*
                  :accessor io-group-max-in-flight)
   (max-in-flight-per-host :initarg :max-in-flight-per-host
                           :initform *max-in-flight-per-host*
                           :accessor io-group-max-in-flight-per-host)
   (in-flight :initform 0 :accessor io-group-in-flight)
   (per-host :initform (make-hash-table :test #'equal) :reader io-group-per-host)
   (peak-in-flight :initform 0 :accessor io-group-peak-in-flight)
   (loops-created :initform 0 :accessor io-group-loops-created)
   ;; Worker → (LOAD . SERVED): requests on it not yet released, and ever.
   ;; Here, not in IO-WORKER: a slot added to a struct breaks the workers of
   ;; a group made by an older load of this file (CCL in-process tests).
   (worker-counts :initform (make-hash-table :test (function eq))
                  :reader io-group-worker-counts)
   (closed-p :initform nil :accessor io-group-closed-p)
   (unsupported :initform nil :accessor io-group-unsupported
                :documentation "The condition that showed this event backend
cannot run a shared loop (no WAKE-CALL), or NIL."))
  (:documentation
   "One or more I/O threads, each running one event loop, that blocking
    requests are submitted to. See CLOSE-ASYNC-CLIENT, CLIENT-IO-GROUP."))

(defstruct (io-worker (:constructor %make-io-worker (group index)))
  group
  index
  (state :new)                          ; :new :starting :running :closing :closed :dead :failed
  thread
  event-backend
  event-loop
  (calls '())                           ; IO-CALLs that still hold the loop
  (pools '())                           ; pools its requests used
  start-error)

(defmethod initialize-instance :after ((group async-io-group) &key (size 1))
  (check-type size (integer 1))
  (setf (slot-value group 'workers)
        (coerce (loop for i below size collect (%make-io-worker group i))
                'simple-vector)))

(defmethod print-object ((group async-io-group) stream)
  (print-unreadable-object (group stream :type t :identity t)
    (format stream "~A in-flight ~D~:[~; closed~]"
            (io-group-name group) (io-group-in-flight group)
            (io-group-closed-p group))))

(defun io-group-io-threads (group)
  "How many I/O threads (workers) GROUP has; each starts with its first
   request."
  (length (io-group-workers group)))

(defun %worker-counts (worker)
  "WORKER's (LOAD . SERVED) cons. Call with the group lock held."
  (let ((table (io-group-worker-counts (io-worker-group worker))))
    (or (gethash worker table)
        (setf (gethash worker table) (cons 0 0)))))

(defun io-worker-load (worker) (car (%worker-counts worker)))

(defun io-worker-served (worker)
  "Requests ever placed on WORKER."
  (cdr (%worker-counts worker)))

(defun %group-pick-worker (group)
  "The worker with the fewest requests in flight, the lowest index on a tie.
   Call with the group lock held."
  (let ((best nil))
    (loop for w across (io-group-workers group)
          when (or (null best) (< (io-worker-load w) (io-worker-load best)))
            do (setf best w))
    best))


(defun %worker-alive-p (worker)
  (let ((th (io-worker-thread worker)))
    (and th (stack-concurrency:thread-alive-p th))))

(defun %io-worker-main (worker)
  "Body of an I/O thread: make the loop, report ready, run it until closed.
   A condition that escapes RUN ends the thread (the requests on it fail
   with IO-LOOP-ERROR); the next request starts a new one."
  (let* ((group (io-worker-group worker))
         (lock (io-group-lock group))
         (eb nil)
         (el nil)
         (phase :start)
         (cause nil))
    (unwind-protect
         (handler-case
             (progn
               (setf eb (funcall (io-group-maker group))
                     el (make-event-loop eb))
               ;; A backend without WAKE-CALL cannot take work from other
               ;; threads: this signals, and the group falls back.
               (event-protocol:wake-call eb el (lambda ()))
               (stack-concurrency:with-lock (lock)
                 (incf (io-group-loops-created group))
                 (setf (io-worker-event-backend worker) eb
                       (io-worker-event-loop worker) el
                       ;; closed while it started: end at once
                       (io-worker-state worker) (if (io-group-closed-p group)
                                                    :closing
                                                    :running)
                       phase :run)
                 (stack-concurrency:condition-broadcast (io-group-cv group)))
               (with-event-backend (eb)
                 (with-event-loop-var (el)
                   (let ((*io-worker* worker))
                     (loop until (member (io-worker-state worker) '(:closing :closed))
                           do (event-protocol:run eb el :stop-when-idle nil)))))
               (setf phase :done))
           (serious-condition (c)
             (setf cause c)))
      (%io-worker-exit worker eb el phase cause))))

(defun %io-worker-exit (worker eb el phase cause)
  "The I/O thread ends. PHASE :DONE: closed cleanly; :RUN: CAUSE escaped
   RUN; :START: the loop could not be made (CAUSE). Fails what still ran on
   it, drops its pooled connections and closes its loop when that is safe."
  (let* ((group (io-worker-group worker))
         (condition (if (eq phase :run)
                        (make-condition 'io-loop-error :cause cause)
                        (make-condition 'http-client-closed-error)))
         calls pools)
    (stack-concurrency:with-lock ((io-group-lock group))
      (setf calls (io-worker-calls worker)
            pools (io-worker-pools worker)
            (io-worker-calls worker) '()
            (io-worker-pools worker) '()
            (io-worker-event-loop worker) nil
            (io-worker-event-backend worker) nil
            (io-worker-state worker) (case phase
                                       (:done :closed)
                                       (:start :failed)
                                       (t :dead)))
      (when (eq phase :start)
        (setf (io-worker-start-error worker) cause))
      (stack-concurrency:condition-broadcast (io-group-cv group)))
    (dolist (call calls)
      (ignore-errors (%call-abandon-on-exit call condition)))
    ;; After an unwind out of RUN the native loop may be mid-iteration:
    ;; leave it (and the handles of its pooled connections) alone.
    (unless (eq phase :run)
      (when (eq phase :done)
        (dolist (pool pools)
          (ignore-errors (drop-loop-connections pool el))))
      (when el
        (ignore-errors (close-event-loop eb el))))))

(defun %worker-ensure-running (worker)
  "Start WORKER's thread unless it runs. → T when it runs; NIL when its
   event backend cannot run a shared loop (no WAKE-CALL, or no loop)."
  (let* ((group (io-worker-group worker))
         (lock (io-group-lock group))
         (deadline (+ (get-internal-real-time)
                      (* *io-group-start-timeout* internal-time-units-per-second))))
    (stack-concurrency:with-lock (lock)
      (loop
        (when (io-group-closed-p group)
          (error 'http-client-closed-error))
        (when (io-group-unsupported group)
          (return nil))
        (ecase (io-worker-state worker)
          (:running
           (when (%worker-alive-p worker)
             (return t))
           (setf (io-worker-state worker) :dead))
          (:failed
           (setf (io-group-unsupported group)
                 (or (shiftf (io-worker-start-error worker) nil) t)
                 (io-worker-state worker) :new)
           (return nil))
          ((:new :dead)
           (setf (io-worker-state worker) :starting
                 (io-worker-thread worker)
                 (stack-concurrency:make-thread (lambda () (%io-worker-main worker))
                                                :name (format nil "http-backend-async io ~A/~D"
                                                              (io-group-name group)
                                                              (io-worker-index worker)))))
          ((:starting :closing :closed)
           (let ((left (/ (- deadline (get-internal-real-time))
                          internal-time-units-per-second)))
             (when (<= left 0)
               (error 'io-loop-error
                      :message "the client's I/O thread did not start in time"))
             (stack-concurrency:condition-wait (io-group-cv group) lock :timeout (min left 0.5)))))))))

(defun %worker-submit (worker fn &key call pool)
  "Run FN on WORKER's loop thread (WAKE-CALL). CALL, when given, is tracked
   until it finishes, so a dying thread fails it; POOL is dropped with the
   loop. Signals HTTP-CLIENT-CLOSED-ERROR when the worker no longer runs."
  (let ((group (io-worker-group worker)))
    (stack-concurrency:with-lock ((io-group-lock group))
      (unless (eq (io-worker-state worker) :running)
        (error (if (or (io-group-closed-p group)
                       (eq (io-worker-state worker) :closing))
                   'http-client-closed-error
                   'io-loop-error)))
      (when call (push call (io-worker-calls worker)))
      (when (and pool
                 (not (io-group-shared-p group))
                 (not (member pool (io-worker-pools worker))))
        (push pool (io-worker-pools worker)))
      (event-protocol:wake-call (io-worker-event-backend worker)
                                (io-worker-event-loop worker)
                                fn))))

(defun %worker-post (worker fn)
  "Like %WORKER-SUBMIT for clean-up work: NIL, not an error, once the worker
   has stopped. On the I/O thread itself FN runs at once."
  (if (eq *io-worker* worker)
      (progn (funcall fn) t)
      (handler-case (progn (%worker-submit worker fn) t)
        (http-connection-error () nil))))

;;; ---------------------------------------------------------------------------
;;; In-flight limit
;;; ---------------------------------------------------------------------------

(defun %request-host-key (request)
  (let ((uri (ignore-errors (quri:uri (http-request-url request)))))
    (if uri
        (format nil "~(~A~)://~(~A~):~A" (quri:uri-scheme uri) (quri:uri-host uri)
                (or (quri:uri-port uri) ""))
        "")))

(defun %acquire-slot (group host &optional token)
  "Wait for an in-flight slot of GROUP for HOST. Never fails for the limit;
   HTTP-CLIENT-CLOSED-ERROR once GROUP is closed, the reason of TOKEN (a cancel
   token or NIL) within a second of its cancel."
  (let ((lock (io-group-lock group))
        (per-host (io-group-per-host group)))
    (stack-concurrency:with-lock (lock)
      (loop
        (event-protocol:check-cancel token)
        (when (io-group-closed-p group)
          (error 'http-client-closed-error))
        (let ((max (io-group-max-in-flight group))
              (max-host (io-group-max-in-flight-per-host group)))
          (when (and (or (null max) (< (io-group-in-flight group) max))
                     (or (null max-host) (< (gethash host per-host 0) max-host)))
            (incf (io-group-in-flight group))
            (incf (gethash host per-host 0))
            (setf (io-group-peak-in-flight group)
                  (max (io-group-peak-in-flight group) (io-group-in-flight group)))
            (return t)))
        (stack-concurrency:condition-wait (io-group-cv group) lock :timeout 1)))))

(defun %release-slot (group host)
  (stack-concurrency:with-lock ((io-group-lock group))
    (decf (io-group-in-flight group))
    (when (<= (decf (gethash host (io-group-per-host group) 0)) 0)
      (remhash host (io-group-per-host group)))
    (stack-concurrency:condition-broadcast (io-group-cv group))))

;;; ---------------------------------------------------------------------------
;;; One blocking attempt on a group
;;; ---------------------------------------------------------------------------

(defstruct (await-cell (:constructor %make-await ())
                       (:conc-name %await-)
                       (:copier nil))
  "A one-shot result: one thread delivers a value or an error, once; another
   waits for it (#186)."
  (lock (stack-concurrency:make-lock :name "await-cell"))
  (cv (stack-concurrency:make-condition-variable :name "await-cell"))
  (done-p nil)
  value
  error)

(defun %await-deliver (cell value error)
  "Give CELL its VALUE or ERROR and wake the waiter. T the first time; NIL
   when CELL already has one (the later delivery is dropped)."
  (stack-concurrency:with-lock ((%await-lock cell))
    (unless (%await-done-p cell)
      (setf (%await-value cell) value
            (%await-error cell) error
            (%await-done-p cell) t)
      (stack-concurrency:condition-notify (%await-cv cell))
      t)))

(defun %await-wait (cell &key alive-p)
  "Block until CELL is delivered => its value and its error. ALIVE-P, when
   given, is called about once a second while waiting: NIL means the thread
   that would deliver has died, and CELL fails with IO-LOOP-ERROR."
  (stack-concurrency:with-lock ((%await-lock cell))
    (loop until (%await-done-p cell)
          do (stack-concurrency:condition-wait (%await-cv cell) (%await-lock cell)
                                               :timeout (and alive-p 1))
             (unless (or (%await-done-p cell) (null alive-p) (funcall alive-p))
               (setf (%await-error cell) (make-condition 'io-loop-error)
                     (%await-done-p cell) t)))
    (values (%await-value cell) (%await-error cell))))

(defstruct (io-call (:constructor %make-io-call))
  (cell (%make-await))                  ; the caller's result
  group
  worker
  host
  (slot-p nil)                          ; holds an in-flight slot
  (counted-p nil)                       ; counted in its worker's load
  handle
  timer
  feed                                  ; live body still streaming
  (abandoned nil))

(declaim (inline io-call-done))
(defun io-call-done (call)
  (%await-done-p (io-call-cell call)))

(defun %group-take-worker (group &optional call)
  "A running worker of GROUP for CALL (an IO-CALL, counted on the worker
   until %CALL-RELEASE; NIL: a WebSocket connect, not counted). Starts its
   thread if needed. Signals HTTP-CLIENT-CLOSED-ERROR once GROUP is closed,
   IO-LOOP-ERROR when the thread cannot start."
  (let ((worker (stack-concurrency:with-lock ((io-group-lock group))
                  (when (io-group-closed-p group)
                    (error 'http-client-closed-error))
                  (let ((w (%group-pick-worker group)))
                    (incf (cdr (%worker-counts w)))
                    (when call
                      (incf (car (%worker-counts w)))
                      (setf (io-call-worker call) w
                            (io-call-counted-p call) t))
                    w))))
    (unless (%worker-ensure-running worker)
      (error 'io-loop-error
             :message "the event backend cannot run a shared I/O loop"))
    worker))

(defun %call-finish (call &key result err)
  "Deliver RESULT or ERR to the waiting caller, once."
  (%await-deliver (io-call-cell call) result err))

(defun %call-release (call)
  "CALL no longer holds the loop: free its slot, stop tracking it. Idempotent,
   any thread."
  (let ((group (io-call-group call))
        (worker (io-call-worker call))
        (had nil))
    (stack-concurrency:with-lock ((io-group-lock group))
      (setf had (shiftf (io-call-slot-p call) nil))
      (when worker
        (when (shiftf (io-call-counted-p call) nil)
          (decf (car (%worker-counts worker))))
        (setf (io-worker-calls worker) (delete call (io-worker-calls worker)))))
    (when had
      (%release-slot group (io-call-host call)))))

(defun %call-stop-on-loop (call backend)
  "On the loop: end CALL's request and its timer (no-op once complete)."
  (let ((worker (io-call-worker call)))
    (when-let ((tm (shiftf (io-call-timer call) nil)))
      (ignore-errors (cancel (io-worker-event-backend worker) tm)))
    (when-let ((h (io-call-handle call)))
      (when (typep h 'async-request-handle)
        (ignore-errors (cancel-request backend h))))))

(defun %call-abandon-on-exit (call condition)
  "The I/O thread ends: fail CALL's waiter, end its streamed body."
  (%call-finish call :err condition)
  (when-let ((feed (io-call-feed call)))
    (ignore-errors (async-body-abort feed condition)))
  (%call-release call))

(defun %preload-for-request (client request)
  "Load what REQUEST may need on first use (http2/client for a URL that may use
   h2), so the I/O thread does not."
  (let ((url (http-request-url request)))
    (when (and (stringp url)
               (request-may-use-h2-pool-p
                (and (>= (length url) 6) (string-equal "https:" url :end2 6))
                (ignore-errors (effective-http-version client request))))
      (ensure-http2))))

(defun %send-on-group (group backend client request &key timeout-seconds)
  "One attempt of a blocking SEND on GROUP. → HTTP-RESPONSE, or signals the
   request's condition, as %AWAIT-SEND-ASYNC does. :WANT-STREAM T returns at
   the headers; the I/O loop feeds the body, the caller reads it."
  (let* ((host (%request-host-key request))
         (want-stream-p (http-request-want-stream request))
         ;; Resolved here: a pool made lazily lands in the caller's binding of
         ;; *DEFAULT-CONNECTION-POOL*, not in the I/O thread's.
         (pool (effective-connection-pool client))
         (call (%make-io-call :group group :host host))
         (worker nil)
         (returned nil))
    ;; Optional systems load here, on the caller's thread: an ASDF load on
    ;; the I/O thread would stall every request on the loop (#107).
    (%preload-for-request client request)
    (multiple-value-bind (syms vals) (%capture-specials)
      (%acquire-slot group host (http-request-token request))
      (setf (io-call-slot-p call) t)
      ;; The worker is picked once the slot is held: its load is then what
      ;; runs on it, not what waits for the limit.
      (setf worker (handler-bind ((error (lambda (e)
                                           (declare (ignore e))
                                           (%call-release call))))
                     (%group-take-worker group call)))
      (labels ((on-body-finished ()
                 ;; Any thread: the body ended (EOF, error, CLOSE by the reader).
                 (setf (io-call-feed call) nil)
                 (%worker-post worker (lambda () (%call-stop-on-loop call backend)))
                 (%call-release call))
               (on-response (res)
                 (let ((feed (and want-stream-p
                                  (streamp (response-body res))
                                  (typep (io-call-handle call) 'async-request-handle)
                                  (async-request-body-feed (io-call-handle call)))))
                   (cond
                     ((and feed (async-body-watch-finish feed #'on-body-finished))
                      (setf (io-call-feed call) feed))
                     (t
                      (when-let ((tm (shiftf (io-call-timer call) nil)))
                        (ignore-errors (cancel (io-worker-event-backend worker) tm)))
                      (%call-release call)))
                   (unless (%call-finish call :result res)
                     ;; The caller already gave up: give the connection back.
                     (%discard-response-body res))))
               (on-fail (c)
                 (when (%call-finish call :err c)
                   (%call-stop-on-loop call backend)
                   (%call-release call)))
               (on-total-timeout ()
                 (setf (io-call-timer call) nil)
                 (let ((c (make-condition
                           'http-timeout-error
                           :message (format nil "sync await timed out after ~,1F s"
                                            timeout-seconds))))
                   (cond
                     ((not (io-call-done call)) (on-fail c))
                     ;; Streaming past the headers: end the body with it.
                     ((io-call-feed call)
                      (async-body-abort (io-call-feed call) c)
                      (%call-stop-on-loop call backend)))))
               (start ()
                 ;; On the loop thread.
                 (when (io-call-abandoned call)
                   (%call-release call)
                   (return-from start))
                 (progv syms vals
                   (handler-case
                       (let ((eb (io-worker-event-backend worker))
                             (el (io-worker-event-loop worker)))
                         (setf (io-call-handle call)
                               (send-async backend client request
                                           :callback #'on-response
                                           :error-callback #'on-fail))
                         (when (and timeout-seconds (not (io-call-done call)))
                           (setf (io-call-timer call)
                                 (sleep* eb el timeout-seconds
                                         :callback #'on-total-timeout))))
                     (error (e) (on-fail e))))))
        (unwind-protect
             (progn
               (handler-bind ((error (lambda (e)
                                       (declare (ignore e))
                                       (%call-release call))))
                 (%worker-submit worker #'start :call call :pool pool))
               (multiple-value-bind (result err)
                   (%await-wait (io-call-cell call)
                                :alive-p (lambda () (%worker-alive-p worker)))
                 (when err
                   (error err))
                 (setf returned t)
                 result))
          (unless returned
            ;; Unwound before the request ended (an interrupt, a throw), or
            ;; it failed: stop it on the loop.
            (setf (io-call-abandoned call) t)
            (unless (io-call-done call)
              (%worker-post worker (lambda () (%call-stop-on-loop call backend)))
              (%call-release call))))))))

;;; ---------------------------------------------------------------------------
;;; Which group a client uses
;;; ---------------------------------------------------------------------------

(defvar *shared-io-groups* (make-hash-table :test #'eq)
  "Event backend class → the process-wide ASYNC-IO-GROUP of that backend.")

(defvar *owned-io-groups* '()
  "Groups clients own, for SHUTDOWN-IO-GROUPS.")

(defvar *io-groups-guard* (stack-concurrency:make-lock :name "http-backend-async io groups"))

(defun %shared-io-group ()
  "The process-wide group for *EVENT-BACKEND-MAKER*'s backend class, made on
   first use; NIL without a maker."
  (let ((maker *event-backend-maker*))
    (when maker
      (let ((class (class-of (funcall maker))))
        (stack-concurrency:with-lock (*io-groups-guard*)
          (let ((g (gethash class *shared-io-groups*)))
            (if (and g (not (io-group-closed-p g)))
                g
                (setf (gethash class *shared-io-groups*)
                      (make-instance 'async-io-group
                                     :name (string-downcase (class-name class))
                                     :shared-p t
                                     :size (%io-threads-wanted nil)
                                     :maker maker)))))))))

(defun make-async-io-group (&key (name "client") (maker *event-backend-maker*)
                              (io-threads nil)
                              (max-in-flight *max-in-flight*)
                              (max-in-flight-per-host *max-in-flight-per-host*))
  "A new ASYNC-IO-GROUP of IO-THREADS workers (NIL: *IO-THREADS*, else
   DEFAULT-IO-THREADS). A worker's I/O thread starts with the first request
   it gets. MAKER (→ EVENT-BACKEND) is read now. CLOSE-IO-GROUP ends it."
  (setf io-threads (%io-threads-wanted io-threads))
  (check-type max-in-flight (or null (integer 1)))
  (check-type max-in-flight-per-host (or null (integer 1)))
  (unless maker
    (error 'http-error
           :message "No event backend: bind *event-backend-maker* before making an I/O group"))
  (let ((g (make-instance 'async-io-group
                          :name name :maker maker :size io-threads
                          :max-in-flight max-in-flight
                          :max-in-flight-per-host max-in-flight-per-host)))
    (stack-concurrency:with-lock (*io-groups-guard*)
      (push g *owned-io-groups*))
    g))

(defun %usable-io-group (client request)
  "CLIENT's group when a blocking REQUEST can run on it (its first I/O thread
   runs or starts now), else NIL: no *EVENT-BACKEND-MAKER*, or an event
   backend that cannot run a shared loop. The caller then runs a loop of its
   own."
  (declare (ignore request))
  (let ((group (client-io-group client)))
    (and group
         (%worker-ensure-running (svref (io-group-workers group) 0))
         group)))

(defun client-io-group (client)
  "The ASYNC-IO-GROUP CLIENT's blocking requests run on: its own (made with
   :IO-LOOP :OWN) or the shared one of the event backend. NIL when there is
   no *EVENT-BACKEND-MAKER*. CLIENT may be a WS-CLIENT (blocking WS connect),
   which has no defaults: the shared group."
  (let ((defaults (and (typep client 'http-protocol:http-client)
                       (http-client-defaults client))))
    (or (getf defaults :io-group)
        (%shared-io-group))))

(defun close-io-group (group)
  "Stop GROUP: requests in flight and waiting fail with
   HTTP-CLIENT-CLOSED-ERROR, the I/O threads end, their loops close and
   their pooled connections are closed. Idempotent."
  (let (running)
    (stack-concurrency:with-lock ((io-group-lock group))
      (setf (io-group-closed-p group) t)
      (loop for w across (io-group-workers group)
            do (case (io-worker-state w)
                 (:running (setf (io-worker-state w) :closing) (push w running))
                 ((:new :dead) (setf (io-worker-state w) :closed))))
      (stack-concurrency:condition-broadcast (io-group-cv group)))
    (stack-concurrency:with-lock (*io-groups-guard*)
      (setf *owned-io-groups* (delete group *owned-io-groups*)))
    (dolist (w running)
      (let ((eb (io-worker-event-backend w))
            (el (io-worker-event-loop w)))
        (when (and eb el)
          (if (eq *io-worker* w)
              (stop eb el)
              (handler-case
                  (event-protocol:wake-call eb el (lambda () (stop eb el)))
                (error () nil))))))
    (dolist (w running)
      (let ((th (io-worker-thread w)))
        (when (and th (not (eq th (stack-concurrency:current-thread))))
          (let ((end (+ (get-internal-real-time)
                        (* *io-group-close-timeout* internal-time-units-per-second))))
            (loop while (and (stack-concurrency:thread-alive-p th)
                             (< (get-internal-real-time) end))
                  do (sleep 0.01))))))
    group))

(defun close-async-client (client)
  "Close CLIENT's own I/O group (made with :IO-LOOP :OWN): its requests in
   flight fail with HTTP-CLIENT-CLOSED-ERROR, its thread ends. A client on
   the shared group: nothing to close. → CLIENT."
  (when-let ((g (getf (http-client-defaults client) :io-group)))
    (close-io-group g))
  client)

(defmethod backend-close-client ((backend async-backend) client)
  (close-async-client client))

(defun shutdown-io-groups ()
  "Close every I/O group, shared and owned. Runs at process exit and before
   the image is saved; the next blocking request starts a new shared group."
  (let (groups)
    (stack-concurrency:with-lock (*io-groups-guard*)
      (setf groups (append (loop for g being the hash-values of *shared-io-groups*
                                 collect g)
                           *owned-io-groups*))
      (clrhash *shared-io-groups*)
      (setf *owned-io-groups* '()))
    (dolist (g groups)
      (ignore-errors (close-io-group g)))
    (length groups)))

;;; At exit, and before the image is saved (#114): SBCL will not save with
;;; an I/O thread running. The saved image starts a new shared group with
;;; its first blocking request; a client's own group stays closed.
;;; Exit goes through process-protocol on every Lisp; save hooks stay per
;;; Lisp (uiop:dump-image saves through the Lisp's own save).
(when (process-protocol:exit-hooks-supported-p)
  (process-protocol:add-exit-hook 'shutdown-io-groups))

#+sbcl (pushnew 'shutdown-io-groups sb-ext:*save-hooks*)

#+ccl (pushnew 'shutdown-io-groups ccl:*save-exit-functions*)

#-(or sbcl ccl) (uiop:register-image-dump-hook 'shutdown-io-groups)
