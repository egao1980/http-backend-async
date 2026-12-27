(in-package #:http-backend-async)

;;; Async http-protocol backend. One HTTP backend × N event-protocol loops.
;;; Carrier disposition: rejected (hard-wires cl-async/libuv). Thin rewrite here.
;;; Nonblocking TCP connect + register-io; HTTPS via cl+ssl socket-BIO pumped
;;; with WANT_READ/WANT_WRITE (no blocking ensure-ssl-funcall on the loop).

(defvar *event-backend-maker* nil
  "Thunk → EVENT-BACKEND. Tests/CI bind this to libuv or libev maker.")

;; In-flight limits of an ASYNC-IO-GROUP (io-group.lisp); here so
;; MAKE-HTTP-CLIENT compiles against them.
(defvar *max-in-flight* 64
  "Requests one ASYNC-IO-GROUP runs at once (the shared groups, and a client's
   own group without :MAX-IN-FLIGHT). More wait for a slot; they never fail
   for it. NIL: no limit.")

(defvar *max-in-flight-per-host* 16
  "Requests one ASYNC-IO-GROUP runs at once to one origin (scheme, host,
   port of the request URL). NIL: no limit.")

(defclass async-backend (http-backend ws-backend)
  ()
  (:default-initargs :name "async"))

(defmethod backend-keeps-secrets-p ((backend async-backend))
  "SECRET header values stay wrapped until the request octets are built (#54)."
  (declare (ignore backend))
  t)

(defmethod backend-drops-trace-context-p ((backend async-backend)) t)

(defmethod backend-http-versions ((backend async-backend))
  "RFC 9112 + RFC 9113: h2 by ALPN on https://, with prior knowledge (h2c, a
   forced :HTTP/2) on http://."
  (declare (ignore backend))
  '(:http/1.1 :http/2))

(defmethod make-http-client ((backend async-backend) &rest keys
                             &key (strict-tls-eof nil strict-p)
                               (retry-stale-non-idempotent nil retry-p)
                               (io-loop :shared)
                               (io-threads nil threads-p)
                               (max-in-flight nil max-p)
                               (max-in-flight-per-host nil max-host-p)
                               defaults
                             &allow-other-keys)
  "As the protocol method, plus:

   :STRICT-TLS-EOF (#94). T: a close-delimited HTTPS body (no
   Content-Length, not chunked) that ends with a TCP close and no TLS
   close_notify fails with TLS-RAGGED-EOF-ERROR. NIL: it is accepted as
   complete, as Python requests / urllib3 do. Omitted: *STRICT-TLS-EOF*,
   read when a request starts. Kept in HTTP-CLIENT-DEFAULTS, so
   :DEFAULTS (:STRICT-TLS-EOF T) says the same.

   :RETRY-STALE-NON-IDEMPOTENT (#77). T: a request of any method (POST,
   PATCH) that was written whole on a reused HTTP/1.1 socket and read EOF
   before any response octet is sent once more on a new connection, when
   its body can be sent again (not a stream). NIL: idempotent methods only.
   Omitted: *RETRY-STALE-NON-IDEMPOTENT* (NIL), read when a request starts.
   Kept in HTTP-CLIENT-DEFAULTS like :STRICT-TLS-EOF.

   :IO-LOOP (#105). :SHARED (default): blocking requests run on the
   process-wide I/O thread of the event backend. :OWN: the client gets an
   ASYNC-IO-GROUP of its own (its thread starts with the first request);
   CLOSE-ASYNC-CLIENT ends it. :MAX-IN-FLIGHT / :MAX-IN-FLIGHT-PER-HOST
   (integers, NIL: no limit) bound the requests that group runs at once,
   and imply :OWN; omitted, *MAX-IN-FLIGHT* / *MAX-IN-FLIGHT-PER-HOST*.

   :IO-THREADS (#108). How many I/O threads (one loop each) the client's
   own group runs; each starts with its first request. Implies :OWN.
   Omitted: *IO-THREADS*, else DEFAULT-IO-THREADS (cores, at most 4)."
  (check-type io-loop (member :shared :own))
  (let ((extra '()))
    (when strict-p
      (setf extra (list* :strict-tls-eof (and strict-tls-eof t) extra)))
    (when retry-p
      (setf extra (list* :retry-stale-non-idempotent (and retry-stale-non-idempotent t)
                         extra)))
    (when (or (eq io-loop :own) threads-p max-p max-host-p)
      (setf extra
            (list* :io-group
                   (make-async-io-group
                    :io-threads io-threads
                    :max-in-flight (if max-p max-in-flight *max-in-flight*)
                    :max-in-flight-per-host (if max-host-p
                                                max-in-flight-per-host
                                                *max-in-flight-per-host*))
                   extra)))
    (if extra
        (apply #'call-next-method backend
               :defaults (append extra
                                 (alexandria:remove-from-plist
                                  defaults :strict-tls-eof :retry-stale-non-idempotent
                                  :io-group))
               (alexandria:remove-from-plist
                keys :strict-tls-eof :retry-stale-non-idempotent :defaults :io-loop
                :io-threads :max-in-flight :max-in-flight-per-host))
        (apply #'call-next-method backend
               (alexandria:remove-from-plist
                keys :io-loop :io-threads :max-in-flight :max-in-flight-per-host)))))

(defun client-tls-option (client key)
  "CLIENT's :DEFAULTS value for KEY (:TLS-CONTEXT, :TLS-PEER-CHECK, :CONNECT-TO)."
  (and client (getf (http-client-defaults client) key)))

(defun client-connect-addresses (client host)
  "Addresses to dial for HOST from CLIENT's :CONNECT-TO, or NIL (resolve
   HOST). :CONNECT-TO is an alist ((\"host\" \"addr\" …) …) or a function
   of HOST → list of address strings or NIL."
  (let ((map (client-tls-option client :connect-to)))
    (cond ((null map) nil)
          ((functionp map) (funcall map host))
          (t (rest (assoc host map :test #'string-equal))))))

(defvar *pool-tags* (trivial-garbage:make-weak-hash-table :test 'eq :weakness :key)
  "TLS-CONTEXT / TLS-PEER-CHECK / CONNECT-TO object → its pool tag.")
(defvar *pool-tag-counter* 0)
(defvar *pool-tag-guard* (stack-concurrency:make-lock :name "http-backend-async pool tags"))

(defun %objects-pool-tag (objects)
  "\"\" for no OBJECTS, else a suffix naming each of them (by identity)."
  (if (null objects)
      ""
      (stack-concurrency:with-lock (*pool-tag-guard*)
        (format nil "~{|tls~D~}"
                (mapcar (lambda (o)
                          (or (gethash o *pool-tags*)
                              (setf (gethash o *pool-tags*) (incf *pool-tag-counter*))))
                        objects)))))

(defun client-pool-tag (client)
  "\"\" for a client without TLS options that verifies certificates (the
   default); otherwise a suffix that keeps its pooled connections (made
   with its own context, checks, addresses or certificate check mode)
   apart from every other client's. A connection opened with :VERIFY NIL
   or :OPTIONAL is never handed to a client that verifies (#150)."
  (let ((verify (if client (http-client-verify client) t)))
    (concatenate 'string
                 (%objects-pool-tag (loop for key in '(:tls-context :tls-peer-check :connect-to)
                                          for v = (client-tls-option client key)
                                          when v collect v))
                 (if (member verify '(t :required))
                     ""
                     (format nil "|verify-~(~A~)" verify)))))

(defun client-strict-tls-eof-p (client)
  "CLIENT's :STRICT-TLS-EOF, else *STRICT-TLS-EOF*."
  (let ((defaults (and client (http-client-defaults client))))
    (getf defaults :strict-tls-eof *strict-tls-eof*)))

(defun client-retry-stale-non-idempotent-p (client)
  "CLIENT's :RETRY-STALE-NON-IDEMPOTENT, else *RETRY-STALE-NON-IDEMPOTENT*."
  (let ((defaults (and client (http-client-defaults client))))
    (and (getf defaults :retry-stale-non-idempotent *retry-stale-non-idempotent*) t)))

(defun make-async-backend ()
  "→ a new ASYNC-BACKEND. The content codings (chipz gzip / deflate, brotli,
zstd) and TLS load with this system, so this never calls ASDF: safe inside a
running operation such as a test-op (#120). Cheap to call per request.

Signals UNSUPPORTED-IMPLEMENTATION on a Lisp whose sockets have no OS
descriptor (ABCL, #65); restart USE-VALUE returns its value instead."
  (unless (socket-fd-supported-p)
    (restart-case (error 'unsupported-implementation)
      (use-value (value)
        :report "Return another value (another HTTP backend) instead."
        :interactive (lambda ()
                       (format *query-io* "Value (evaluated): ")
                       (force-output *query-io*)
                       (list (eval (read *query-io*))))
        (return-from make-async-backend value))))
  (make-instance 'async-backend))

(defclass async-pooled-connection ()
  ((socket :initarg :socket :accessor async-conn-socket)
   (tls :initarg :tls :accessor async-conn-tls :initform nil)
   (https :initarg :https :accessor async-conn-https-p :initform nil)
   (alive :initform t :accessor async-conn-alive-p)
   (idle-timeout :initarg :idle-timeout :accessor async-conn-idle-timeout
                 :initform nil
                 :documentation "Seconds the server keeps the idle connection
(Keep-Alive: timeout=N), or NIL when it did not say.")
   (idle-limit :initarg :idle-limit :accessor async-conn-idle-limit
               :initform nil
               :documentation "Idle seconds after which the connection is not
reused when IDLE-TIMEOUT is NIL (the pool's POOL-IDLE-LIMIT), or NIL.")
   (idle-since :initform (get-internal-real-time) :accessor async-conn-idle-since)))

(defun make-async-pooled-connection (socket &key tls https idle-timeout
                                              (idle-limit *pool-idle-limit*))
  (make-instance 'async-pooled-connection
                 :socket socket :tls tls :https https
                 :idle-timeout idle-timeout
                 :idle-limit idle-limit))

(defun async-conn-reuse-limit (c)
  "Idle seconds after which C is not reused: just under the server's
   Keep-Alive timeout when it sent one, else C's IDLE-LIMIT (NIL: none)."
  (let ((timeout (async-conn-idle-timeout c)))
    (if timeout
        (keep-alive-reuse-limit timeout)
        (async-conn-idle-limit c))))

(defun async-conn-idle-expired-p (c)
  "T when C sat idle past its reuse limit (ASYNC-CONN-REUSE-LIMIT): the
   server closes it about then, or may already have closed it without saying
   when, and a request written to it reads EOF (#55, #75)."
  (let ((limit (async-conn-reuse-limit c)))
    (and limit
         (>= (/ (- (get-internal-real-time) (async-conn-idle-since c))
                internal-time-units-per-second)
             limit))))

(defmethod connection-alive-p ((c async-pooled-connection))
  "Alive if we still hold a usocket. Avoid probing the Lisp stream — on Windows
   stream/socket-receive mixing breaks keep-alive reuse (INVALID-VERSION)."
  (and (async-conn-alive-p c)
       (async-conn-socket c)
       (not (async-conn-idle-expired-p c))
       (ignore-errors (%impl-socket (async-conn-socket c)))
       ;; cleartext only: probing a TLS socket would eat its records
       (or (async-conn-tls c)
           (socket-idle-open-p (async-conn-socket c)))))

(defmethod pool-discard ((pool lru-connection-pool) (c async-pooled-connection))
  (declare (ignore pool))
  (setf (async-conn-alive-p c) nil)
  (tls-close (async-conn-tls c))
  (setf (async-conn-tls c) nil)
  (close-socket (async-conn-socket c))
  (setf (async-conn-socket c) nil)
  nil)

(defclass async-pooled-h2-connection ()
  ((socket :initarg :socket :accessor async-h2-conn-socket)
   (tls :initarg :tls :accessor async-h2-conn-tls :initform nil)
   (https :initarg :https :accessor async-h2-conn-https-p :initform nil)
   (session :initarg :session :accessor async-h2-conn-session)
   (pump :initarg :pump :accessor async-h2-conn-pump)
   (event-loop :initarg :event-loop :accessor async-h2-conn-event-loop)
   (alive :initform t :accessor async-h2-conn-alive-p))
  (:documentation
   "Pooled HTTP/2 session bound to EVENT-LOOP (libuv handles are loop-affine).
    Reuse opens a new stream on SESSION. The HTTP/1.1 writer and a second
    connection preface are never applied to this socket."))

(defun make-async-pooled-h2-connection (socket &key tls https session pump event-loop)
  (make-instance 'async-pooled-h2-connection
                 :socket socket
                 :tls tls
                 :https https
                 :session session
                 :pump pump
                 :event-loop event-loop))

(defmethod connection-alive-p ((c async-pooled-h2-connection))
  "Alive when the TLS socket, session, and loop binding are still held."
  (and (async-h2-conn-alive-p c)
       (async-h2-conn-session c)
       (async-h2-conn-pump c)
       (async-h2-conn-event-loop c)
       (async-h2-conn-socket c)
       (ignore-errors (%impl-socket (async-h2-conn-socket c)))))

(defmethod pool-discard ((pool lru-connection-pool) (c async-pooled-h2-connection))
  (declare (ignore pool))
  (setf (async-h2-conn-alive-p c) nil
        (async-h2-conn-session c) nil
        (async-h2-conn-pump c) nil)
  (tls-close (async-h2-conn-tls c))
  (setf (async-h2-conn-tls c) nil)
  (close-socket (async-h2-conn-socket c))
  (setf (async-h2-conn-socket c) nil)
  nil)

(defun h2-pool-key (key)
  "Pool key for an HTTP/2 session. The |h2 suffix keeps it off the HTTP/1.1 key."
  (concatenate 'string key "|h2"))

(defun request-may-use-h2-pool-p (https version-pref)
  "HTTPS requests that may negotiate h2, and http:// ones forced to :HTTP/2 (h2c,
   #190). Forced :http/1.1 must not be handed an h2 session."
  (if https
      (not (eq version-pref :http/1.1))
      (http2-prior-knowledge-p version-pref "http")))

(defun acquire-pooled-connection (pool key event-loop &key https version-pref)
  "Return (values CONNECTION KIND). KIND is :h2, :http/1.1, or NIL.

   NIL means the caller dials. An h2 entry is taken only from the |h2 key,
   and only when its event-loop is EQ to EVENT-LOOP. A mismatched entry is
   discarded and this returns NIL (dial fresh; do not fall through onto that
   socket). The plain key is the HTTP/1.1 path: TYPECASE accepts only
   ASYNC-POOLED-CONNECTION. An h2 object on that key is discarded.
   Forced :http/2 does not take an HTTP/1.1 entry."
  (when (and pool (request-may-use-h2-pool-p https version-pref))
    (let ((h2 (pool-acquire pool (h2-pool-key key))))
      (when (typep h2 'h2-mux)
        (setf (h2-mux-pooled-p h2) nil))
      (cond
        ((null h2) nil)
        ((and (typep h2 'h2-mux)
              (eq (async-h2-conn-event-loop h2) event-loop)
              (not (h2-mux-has-capacity-p h2)))
         ;; Full: it re-pools itself when a stream finishes. Dial a new connection.
         (return-from acquire-pooled-connection (values nil nil)))
        ((and (typep h2 'async-pooled-h2-connection)
              (eq (async-h2-conn-event-loop h2) event-loop))
         (return-from acquire-pooled-connection (values h2 :h2)))
        (t
         (pool-discard pool h2)
         (return-from acquire-pooled-connection (values nil nil))))))
  (when (or (null pool) (eq version-pref :http/2))
    (return-from acquire-pooled-connection (values nil nil)))
  (let ((conn (and pool (pool-acquire pool key))))
    (typecase conn
      (null (values nil nil))
      (async-pooled-h2-connection
       (pool-discard pool conn)
       (values nil nil))
      (async-pooled-connection
       (values conn :http/1.1))
      (t
       (pool-discard pool conn)
       (values nil nil)))))

(defclass async-request-handle ()
  ((canceled-p :initform nil :accessor async-request-canceled-p)
   (io-handle :initform nil :accessor async-request-io-handle)
   (timer-handle :initform nil :accessor async-request-timer-handle)
   (idle-timer-handle :initform nil :accessor async-request-idle-timer-handle
                      :documentation "Connect / read (idle) watchdog timer.")
   (socket :initform nil :accessor async-request-socket)
   (tls-stream :initform nil :accessor async-request-tls-stream) ; tls-session
   (cancel-hook :initform nil :accessor async-request-cancel-hook
                :documentation "Thunk run on cancel: an HTTP/2 request resets its stream
instead of closing the shared connection.")
   (body-feed :initform nil :accessor async-request-body-feed
              :documentation "The streamed response body (ASYNC-BODY-INPUT-STREAM)
once headers are delivered with :WANT-STREAM T. CANCEL-REQUEST ends it, so a
reader never waits on a request that no longer runs.")
   (token-watch :initform nil :accessor async-request-token-watch
                :documentation "(cancel-token . registration) of the request's token
while the request runs (%WATCH-TOKEN).")
   (event-backend :initarg :event-backend :reader async-request-event-backend)
   (event-loop :initarg :event-loop :reader async-request-event-loop)))

;;; A request's cancel token (#191). The token's own callback list takes no lock:
;;; requests on several I/O threads can share a token, so this backend changes it
;;; under one lock.
(defvar *token-watch-guard*
  (stack-concurrency:make-lock :name "http-backend-async cancel tokens"))

(defun %watch-token (handle token abort)
  "Call ABORT with the reason once TOKEN is canceled, on the canceling thread,
   until %UNWATCH-TOKEN."
  (setf (async-request-token-watch handle)
        (cons token (stack-concurrency:with-lock (*token-watch-guard*)
                      (event-protocol:on-cancel
                       token (lambda (reason) (ignore-errors (funcall abort reason))))))))

(defun %unwatch-token (handle)
  "The request ended: its token no longer aborts it. Idempotent."
  (when-let ((watch (shiftf (async-request-token-watch handle) nil)))
    (stack-concurrency:with-lock (*token-watch-guard*)
      (event-protocol:remove-on-cancel (car watch) (cdr watch)))))

(defmethod backend-supports-cancel-token-p ((backend async-backend)) t)

(defmethod cancel-request ((backend async-backend) (handle async-request-handle))
  (unless (async-request-canceled-p handle)
    (setf (async-request-canceled-p handle) t)
    (%unwatch-token handle)
    (when-let ((hook (async-request-cancel-hook handle)))
      (setf (async-request-cancel-hook handle) nil)
      (ignore-errors (funcall hook)))
    (let ((eb (async-request-event-backend handle)))
      (when-let ((io (async-request-io-handle handle)))
        (ignore-errors (cancel eb io)))
      (when-let ((tm (async-request-timer-handle handle)))
        (ignore-errors (cancel eb tm)))
      (when-let ((tm (async-request-idle-timer-handle handle)))
        (setf (async-request-idle-timer-handle handle) nil)
        (ignore-errors (cancel eb tm))))
    (tls-close (async-request-tls-stream handle))
    (setf (async-request-tls-stream handle) nil)
    (close-socket (async-request-socket handle))
    (when-let ((feed (async-request-body-feed handle)))
      (async-body-abort feed (make-condition 'http-connection-error
                                             :message "request canceled"))))
  handle)

(defun %ensure-event-context ()
  "Return (values event-backend event-loop owned-p). Prefer dynamics; a bound
   *EVENT-BACKEND* with no *EVENT-LOOP* gets a fresh loop of its own (#80);
   else a fresh loop from *event-backend-maker*. OWNED-P is true for a fresh
   loop: the caller runs it and must CLOSE-EVENT-LOOP it when done (a libuv
   loop holds a kqueue/epoll descriptor until closed)."
  (let ((eb event-protocol:*event-backend*)
        (el event-protocol:*event-loop*))
    (cond
      ((and eb el) (values eb el nil))
      (eb (values eb (make-event-loop eb) t))
      (t
       (unless *event-backend-maker*
         (error 'http-error
                :message "No event loop: bind event-protocol:*event-backend*/*event-loop* or *event-backend-maker*"))
       (let* ((backend (funcall *event-backend-maker*))
              (loop (make-event-loop backend)))
         (values backend loop t))))))

(defun %timeout-seconds (request client)
  "Wall-clock cap (seconds) for one attempt, or NIL for none. See %PHASE-TIMEOUTS."
  (nth-value 2 (%phase-timeouts request client)))

(defun %phase-timeouts (request client)
  "(values CONNECT READ TOTAL), each seconds or NIL, from the protocol
   HTTP-TIMEOUT (request over client).
   CONNECT bounds TCP, proxy and TLS setup. READ bounds the silence between
   octets once the request is going out: a response that keeps arriving is
   never cut off, one that goes quiet for READ seconds fails. TOTAL caps the
   whole attempt. An unset (NIL) phase has no limit. A bare number is
   :TOTAL (so `:timeout 180` keeps its meaning), and no timeout at all is
   the protocol default (30 s total). `(:connect 30 :read 300)` has no
   total cap; `(:connect 30)` bounds only the setup."
  (let ((tm (effective-timeout request client)))
    (flet ((secs (x) (and x (plusp x) (float x 1.0d0))))
      (values (secs (timeout-connect tm))
              (secs (timeout-read tm))
              (secs (timeout-total tm))))))
