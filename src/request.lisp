(in-package #:http-backend-async)

;;; One request in flight (#181): its state (SEND-STATE) and the steps every
;;; phase shares: loop calls, the watchdog, releasing the connection, ending the
;;; request. The phases are in request-response.lisp (HTTP/1.1 parser, redirects),
;;; request-h2.lisp, request-io.lisp (dial, handshakes, write, read);
;;; send-async.lisp starts a request.
;;;
;;; The steps are top-level functions of the state, not LABELS of SEND-ASYNC:
;;; CCL links LABELS closures unsafely when another thread allocates (#204), and
;;; its arm64 compiler refuses a closure over 30 values (#101).

(eval-when (:compile-toplevel :load-toplevel :execute)
  (defparameter +send-state-slots+
    '((client nil)
      (request nil)
      (event-backend nil)
      (event-loop nil)
      (on-response (constantly nil))  ; the caller's :CALLBACK
      (on-error #'error)              ; the caller's :ERROR-CALLBACK
      (want-stream-p nil)
      ;; what this hop asks for: a redirect replaces it
      (uri nil)
      (method nil)
      (host nil)
      (port nil)
      (scheme nil)
      (max-redirects 5)
      (redirect-hops 0)
      (history nil)
      (proxy-cfg nil)
      (pool nil)
      (strict-tls-eof-p nil)
      (tls-opts nil)  ; the client's TLS options, read once: (pool-tag context peer-check client carried)
      (limits nil)    ; %CLIENT-RESPONSE-LIMITS, read once (#154)
      (https nil)
      (verify nil)
      (handle nil)
      (sock nil)
      (fd nil)
      (tls nil)
      (io-dir nil)
      (cookie-jar nil)
      (ae nil)
      (headers nil)
      (body-octets #())
      (body-stream-src nil)
      (chunked-p nil)
      (stream-body-p nil)  ; stream upload (chunked or content-length)
      (chunk-frame nil)
      (body-read-buf (make-array *http-stream-buffer-size* :element-type '(unsigned-byte 8)))
      (phase :connect)
      (wpos 0)
      (req-octets nil)
      (recv-buf (make-array 65536 :element-type '(unsigned-byte 8)))
      (http nil)
      (hdrs nil)
      (body nil)
      (finishedp nil)
      (parse! nil)
      (set-body-fn nil)
      (close-delimited-fn (constantly nil))
      (body-feed nil)
      (streaming-final-p nil)
      (headers-delivered-p nil)
      (read-paused-p nil)
      (route nil)
      (pool-key* nil)
      (previous-pool-key nil)
      ;; HTTPS via HTTP proxy: CONNECT, then TLS
      (tunnel nil)    ; the proxy HANDSHAKE of a :CONNECT or :SOCKS5 route
      ;; A pool: advertise keep-alive; release only when the response also
      ;; allows reuse (the fixture often sends Connection: close).
      (keep-alive-p nil)
      (reuse-ok-p nil)
      (from-pool-p nil)
      ;; Stale keep-alive (#55): the request octets, kept for one replay on a
      ;; fresh socket when a pooled one reads EOF before any response octet.
      (replay-octets nil)
      (response-octets-seen 0)
      (untried-addresses '())  ; the host's addresses a pending connect left (#223)
      (stale-retried-p nil)
      (retry-any-method-p nil)  ; opt-in replay of any method (#77)
      (version-pref nil)
      (negotiated-version :http/1.1)
      ;; The H2-MUX carrying this request's stream. The mux owns the socket;
      ;; this request only sees its stream hooks.
      (h2-mux nil)
      ;; (CAR IO-CELL) set: the registered IO callback forwards to the mux
      ;; that adopted this request's handle.
      (io-cell nil)
      (h2-req-stream nil)
      (h2-body-buf (make-array 0 :element-type '(unsigned-byte 8) :adjustable t :fill-pointer 0))
      (h2-callback-finished-p nil)
      (h2-req-end-p nil)
      (h2-waited-p nil)  ; T once this request queued for a stream on a full mux
      (streamed-response nil)
      ;; Connect / read watchdog (protocol HTTP-TIMEOUT phases)
      (connect-limit nil)
      (read-limit nil)
      (last-activity (get-internal-real-time)))
    "SEND-STATE's slots, (NAME INITFORM) each: the one place a request field
   is declared (#180). The struct and WITH-SEND-STATE are made from it."))

(macrolet ((define-send-state ()
             `(defstruct (send-state (:constructor %make-send-state)
                                     (:conc-name %ss-)
                                     (:copier nil)
                                     (:predicate nil))
                "One SEND-ASYNC request's mutable state. DEFINE-REQUEST-STEP functions take it as
   ST and see its slots under their names (WITH-SEND-STATE)."
                ,@+send-state-slots+)))
  (define-send-state))

(defmacro with-send-state ((st) &body body)
  "BODY with each SEND-STATE slot of ST as a SYMBOL-MACROLET of its name."
  `(symbol-macrolet
       ,(loop for (name) in +send-state-slots+
              collect `(,name (,(intern (format nil "%SS-~A" (symbol-name name))
                                        :http-backend-async)
                               ,st)))
     ,@body))

(defmacro define-request-step (name (&rest args) &body body)
  "Define the function NAME of a SEND-STATE, bound to ST, and ARGS. BODY sees the
   state's slots under their names; default forms in ARGS do not."
  (dolist (arg args)
    (assert (not (assoc (if (consp arg) (first arg) arg) +send-state-slots+)) ()
            "~S: the argument ~S is hidden by the SEND-STATE slot of that name" name arg))
  (multiple-value-bind (forms declarations docstring)
      (alexandria:parse-body body :documentation t)
    `(defun ,name (st ,@args)
       ,@(when docstring (list docstring))
       ,@declarations
       (with-send-state (st) ,@forms))))

(defmacro failing-as (((&rest fail) type &rest passed) &body body)
  "Run BODY. An error in it goes to the call FAIL, as its last argument: one of the
   PASSED condition types as it is, any other as a TYPE with the same text."
  (let ((e (gensym "E")))
    `(handler-case (progn ,@body)
       ,@(loop for class in passed collect `(,class (,e) (,@fail ,e)))
       (error (,e)
         (,@fail (make-condition ',type :message (princ-to-string ,e)))))))

;;; ---------------------------------------------------------------------------
;;; The event loop

(define-request-step %req-next-tick (fn)
  ;; Prefer sleep* 0 over defer/idle: libev idle is starved while a
  ;; socket remains writable under :read-write interest.
  (sleep* event-backend event-loop 0 :callback fn))

(define-request-step %req-call-on-loop (fn)
  "Run FN on the loop thread."
  (event-protocol:wake-call event-backend event-loop fn))

(define-request-step %req-kick ()
  "Run the current phase on the next tick, without waiting for the poller."
  (%req-next-tick st (lambda () (%req-on-io st :ok))))

(define-request-step %req-arm-io (direction)
  "Register or update FD interest in place (no cancel+re-init).
   A no-op once the request completed: the streaming body's ON-SPACE
   (%REQ-UNPAUSE-H2) and the tail of a read still run after
   %REQ-COMPLETE dropped the socket."
  (when (or (async-request-canceled-p handle)
            (eq phase :reconnect))
    (return-from %req-arm-io nil))
  (unless fd
    (error 'http-connection-error :message "arm-io before connect"))
  (let ((cur (async-request-io-handle handle)))
    (cond
      ((and cur (eq io-dir direction)) nil)
      (cur
       (update-io event-backend cur direction)
       (setf io-dir direction))
      (t
       (let ((cell (list nil)))
         (setf io-dir direction
               io-cell cell
               (async-request-io-handle handle)
               (register-io event-backend event-loop fd direction
                            ;; event-backend-libuv calls (:error code)
                            ;; on a failed poll: two arguments.
                            (lambda (status &optional code)
                              (if (car cell)
                                  (funcall (car cell) status code)
                                  (%req-on-io st status code))))))))))

(define-request-step %req-arm-tls-want (want)
  "Map TLS WANT_* to a single register-io direction (never :read-write)."
  (%req-arm-io st (want-direction want)))

;;; ---------------------------------------------------------------------------
;;; The connect / read watchdog

(define-request-step %req-touch ()
  "Octets moved (or the consumer drained the body): restart the read clock."
  (setf last-activity (get-internal-real-time)))

(define-request-step %req-watchdog-tick ()
  "The longest the watchdog may sleep: the smaller limit, so a switch from
   connect to read is seen in time. NIL: no limits."
  (if (and connect-limit read-limit)
      (min connect-limit read-limit)
      (or connect-limit read-limit)))

(define-request-step %req-arm-idle-watchdog (seconds)
  (setf (async-request-idle-timer-handle handle)
        (sleep* event-backend event-loop
                (max 0.05d0 (min seconds (%req-watchdog-tick st)))
                :callback (lambda () (%req-check-idle st)))))

(define-request-step %req-check-idle ()
  "Lazy watchdog: I/O only stamps LAST-ACTIVITY; this timer compares and
   re-arms for the remainder, so a steady stream costs no timer churn."
  (setf (async-request-idle-timer-handle handle) nil)
  (unless (async-request-canceled-p handle)
    (let* ((connecting (member phase '(:connect :connecting :handshake :proxy-tls-hs
                                       :tls-hs :reconnect)))
           (limit (if connecting connect-limit read-limit))
           (idle (/ (- (get-internal-real-time) last-activity)
                    internal-time-units-per-second)))
      (cond
        ;; No limit for this phase, or the consumer is not
        ;; reading (backpressure): look again later.
        ((or (null limit) read-paused-p)
         (%req-touch st)
         (%req-arm-idle-watchdog st (%req-watchdog-tick st)))
        ((>= idle limit)
         (%req-fail st (make-condition
                        'http-timeout-error
                        :message
                        (if connecting
                            (format nil "connect timed out after ~,1F s (~A)"
                                    limit (quri:uri-host uri))
                            (format nil "read timed out: no data for ~,1F s (~A)"
                                    limit (quri:uri-host uri))))))
        (t (%req-arm-idle-watchdog st (- limit idle)))))))

;;; ---------------------------------------------------------------------------
;;; Giving the connection back

(define-request-step %req-stop-io-and-timer ()
  (when-let ((io (async-request-io-handle handle)))
    (ignore-errors (cancel event-backend io))
    (setf (async-request-io-handle handle) nil))
  (when-let ((tm (async-request-timer-handle handle)))
    (ignore-errors (cancel event-backend tm))
    (setf (async-request-timer-handle handle) nil))
  (when-let ((tm (async-request-idle-timer-handle handle)))
    (ignore-errors (cancel event-backend tm))
    (setf (async-request-idle-timer-handle handle) nil))
  (setf io-dir nil
        io-cell nil))

(define-request-step %req-close-connection ()
  (%req-stop-io-and-timer st)
  (tls-close tls)
  (setf tls nil
        (async-request-tls-stream handle) nil)
  (close-socket sock)
  (setf (async-request-socket handle) nil
        sock nil
        fd nil
        from-pool-p nil
        reuse-ok-p nil))

(define-request-step %req-detach-connection (conn-https idle-timeout)
  "Hand socket/TLS to an HTTP/1.1 pool entry without closing. CONN-HTTPS and
   IDLE-TIMEOUT (the server's Keep-Alive timeout) describe the response the
   connection carried."
  (%req-stop-io-and-timer st)
  (let ((conn (make-async-pooled-connection
               sock :tls tls :https conn-https
               :idle-timeout idle-timeout
               :idle-limit (pool-idle-limit pool))))
    (setf sock nil
          tls nil
          fd nil
          (async-request-socket handle) nil
          (async-request-tls-stream handle) nil
          from-pool-p nil)
    conn))

(define-request-step %req-release-h2-stream (force-close)
  "Give this request's stream back to its mux. The mux re-pools,
   drains or closes itself; other streams on it carry on."
  (let ((mux h2-mux)
        (stream h2-req-stream))
    (%req-stop-io-and-timer st)
    (setf h2-mux nil
          h2-req-stream nil
          (async-request-cancel-hook handle) nil)
    (let ((reset (or force-close (not h2-callback-finished-p))))
      (when (and (not reset) (typep stream 'async-h2-stream-hooks))
        (ignore-errors (h2-stream-release-window stream)))
      (h2-mux-stream-done mux stream :reset reset))))

(define-request-step %req-release-or-close (&key (force-close nil)
                                                 (key (%ss-pool-key* st))
                                                 (reuse (%ss-reuse-ok-p st))
                                                 (conn-https (%ss-https st))
                                                 (idle-timeout
                                                  (keep-alive-timeout (%ss-hdrs st))))
  "Return the connection to POOL when it can be reused; else close.

   HTTP/1.1: keep-alive and the response allows reuse. The entry is an
   ASYNC-POOLED-CONNECTION under the origin key. REUSE, CONN-HTTPS and
   IDLE-TIMEOUT default to this request's state; a redirect passes the hop's,
   taken before %REQ-RESET-PARSER and the next hop's scheme replace it (#85).

   HTTP/2: the socket belongs to H2-MUX, never to this request. Releasing ends
   the request's stream (RST_STREAM when it did not finish); the mux stays
   pooled while it has spare streams."
  (cond
    (h2-mux (%req-release-h2-stream st force-close))
    ((or force-close
         (null pool)
         (null sock)
         (not keep-alive-p)
         (not reuse)
         (eq negotiated-version :http/2))
     (%req-close-connection st))
    (t
     (pool-release pool key (%req-detach-connection st conn-https idle-timeout)))))

;;; ---------------------------------------------------------------------------
;;; The end of the request

(define-request-step %req-complete (&key (force-close nil))
  "Stop IO/timer; pool or close after full response / stream EOF."
  (unless (async-request-canceled-p handle)
    (setf (async-request-canceled-p handle) t)
    (%unwatch-token handle)
    (%req-release-or-close st :force-close force-close)))

(define-request-step %req-fail (condition)
  ;; After %REQ-COMPLETE a late error (e.g. a stray %REQ-ARM-IO from the
  ;; reader thread) must not poison a body that was already delivered whole.
  (unless (async-request-canceled-p handle)
    (when body-feed
      (async-body-fail body-feed condition))
    (%req-complete st :force-close t)
    (unless headers-delivered-p
      (handler-case (funcall on-error condition)
        (error (e) (warn "error-callback failed: ~A" e))))))

(define-request-step %req-succeed (res)
  "Non-streaming completion: deliver response and tear down."
  (unless (async-request-canceled-p handle)
    (%req-complete st)
    (handler-case (funcall on-response res)
      (error (e) (warn "callback failed: ~A" e)))))

(define-request-step %req-deliver-stream (res)
  "Streaming: deliver headers+body stream; keep socket feeding."
  (unless headers-delivered-p
    (setf headers-delivered-p t)
    (handler-case (funcall on-response res)
      (error (e) (warn "callback failed: ~A" e)))))

(define-request-step %req-abort-from-token (reason)
  "The request's token was canceled, on any thread: fail on the loop's next
   turn, never inside a callback of this request that canceled it."
  (%req-call-on-loop st (lambda () (%req-fail st reason))))

;;; ---------------------------------------------------------------------------
;;; A pooled connection the server had already closed

(define-request-step %req-stale-pooled-p ()
  "T when this request went out on a pooled connection, nothing of the response
   came back, and it may be sent again: the server closed the idle connection
   (Keep-Alive timeout, restart) before it read the request. For HTTP/2 the
   whole connection must be gone, not this stream alone (#201). Only idempotent
   methods with a replayable body (RFC 9110 §9.2.2), and only once. A client
   made with :RETRY-STALE-NON-IDEMPOTENT T replays any method over HTTP/1.1,
   once it was written whole (#77)."
  (and from-pool-p
       (not stale-retried-p)
       (or (null h2-mux) (eq (h2-mux-state h2-mux) :dead))
       (zerop response-octets-seen)
       (not stream-body-p)
       (not h2-req-end-p)         ; a streamed upload that was sent whole
       (or replay-octets req-octets)
       (or (member (string-upcase (string method))
                   '("GET" "HEAD" "OPTIONS" "TRACE" "PUT" "DELETE")
                   :test #'string=)
           (and retry-any-method-p (eq phase :read)))))

(define-request-step %req-retry-on-fresh-connection ()
  "Drop the stale pooled socket and send the request again on a new
   connection. The request timer keeps running."
  (let ((octets (or replay-octets req-octets)))
    (when-let ((io (async-request-io-handle handle)))
      (ignore-errors (cancel event-backend io))
      (setf (async-request-io-handle handle) nil))
    (setf io-dir nil
          io-cell nil
          h2-mux nil
          h2-req-stream nil
          (async-request-cancel-hook handle) nil)
    (ignore-errors (tls-close tls))
    (ignore-errors (close-socket sock))
    (setf tls nil
          (async-request-tls-stream handle) nil
          sock nil
          (async-request-socket handle) nil
          fd nil
          from-pool-p nil
          stale-retried-p t
          req-octets octets
          replay-octets nil
          wpos 0
          response-octets-seen 0
          phase :reconnect)
    (%req-reset-parser st)
    (%req-next-tick st (lambda ()
                         (unless (async-request-canceled-p handle)
                           (%req-dial-origin st))))))
