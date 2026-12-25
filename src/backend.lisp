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

(defmethod backend-http-versions ((backend async-backend))
  "RFC 9112 + RFC 9113 (ALPN h2). Cleartext h2c = not yet."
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
       (ignore-errors (usocket:socket (async-conn-socket c)))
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
       (async-h2-conn-https-p c)
       (async-h2-conn-socket c)
       (ignore-errors (usocket:socket (async-h2-conn-socket c)))))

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
  "HTTPS requests that may negotiate h2. Cleartext h2c is not pooled.
   Forced :http/1.1 must not be handed an h2 session."
  (and https (not (eq version-pref :http/1.1))))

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
              (async-h2-conn-https-p h2)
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
   (event-backend :initarg :event-backend :reader async-request-event-backend)
   (event-loop :initarg :event-loop :reader async-request-event-loop)))

(defmethod cancel-request ((backend async-backend) (handle async-request-handle))
  (unless (async-request-canceled-p handle)
    (setf (async-request-canceled-p handle) t)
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

(defstruct (send-state (:constructor %make-send-state ())
                       (:conc-name %ss-)
                       (:copier nil)
                       (:predicate nil))
  "One SEND-ASYNC request's mutable state. Its LABELS reach it through
   SYMBOL-MACROLET under the old variable names, so each closure captures ST
   instead of dozens of variables: CCL 1.14's arm64 compiler cannot compile
   a closure over 30 or more values (http-backend-async#101)."
  tls-opts   ; the client's TLS options, read once: (pool-tag context peer-check client)
  limits     ; %CLIENT-RESPONSE-LIMITS, read once (#154)
  https
  verify
  handle
  sock
  fd
  tls
  io-dir
  cookie-jar
  ae
  headers
  body-octets
  body-stream-src
  chunked-p
  stream-body-p
  chunk-frame
  body-read-buf
  phase
  wpos
  req-octets
  recv-buf
  http
  hdrs
  body
  finishedp
  parse!
  set-body-fn
  close-delimited-fn
  body-feed
  streaming-final-p
  headers-delivered-p
  read-paused-p
  route
  pool-key*
  previous-pool-key
  connect-step
  connect-out
  connect-wpos
  connect-in
  socks-step
  socks-out
  socks-wpos
  socks-in
  keep-alive-p
  reuse-ok-p
  from-pool-p
  replay-octets
  response-octets-seen
  stale-retried-p
  retry-any-method-p
  version-pref
  negotiated-version
  h2-mux
  io-cell
  h2-req-stream
  h2-body-buf
  h2-callback-finished-p
  h2-req-end-p
  h2-waited-p
  streamed-response
  connect-limit
  read-limit
  last-activity)

(defmethod send-async ((backend async-backend) client request
                       &key callback error-callback)
  (let* ((cb (or callback (lambda (r) (declare (ignore r)))))
         (eb-cb (or error-callback
                    (lambda (c) (error c))))
         (want-stream-p (http-request-want-stream request))
         (uri (quri:uri (http-request-url request)))
         (method (http-request-method request))
         (max-redirects (or (http-request-max-redirects request)
                            (http-client-max-redirects client)
                            5))
         (redirect-hops 0)
         (history nil)
         (proxy-cfg (effective-proxy-config request client))
         ;; Usocket path (dexador-usocket): URL or NIL (direct).
         ;; SYSTEM-AUTOMATIC-P / PAC/WPAD is WinHTTP-only — ignored here.
         (proxy-url (resolve-proxy proxy-cfg uri))
         (pool (effective-connection-pool client))
         (strict-tls-eof-p (client-strict-tls-eof-p client)))
    (multiple-value-bind (host port scheme) (%uri-host-port uri)
      (multiple-value-bind (event-backend event-loop) (%ensure-event-context)
        (let ((st (%make-send-state)))
          ;; Read here, outside the LABELS: a new capture of CLIENT in them
          ;; crashes CCL 1.14 arm64 code (http-backend-async#101).
          (setf (%ss-tls-opts st)
                ;; CARRIED: the caller's cl+ssl global context when a blocking SEND
                ;; brought it to the I/O thread (#123). It keeps its connections
                ;; in a pool of their own.
                (let ((carried (%carried-tls-context)))
                  (list (concatenate 'string (client-pool-tag client)
                                     (%objects-pool-tag (and carried (list carried))))
                        (or (client-tls-option client :tls-context) carried)
                        (client-tls-option client :tls-peer-check)
                        client
                        carried)))
          (setf (%ss-limits st)
                (loop for key in '(:max-response-header-octets :max-interim-responses
                                   :max-response-body-octets :max-content-codings)
                      append (list key (client-response-limit client key))))
          ;; The request's state lives in ST, not in closed-over variables:
          ;; CCL 1.14's arm64 compiler cannot compile a closure over 30 or
          ;; more values (http-backend-async#101). The names stay as before.
          (symbol-macrolet ((https (%ss-https st))
                            (verify (%ss-verify st))
                            (handle (%ss-handle st))
                            (sock (%ss-sock st))
                            (fd (%ss-fd st))
                            (tls (%ss-tls st))
                            (io-dir (%ss-io-dir st))
                            (cookie-jar (%ss-cookie-jar st))
                            (ae (%ss-ae st))
                            (headers (%ss-headers st))
                            (body-octets (%ss-body-octets st))
                            (body-stream-src (%ss-body-stream-src st))
                            (chunked-p (%ss-chunked-p st))
                            (stream-body-p (%ss-stream-body-p st))
                            (chunk-frame (%ss-chunk-frame st))
                            (body-read-buf (%ss-body-read-buf st))
                            (phase (%ss-phase st))
                            (wpos (%ss-wpos st))
                            (req-octets (%ss-req-octets st))
                            (recv-buf (%ss-recv-buf st))
                            (http (%ss-http st))
                            (hdrs (%ss-hdrs st))
                            (body (%ss-body st))
                            (finishedp (%ss-finishedp st))
                            (parse! (%ss-parse! st))
                            (set-body-fn (%ss-set-body-fn st))
                            (close-delimited-fn (%ss-close-delimited-fn st))
                            (body-feed (%ss-body-feed st))
                            (streaming-final-p (%ss-streaming-final-p st))
                            (headers-delivered-p (%ss-headers-delivered-p st))
                            (read-paused-p (%ss-read-paused-p st))
                            (route (%ss-route st))
                            (pool-key* (%ss-pool-key* st))
                            (previous-pool-key (%ss-previous-pool-key st))
                            (connect-step (%ss-connect-step st))
                            (connect-out (%ss-connect-out st))
                            (connect-wpos (%ss-connect-wpos st))
                            (connect-in (%ss-connect-in st))
                            (socks-step (%ss-socks-step st))
                            (socks-out (%ss-socks-out st))
                            (socks-wpos (%ss-socks-wpos st))
                            (socks-in (%ss-socks-in st))
                            (keep-alive-p (%ss-keep-alive-p st))
                            (reuse-ok-p (%ss-reuse-ok-p st))
                            (from-pool-p (%ss-from-pool-p st))
                            (replay-octets (%ss-replay-octets st))
                            (response-octets-seen (%ss-response-octets-seen st))
                            (stale-retried-p (%ss-stale-retried-p st))
                            (retry-any-method-p (%ss-retry-any-method-p st))
                            (version-pref (%ss-version-pref st))
                            (negotiated-version (%ss-negotiated-version st))
                            (h2-mux (%ss-h2-mux st))
                            (io-cell (%ss-io-cell st))
                            (h2-req-stream (%ss-h2-req-stream st))
                            (h2-body-buf (%ss-h2-body-buf st))
                            (h2-callback-finished-p (%ss-h2-callback-finished-p st))
                            (h2-req-end-p (%ss-h2-req-end-p st))
                            (h2-waited-p (%ss-h2-waited-p st))
                            (streamed-response (%ss-streamed-response st))
                            (connect-limit (%ss-connect-limit st))
                            (read-limit (%ss-read-limit st))
                            (last-activity (%ss-last-activity st)))
            (setf https (string-equal scheme "https")
                  verify (http-client-verify client)
                  handle (make-instance 'async-request-handle
                                        :event-backend event-backend
                                        :event-loop event-loop)
                  sock nil
                  fd nil
                  tls nil
                  io-dir nil
                  cookie-jar (resolve-cookie-jar client request
                                                 :url (http-request-url request))
                  ae (%accept-encoding-header
                      (http-request-accept-encoding request))
                  headers nil
                  body-octets #()
                  body-stream-src nil
                  chunked-p nil
                  ;; stream upload (chunked or content-length)
                  stream-body-p nil
                  chunk-frame nil
                  body-read-buf (make-array *http-stream-buffer-size*
                                            :element-type '(unsigned-byte 8))
                  phase :connect
                  wpos 0
                  req-octets nil
                  recv-buf (make-array 65536 :element-type '(unsigned-byte 8))
                  http nil
                  hdrs nil
                  body nil
                  finishedp nil
                  parse! nil
                  set-body-fn nil
                  close-delimited-fn (constantly nil)
                  body-feed nil
                  streaming-final-p nil
                  headers-delivered-p nil
                  read-paused-p nil
                  route (hop-route proxy-url uri)
                  pool-key* (loop-pool-key (concatenate 'string (route-pool-key route)
                                                        (first (%ss-tls-opts st)))
                                           event-loop)
                  previous-pool-key nil
                  ;; HTTPS via HTTP proxy → CONNECT then TLS
                  connect-step nil
                  connect-out nil
                  connect-wpos 0
                  connect-in (make-array 0 :element-type '(unsigned-byte 8)
                                           :adjustable t :fill-pointer 0)
                  socks-step nil
                  socks-out nil
                  socks-wpos 0
                  socks-in (make-array 0 :element-type '(unsigned-byte 8)
                                         :adjustable t :fill-pointer 0)
                  ;; Pool present → advertise keep-alive; release only when the
                  ;; response also allows reuse (fixture often sends Connection: close).
                  keep-alive-p (not (null pool))
                  reuse-ok-p nil
                  from-pool-p nil
                  ;; Stale keep-alive (#55): the request octets, kept for one
                  ;; replay on a fresh socket when a pooled one reads EOF before
                  ;; any response octet.
                  replay-octets nil
                  response-octets-seen 0
                  retry-any-method-p
                  (client-retry-stale-non-idempotent-p client)
                  stale-retried-p nil
                  version-pref (effective-http-version client request)
                  negotiated-version :http/1.1
                  ;; The H2-MUX carrying this request's stream. The mux owns the
                  ;; socket; this closure only sees its stream hooks.
                  h2-mux nil
                  ;; (CAR IO-CELL) set → the registered IO callback forwards to the
                  ;; mux that adopted this request's handle.
                  io-cell nil
                  h2-req-stream nil
                  h2-body-buf (make-array 0 :element-type '(unsigned-byte 8)
                                            :adjustable t :fill-pointer 0)
                  h2-callback-finished-p nil
                  h2-req-end-p nil
                  ;; T once this request queued for a stream on a full mux.
                  h2-waited-p nil
                  streamed-response nil
                  ;; Connect / read watchdog (protocol HTTP-TIMEOUT phases).
                  connect-limit nil
                  read-limit nil
                  last-activity (get-internal-real-time))
            (multiple-value-setq (connect-limit read-limit)
              (%phase-timeouts request client))
            (labels
                ((touch ()
                   "Octets moved (or the consumer drained the body): restart
                  the read clock."
                   (setf last-activity (get-internal-real-time)))
                 (connect-phase-p ()
                   (member phase '(:connect :connecting :socks :http-connect
                                   :proxy-tls-hs
                                   :tls-hs :reconnect)))
                 (watchdog-tick ()
                   "The longest the watchdog may sleep: the smaller limit, so a
                  switch from connect to read is seen in time."
                   (if (and connect-limit read-limit)
                       (min connect-limit read-limit)
                       (or connect-limit read-limit)))
                 (arm-idle-watchdog (seconds)
                   (setf (async-request-idle-timer-handle handle)
                         (sleep* event-backend event-loop
                                 (max 0.05d0 (min seconds (watchdog-tick)))
                                 :callback #'check-idle)))
                 (check-idle ()
                   "Lazy watchdog: I/O only stamps LAST-ACTIVITY; this timer
                  compares and re-arms for the remainder, so a steady stream
                  costs no timer churn."
                   (setf (async-request-idle-timer-handle handle) nil)
                   (unless (async-request-canceled-p handle)
                     (let* ((connecting (connect-phase-p))
                            (limit (if connecting connect-limit read-limit))
                            (idle (/ (- (get-internal-real-time) last-activity)
                                     internal-time-units-per-second)))
                       (cond
                         ;; No limit for this phase, or the consumer is not
                         ;; reading (backpressure): look again later.
                         ((or (null limit) read-paused-p)
                          (touch)
                          (arm-idle-watchdog (watchdog-tick)))
                         ((>= idle limit)
                          (fail (make-condition
                                 'http-timeout-error
                                 :message
                                 (if connecting
                                     (format nil "connect timed out after ~,1F s (~A)"
                                             limit (quri:uri-host uri))
                                     (format nil "read timed out: no data for ~,1F s (~A)"
                                             limit (quri:uri-host uri))))))
                         (t (arm-idle-watchdog (- limit idle)))))))
                 (build-headers-and-body ()
                   (setf headers (merge-headers
                                  (protect-headers (http-client-headers client))
                                  (protect-headers (http-request-headers request))))
                   (setf headers (inject-auth-range-headers
                                  headers
                                  :auth (effective-auth client request)
                                  :range (http-request-range request)))
                   (when ae
                     (setf headers (acons "accept-encoding" ae
                                          (remove "accept-encoding" headers
                                                  :key #'car :test #'string-equal))))
                   (unless (assoc "host" headers :test #'string-equal)
                     (setf headers
                           (acons "host" (host-header-value host port scheme)
                                  headers)))
                   ;; Cleartext HTTP via proxy: Proxy-Authorization (dexador).
                   (setf headers (add-proxy-authorization headers route))
                   (setf headers (inject-cookie-header headers cookie-jar
                                                       (quri:render-uri uri)))
                   ;; Credentials travel as SECRETs: frames and conditions below
                   ;; print them redacted; the wire step REVEALs them (#54).
                   (setf headers (protect-headers headers))
                   (multiple-value-bind (content extra-headers content-length)
                       (%prepare-body request)
                     (dolist (pair extra-headers)
                       (setf headers (acons (car pair) (cdr pair)
                                            (remove (car pair) headers
                                                    :key #'car :test #'string-equal))))
                     (cond
                       ((streamp content)
                        (setf body-stream-src content
                              body-octets #()
                              stream-body-p t
                              chunked-p (null content-length)
                              headers (if content-length
                                          (acons "content-length"
                                                 (princ-to-string content-length)
                                                 (remove "content-length" headers
                                                         :key #'car :test #'string-equal))
                                          (remove "content-length" headers
                                                  :key #'car :test #'string-equal))
                              headers (if chunked-p
                                          (if (assoc "transfer-encoding" headers
                                                     :test #'string-equal)
                                              headers
                                              (acons "transfer-encoding" "chunked"
                                                     headers))
                                          headers)
                              req-octets (build-request-header-octets
                                          method uri headers
                                          :chunked-p chunked-p
                                          :content-length content-length
                                          :absolute-p (route-absolute-form-p route)
                                          :keep-alive keep-alive-p)
                              wpos 0
                              chunk-frame nil))
                       (t
                        (setf body-stream-src nil
                              body-octets (or content #())
                              stream-body-p nil
                              chunked-p nil
                              req-octets (build-request-octets
                                          method uri headers body-octets
                                          :absolute-p (route-absolute-form-p route)
                                          :keep-alive keep-alive-p)
                              wpos 0
                              chunk-frame nil)))))
                 (%write-octets (octets from to)
                   "Write OCTETS[FROM:TO]. Returns (values new-pos done-p want)."
                   (when (and (route-tls-p route) (null tls))
                     ;; Never: an https:// proxy only ever sees octets inside TLS (#53).
                     (error 'http-tls-error
                            :message "refusing a cleartext write to an https:// proxy"))
                   (multiple-value-bind (n want)
                       (if tls
                           (tls-write-octets tls octets from to)
                           (values (socket-send-octets sock octets from to) nil))
                     (cond
                       ((null n) (values from nil want))
                       ((zerop n) (values from nil nil))
                       (t
                        (let ((pos (+ from n)))
                          (values pos (>= pos to) nil))))))
                 (%load-next-chunk ()
                   "Fill CHUNK-FRAME from BODY-STREAM-SRC. Terminator when EOF (chunked)."
                   (let ((n (read-sequence body-read-buf body-stream-src)))
                     (setf chunk-frame
                           (cond
                             ((plusp n)
                              (if chunked-p
                                  (make-chunk-frame body-read-buf :end n)
                                  (subseq body-read-buf 0 n)))
                             (chunked-p +chunked-terminator+)
                             (t nil))
                           wpos 0)
                     n))
                 (unpause-read-threadsafe ()
                   "ON-SPACE runs on the body reader's thread; hop onto the loop."
                   (unless (async-request-canceled-p handle)
                     (call-on-loop #'unpause-read)))
                 (unpause-read ()
                   (when read-paused-p
                     (touch)
                     (setf read-paused-p nil)
                     (next-tick
                      (lambda ()
                        (unless (or (async-request-canceled-p handle)
                                    (eq phase :reconnect))
                          (arm-io :read)
                          (do-read))))))
                 (stop-io-and-timer ()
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
                 (close-connection ()
                   (stop-io-and-timer)
                   (tls-close tls)
                   (setf tls nil
                         (async-request-tls-stream handle) nil)
                   (close-socket sock)
                   (setf (async-request-socket handle) nil
                         sock nil
                         fd nil
                         from-pool-p nil
                         reuse-ok-p nil))
                 (stale-pooled-p ()
                   "T when this HTTP/1.1 request went out on a pooled socket, no
  response octet came back, and it may be sent again: the
  server closed the idle connection (Keep-Alive timeout)
  before it read the request. Only idempotent methods with a
  replayable body (RFC 9110 §9.2.2), and only once. A client
  made with :RETRY-STALE-NON-IDEMPOTENT T replays any method,
  once it was written whole (#77)."
                   (and from-pool-p
                        (not stale-retried-p)
                        (null h2-mux)
                        (zerop response-octets-seen)
                        (not stream-body-p)
                        (or replay-octets req-octets)
                        (or (member (string-upcase (string method))
                                    '("GET" "HEAD" "OPTIONS" "TRACE" "PUT" "DELETE")
                                    :test #'string=)
                            (and retry-any-method-p (eq phase :read)))))
                 (retry-on-fresh-connection ()
                   "Drop the stale pooled socket and send the request again on a
                  new connection. The request timer keeps running."
                   (let ((octets (or replay-octets req-octets)))
                     (when-let ((io (async-request-io-handle handle)))
                       (ignore-errors (cancel event-backend io))
                       (setf (async-request-io-handle handle) nil))
                     (setf io-dir nil
                           io-cell nil)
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
                     (reset-parser)
                     (next-tick
                      (lambda ()
                        (unless (async-request-canceled-p handle)
                          (dial-origin))))))
                 (detach-connection (&key (conn-https https)
                                          (idle-timeout (keep-alive-timeout hdrs)))
                   "Hand socket/TLS to an HTTP/1.1 pool entry without closing.
                  CONN-HTTPS and IDLE-TIMEOUT (the server's Keep-Alive
                  timeout) describe the response the connection carried."
                   (stop-io-and-timer)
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
                 (release-h2-stream (force-close)
                   "Give this request's stream back to its mux. The mux re-pools,
                  drains or closes itself; other streams on it carry on."
                   (let ((mux h2-mux)
                         (stream h2-req-stream))
                     (stop-io-and-timer)
                     (setf h2-mux nil
                           h2-req-stream nil
                           (async-request-cancel-hook handle) nil)
                     (let ((reset (or force-close (not h2-callback-finished-p))))
                       (when (and (not reset) (typep stream 'async-h2-stream-hooks))
                         (ignore-errors (h2-stream-release-window stream)))
                       (h2-mux-stream-done mux stream :reset reset))))
                 (release-or-close (&key (force-close nil) (key pool-key*)
                                         (reuse reuse-ok-p) (conn-https https)
                                         (idle-timeout (keep-alive-timeout hdrs)))
                   "Return the connection to POOL when it can be reused; else close.

                  HTTP/1.1: keep-alive and the response allows reuse. The entry
                  is an ASYNC-POOLED-CONNECTION under the origin key.
                  REUSE, CONN-HTTPS and IDLE-TIMEOUT default to this request's
                  state; a redirect passes the hop's, taken before RESET-PARSER
                  and the next hop's scheme replace it (#85).

                  HTTP/2: the socket belongs to H2-MUX, never to this request.
                  Releasing ends the request's stream (RST_STREAM when it did not
                  finish); the mux stays pooled while it has spare streams."
                   (if h2-mux
                     (release-h2-stream force-close)
                     (cond
                       ((or force-close
                            (null pool)
                            (null sock)
                            (not keep-alive-p)
                            (not reuse)
                            (eq negotiated-version :http/2))
                        (close-connection))
                       (t
                        (let ((conn (detach-connection :conn-https conn-https
                                                       :idle-timeout idle-timeout)))
                          (pool-release pool key conn))))))
                 (complete-request (&key (force-close nil))
                   "Stop IO/timer; pool or close after full response / stream EOF."
                   (unless (async-request-canceled-p handle)
                     (setf (async-request-canceled-p handle) t)
                     (release-or-close :force-close force-close)))
                 (will-follow-redirect-p (status headers*)
                   (let ((location (gethash "location" headers*)))
                     (and location
                          (redirect-status-p status)
                          (plusp max-redirects)
                          (< redirect-hops max-redirects))))
                 (http1-keeps-alive-p (headers*)
                   "HTTP/1.x: the response lets its connection carry another request. A
   close-delimited one never does: its body ended with the connection (#89),
   even an HTTP/1.1 answer without Connection: close."
                   (and http
                        (not (funcall close-delimited-fn))
                        (response-keeps-alive-p headers* (fast-http:http-version http))))
                 (begin-stream-body (status headers*)
                   "Switch parser body sink to ASYNC-BODY-INPUT-STREAM and deliver."
                   (let* ((final-url (quri:render-uri uri))
                          (set-cookies (merge-response-cookies
                                        cookie-jar final-url headers*)))
                     (setf reuse-ok-p
                           (and keep-alive-p
                                (http1-keeps-alive-p headers*))
                           body-feed
                           (make-async-body-input-stream
                            :on-space #'unpause-read-threadsafe)
                           (async-request-body-feed handle) body-feed
                           streaming-final-p t)
                     (funcall set-body-fn
                              (lambda (data start end)
                                (async-body-feed body-feed data
                                                 :start start :end end)
                                (when (async-body-full-p body-feed)
                                  (setf read-paused-p t)
                                  (when-let ((io (async-request-io-handle handle)))
                                    (ignore-errors (update-io event-backend io :none))
                                    (setf io-dir :none)))))
                     (multiple-value-bind (app-stream headers**)
                         (apply-response-content-encoding
                          body-feed headers*
                          :decompress (http-request-decompress request) :limits (%ss-limits st))
                       (deliver-stream
                        (make-hop-response
                         status headers** app-stream set-cookies final-url
                         :history-for-final (nreverse (copy-list history)))))))
                 (on-response-headers (http-obj headers*)
                   (declare (ignore http-obj))
                   (when (and want-stream-p
                              (not streaming-final-p)
                              (not (will-follow-redirect-p
                                    (fast-http:http-status http) headers*)))
                     (begin-stream-body (fast-http:http-status http) headers*)))
                 (reset-parser ()
                   (multiple-value-bind (h hd b f p set-body headers-done-fn close-delimited)
                       (make-response-accumulator
                        :on-headers #'on-response-headers
                        :no-body-p (string-equal (string method) "HEAD")
                        :streamed-body-p want-stream-p
                        :limits (%ss-limits st))
                     (declare (ignore headers-done-fn))
                     (setf http h hdrs hd body b finishedp f parse! p
                           set-body-fn set-body
                           close-delimited-fn close-delimited
                           body-feed nil
                           streaming-final-p nil
                           read-paused-p nil
                           reuse-ok-p nil)))
                 (adopt-pooled (conn)
                   "Reuse CONN for the next HTTP/1.1 request (skip TCP/TLS/proxy)."
                   (setf sock (async-conn-socket conn)
                         tls (async-conn-tls conn)
                         https (async-conn-https-p conn)
                         (async-request-socket handle) sock
                         (async-request-tls-stream handle) tls
                         fd (socket-fd sock)
                         from-pool-p t
                         phase :write
                         io-dir nil)
                   (arm-io :write)
                   (next-tick (lambda () (on-io :ok))))
                 (adopt-pooled-h2 (conn)
                   "Open this request's stream on a pooled H2-MUX (no preface).
                  A mux that cannot take it is dropped from the pool; dial."
                   (cond
                     ((not (typep conn 'h2-mux))
                      (pool-discard pool conn)
                      (do-connect))
                     ((h2-mux-ready-for-stream-p conn)
                      (setf https t
                            from-pool-p t)
                      (begin-h2 :mux conn))
                     (t
                      (unless (or (eq (h2-mux-state conn) :dead)
                                  (h2-mux-usable-p conn))
                        (pool-discard pool conn))
                      (do-connect))))
                 (next-tick (fn)
                   ;; Prefer sleep* 0 over defer/idle: libev idle is starved while a
                   ;; socket remains writable under :read-write interest.
                   (sleep* event-backend event-loop 0 :callback fn))
                 (arm-io (direction)
                   "Register or update FD interest in place (no cancel+re-init).
                  A no-op once the request completed: the streaming body's
                  ON-SPACE (UNPAUSE-H2) and the tail of DO-H2-READ still run
                  after COMPLETE-REQUEST dropped the socket."
                   (when (or (async-request-canceled-p handle)
                             (eq phase :reconnect))
                     (return-from arm-io nil))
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
                                                   (on-io status code))))))))))
                 (do-connect ()
                   (multiple-value-bind (conn kind)
                       (acquire-pooled-connection
                        pool pool-key* event-loop
                        :https https
                        :version-pref version-pref)
                     (case kind
                       (:h2 (adopt-pooled-h2 conn))
                       (:http/1.1 (adopt-pooled conn))
                       (t
                        (unless (wait-for-h2-stream)
                          (dial-origin))))))
                 (wait-for-h2-stream ()
                   "Every pooled HTTP/2 connection to this origin is full: queue
                  for a stream on one of them (FIFO, bounded) instead of
                  dialing. T when queued; the slot or the timeout resumes us.
                  A request waits at most once, then dials."
                   (let ((full (and pool (not h2-waited-p)
                                    (request-may-use-h2-pool-p https version-pref)
                                    (find-full-h2-mux pool (h2-pool-key pool-key*)
                                                      event-loop))))
                     (when (and full
                                (h2-mux-wait-for-stream
                                 full
                                 (lambda (mux)
                                   (unless (async-request-canceled-p handle)
                                     (if mux
                                         (adopt-pooled-h2 mux)
                                         (do-connect))))))
                       (setf h2-waited-p t))))
                 (dial-origin ()
                   (handler-case
                       (multiple-value-bind (usock status)
                           (tcp-connect-nb (route-host route) (route-port route)
                                           :addresses (and (eq (route-form route) :direct)
                                                           (client-connect-addresses
                                                            (fourth (%ss-tls-opts st))
                                                            (route-host route)))
                                           :timeout connect-limit
                                           :on-async #'on-async-connect)
                         (setf phase :connecting)
                         (unless (eq status :async)
                           (adopt-dialed-socket usock status)))
                     (http-error (e) (fail e))
                     (error (e)
                       (fail (make-condition 'http-connection-error
                                             :message (princ-to-string e))))))
                 (adopt-dialed-socket (usock status)
                   (setf sock usock
                         (async-request-socket handle) sock
                         fd (socket-fd sock)
                         from-pool-p nil
                         phase :connecting)
                   (ecase status
                     (:connected (on-connected))
                     (:pending (arm-io :write))))
                 (on-async-connect (usock condition)
                   "TCP-CONNECT-NB's worker thread (Lisps without a nonblocking connect,
                  #139): hop onto the loop; a request that already failed (its connect
                  timeout) closes the late socket."
                   (call-on-loop
                    (lambda ()
                      (cond
                        ((or (async-request-canceled-p handle)
                             (not (eq phase :connecting)))
                         (close-socket usock))
                        (condition
                         (fail (if (typep condition 'http-error)
                                   condition
                                   (make-condition 'http-connection-error
                                                   :message (princ-to-string condition)))))
                        (t
                         (handler-case (adopt-dialed-socket usock :connected)
                           (http-error (e) (fail e))
                           (error (e)
                             (fail (make-condition 'http-connection-error
                                                   :message (princ-to-string e))))))))))
                 (fail (condition)
                   ;; After COMPLETE-REQUEST a late error (e.g. a stray ARM-IO
                   ;; from the reader thread) must not poison a body that was
                   ;; already delivered whole.
                   (unless (async-request-canceled-p handle)
                     (when body-feed
                       (async-body-fail body-feed condition))
                     (complete-request :force-close t)
                     (unless headers-delivered-p
                       (handler-case (funcall eb-cb condition)
                         (error (e) (warn "error-callback failed: ~A" e))))))
                 (succeed (res)
                   "Non-streaming completion: deliver response and tear down."
                   (unless (async-request-canceled-p handle)
                     (complete-request)
                     (handler-case (funcall cb res)
                       (error (e) (warn "callback failed: ~A" e)))))
                 (deliver-stream (res)
                   "Streaming: deliver headers+body stream; keep socket feeding."
                   (unless headers-delivered-p
                     (setf headers-delivered-p t)
                     (handler-case (funcall cb res)
                       (error (e) (warn "callback failed: ~A" e)))))
                 (make-hop-response (status headers* body* set-cookies final-url
                                      &key (history-for-final nil) trailers)
                   (let ((res (make-instance 'http-response
                                             :status status
                                             :headers headers*
                                             :body body*
                                             :url final-url
                                             :cookies set-cookies
                                             :history history-for-final
                                             :http-version negotiated-version
                                             :request request)))
                     (when trailers
                       (let ((writer (find-symbol (string '#:response-trailers)
                                                  :http-protocol)))
                         (when (and writer (fboundp writer))
                           (funcall (fdefinition `(setf ,writer)) trailers res))))
                     res))
                 (follow-redirect (status headers* body* set-cookies final-url
                                    &key trailers)
                   (let ((location (gethash "location" headers*)))
                     (cond
                       ((or (null location) (not (redirect-status-p status)))
                        (setf reuse-ok-p
                              (and keep-alive-p
                                   (or (eq negotiated-version :http/2)
                                       (http1-keeps-alive-p headers*))))
                        (succeed (make-hop-response
                                  status headers* body* set-cookies final-url
                                  :history-for-final (nreverse history)
                                  :trailers trailers)))
                       ((zerop max-redirects)
                        (setf reuse-ok-p
                              (and keep-alive-p
                                   (or (eq negotiated-version :http/2)
                                       (http1-keeps-alive-p headers*))))
                        (succeed (make-hop-response
                                  status headers* body* set-cookies final-url
                                  :history-for-final (nreverse history)
                                  :trailers trailers)))
                       ((>= redirect-hops max-redirects)
                        (fail (make-condition
                               'http-redirect-error
                               :message (format nil "exceeded max-redirects (~D)"
                                                max-redirects))))
                       (t
                        (push (make-hop-response status headers* body* set-cookies
                                                 final-url)
                              history)
                        (incf redirect-hops)
                        (setf reuse-ok-p
                              (and keep-alive-p
                                   (or (eq negotiated-version :http/2)
                                       (http1-keeps-alive-p headers*))))
                        (handler-case
                            (let ((next (resolve-redirect-uri uri location))
                                  (hop-reuse reuse-ok-p)
                                  (hop-https https)
                                  (hop-idle-timeout (keep-alive-timeout hdrs)))
                              (when (and stream-body-p
                                         (redirect-keeps-body-p status method))
                                (error 'http-protocol-error
                                       :message
                                       "cannot replay streamed request body on redirect"))
                              (multiple-value-bind (m u h b ho po https?)
                                  (prepare-redirect-hop status uri next method body-octets
                                                        headers cookie-jar ae)
                                ;; the socket being released belongs to the old origin
                                (setf previous-pool-key pool-key*)
                                (setf method m
                                      uri u
                                      body-octets b
                                      body-stream-src nil
                                      stream-body-p nil
                                      chunked-p nil
                                      chunk-frame nil
                                      host ho
                                      port po
                                      https https?
                                      scheme (if https? "https" "http")
                                      wpos 0
                                      phase :reconnect)
                                ;; This hop's own route (#82): its proxy, asked again for
                                ;; the new URL, what to dial, absolute-form or CONNECT,
                                ;; its pool key. Then its request: Proxy-Authorization
                                ;; only on an absolute-form hop to the proxy, never
                                ;; inside a tunnel to the origin.
                                (setf route (hop-route (resolve-proxy proxy-cfg uri) uri)
                                      pool-key* (loop-pool-key (concatenate 'string (route-pool-key route)
                                                                            (first (%ss-tls-opts st)))
                                                               event-loop)
                                      headers (add-proxy-authorization h route)
                                      req-octets (build-request-octets
                                                  method uri headers body-octets
                                                  :absolute-p (route-absolute-form-p route)
                                                  :keep-alive keep-alive-p))
                                (reset-parser)
                                (next-tick
                                 (lambda ()
                                   (unless (async-request-canceled-p handle)
                                     ;; Prefer pool release over hard close when
                                     ;; the redirect hop can reuse the socket.
                                     (release-or-close :key previous-pool-key
                                                       :reuse hop-reuse
                                                       :conn-https hop-https
                                                       :idle-timeout hop-idle-timeout)
                                     (setf (async-request-canceled-p handle) nil)
                                     (do-connect))))))
                          (http-error (e) (fail e))
                          (error (e)
                            (fail (make-condition 'http-redirect-error
                                                  :message (princ-to-string e)))))))))
                 (finish-response ()
                   (cond
                     (streaming-final-p
                      (when body-feed
                        (async-body-eof body-feed))
                      (complete-request))
                     (t
                      (let* ((final-url (quri:render-uri uri))
                             (set-cookies (merge-response-cookies
                                           cookie-jar final-url hdrs))
                             (status (fast-http:http-status http)))
                        (multiple-value-bind (body* headers*)
                            (apply-response-content-encoding
                             (coerce body '(simple-array (unsigned-byte 8) (*)))
                             hdrs
                             :decompress (http-request-decompress request) :limits (%ss-limits st))
                          (follow-redirect status headers* body* set-cookies
                                           final-url))))))
                 (ragged-close-delimited-p ()
                   "Strict TLS EOF (#94): this HTTPS body was close-delimited
                  and its connection ended without a close_notify."
                   (and strict-tls-eof-p https tls
                        (funcall close-delimited-fn)
                        (tls-session-ragged-eof-p tls)))
                 (fail-ragged-eof ()
                   "Fail with TLS-RAGGED-EOF-ERROR. A body read whole goes
                  with it as the response it would have been, for the
                  CONTINUE restart; a streamed one is already the caller's."
                   (fail (make-condition
                          'tls-ragged-eof-error
                          :octets response-octets-seen
                          :response
                          (unless streaming-final-p
                            (let* ((final-url (quri:render-uri uri))
                                   (set-cookies (merge-response-cookies
                                                 cookie-jar final-url hdrs)))
                              (multiple-value-bind (body* headers*)
                                  (apply-response-content-encoding
                                   (coerce body '(simple-array (unsigned-byte 8) (*)))
                                   hdrs
                                   :decompress (http-request-decompress request) :limits (%ss-limits st))
                                (make-hop-response
                                 (fast-http:http-status http) headers* body*
                                 set-cookies final-url
                                 :history-for-final (reverse history))))))))
                 (call-on-loop (fn)
                   "Run FN on the loop thread (WAKE-CALL when the backend has it)."
                   (let ((wc (find-symbol "WAKE-CALL" :event-protocol)))
                     (if (and wc (fboundp wc))
                         (funcall wc event-backend event-loop fn)
                         (progn
                           (defer event-backend event-loop fn)
                           (ignore-errors
                            (wake event-backend event-loop))))))
                 (unpause-h2-threadsafe ()
                   "ON-SPACE runs on the body reader's thread; hop onto the loop."
                   (unless (async-request-canceled-p handle)
                     (call-on-loop #'unpause-h2)))
                 (unpause-h2 ()
                   "The body queue drained: send the held WINDOW_UPDATE credit."
                   (touch)
                   (setf read-paused-p nil)
                   (when h2-req-stream
                     (h2-stream-release-window h2-req-stream))
                   (when h2-mux
                     (h2-mux-kick h2-mux)))
                 (begin-h2-stream-body (status headers* set-cookies)
                   "Deliver headers + Gray body; DATA frames feed the queue."
                   (setf reuse-ok-p keep-alive-p
                         body-feed (make-async-body-input-stream
                                    :on-space #'unpause-h2-threadsafe)
                         (async-request-body-feed handle) body-feed
                         streaming-final-p t)
                   (multiple-value-bind (app-stream headers**)
                       (apply-response-content-encoding
                        body-feed headers*
                        :decompress (http-request-decompress request) :limits (%ss-limits st))
                     (setf streamed-response
                           (make-hop-response
                            status headers** app-stream set-cookies
                            (quri:render-uri uri)
                            :history-for-final (nreverse (copy-list history))))
                     (deliver-stream streamed-response)))
                 (on-h2-headers (h2-stream)
                   (touch)
                   (multiple-value-bind (status headers*)
                       (h2-streaming-status-headers h2-stream)
                     (let ((set-cookies
                             (merge-response-cookies cookie-jar
                                                     (quri:render-uri uri)
                                                     headers*)))
                       (when (and want-stream-p
                                  (not streaming-final-p)
                                  (not (will-follow-redirect-p status headers*)))
                         (begin-h2-stream-body status headers* set-cookies)))))
                 (on-h2-data (data start end)
                   (touch)
                   (cond
                     (streaming-final-p
                      (async-body-feed body-feed data :start start :end end)
                      ;; Backpressure is per stream: hold its WINDOW_UPDATE so the
                      ;; peer stops; the shared socket keeps reading other streams.
                      (when (and body-feed (async-body-full-p body-feed))
                        (setf read-paused-p t)
                        (when h2-req-stream
                          (setf (h2-stream-hold-window-p h2-req-stream) t))))
                     (t
                      ;; A body read whole stops at its limit (#154): fail this
                      ;; request; the mux and its other streams go on.
                      (let ((max (getf (%ss-limits st) :max-response-body-octets)))
                        (cond
                          ((async-request-canceled-p handle) nil)
                          ((and max (> (+ (length h2-body-buf) (- end start)) max))
                           (fail (make-condition 'http-response-too-large
                                                 :limit-name :max-response-body-octets
                                                 :limit max
                                                 :detail "body over the limit"
                                                 :message "body over the limit")))
                          (t (h2-buf-append h2-body-buf data start end)))))))
                 (on-h2-end (h2-stream)
                   (setf h2-callback-finished-p t)
                   (let ((tr (h2-streaming-trailers-table h2-stream)))
                     (cond
                       (streaming-final-p
                        (when streamed-response
                          (let ((writer (find-symbol (string '#:response-trailers)
                                                     :http-protocol)))
                            (when (and writer (fboundp writer))
                              (funcall (fdefinition `(setf ,writer))
                                       tr streamed-response))))
                        (when body-feed
                          (async-body-eof body-feed))
                        (complete-request))
                       (t
                        (unless (async-request-canceled-p handle)
                          (handler-case
                              (multiple-value-bind (status headers*)
                                  (h2-streaming-status-headers h2-stream)
                                (let ((set-cookies
                                        (merge-response-cookies cookie-jar
                                                                (quri:render-uri uri)
                                                                headers*))
                                      (body* (copy-seq h2-body-buf)))
                                  (multiple-value-bind (body* headers*)
                                      (apply-response-content-encoding
                                       (coerce body* '(simple-array (unsigned-byte 8) (*)))
                                       headers*
                                       :decompress (http-request-decompress request) :limits (%ss-limits st))
                                    (setf reuse-ok-p keep-alive-p)
                                    (follow-redirect status headers* body*
                                                     set-cookies
                                                     (quri:render-uri uri)
                                                     :trailers tr))))
                            ;; over a limit (#154), an unknown coding: this request fails, the
                            ;; mux's other streams go on
                            (http-error (e) (fail e))))))))
                 (%body-pipe-p (x)
                   (let ((s (find-symbol (string '#:http-body-pipe-p) :http-protocol)))
                     (and s (fboundp s) (funcall s x))))
                 (%pipe-listen (x)
                   (let ((s (find-symbol (string '#:http-body-pipe-listen) :http-protocol)))
                     (and s (fboundp s) (funcall s x))))
                 (%pipe-eof (x)
                   (let ((s (find-symbol (string '#:http-body-pipe-eof-p) :http-protocol)))
                     (and s (fboundp s) (funcall s x))))
                 (%pipe-read (x seq start end)
                   (let ((s (find-symbol (string '#:http-body-pipe-read-available)
                                         :http-protocol)))
                     (if (and s (fboundp s))
                         (funcall s x seq start end)
                         start)))
                 (%pipe-set-on-data (x fn)
                   (let ((acc (find-symbol (string '#:body-pipe-on-data) :http-protocol)))
                     (when acc
                       (funcall (fdefinition `(setf ,acc)) fn x))))
                 (try-h2-request-body ()
                   "Send one DATA chunk from the request stream/pipe. T if bytes queued."
                   (when (or (not stream-body-p) h2-req-end-p (null h2-req-stream)
                             (null h2-mux))
                     (return-from try-h2-request-body nil))
                   (cond
                     ((%body-pipe-p body-stream-src)
                      (unless (%pipe-listen body-stream-src)
                        (return-from try-h2-request-body nil))
                      (let* ((end (%pipe-read body-stream-src body-read-buf
                                              0 (length body-read-buf)))
                             (n (- end 0)))
                        (cond
                          ((plusp n)
                           (h2-write-data nil h2-req-stream
                                          (subseq body-read-buf 0 n)
                                          :end-stream nil)
                           t)
                          ((%pipe-eof body-stream-src)
                           (h2-write-data nil h2-req-stream #()
                                          :end-stream t)
                           (setf h2-req-end-p t
                                 stream-body-p nil)
                           t)
                          (t nil))))
                     (t
                      (let ((n (read-sequence body-read-buf body-stream-src)))
                        (cond
                          ((plusp n)
                           (h2-write-data nil h2-req-stream
                                          (subseq body-read-buf 0 n)
                                          :end-stream nil)
                           t)
                          (t
                           (h2-write-data nil h2-req-stream #()
                                          :end-stream t)
                           (setf h2-req-end-p t
                                 stream-body-p nil)
                           t))))))
                 (install-pipe-wake ()
                   (when (%body-pipe-p body-stream-src)
                     (%pipe-set-on-data
                      body-stream-src
                      (lambda ()
                        (call-on-loop
                         (lambda ()
                           (unless (or (async-request-canceled-p handle) (null h2-mux))
                             (h2-mux-kick h2-mux))))))))
                 (hand-socket-to-mux (mux)
                   "MUX now owns the socket. The armed IO handle goes with it
                  (re-registering a live fd in the same tick upsets libev)."
                   (when (and io-cell (async-request-io-handle handle))
                     (setf (car io-cell)
                           (h2-mux-adopt-io mux (async-request-io-handle handle) io-dir)))
                   (setf io-cell nil
                         io-dir nil
                         (async-request-io-handle handle) nil
                         (async-request-socket handle) nil
                         (async-request-tls-stream handle) nil
                         sock nil
                         tls nil
                         fd nil))
                 (begin-h2 (&key mux)
                   "Open this request's stream on MUX, or on a new H2-MUX for the
                  connection that just negotiated h2 (its session writes the
                  client preface + SETTINGS, RFC 9113 §3.4). HEADERS go out at
                  once; the mux drives the socket from here on. A pooled MUX
                  that fails the open is dropped and the request dials."
                   (unless (ensure-http2)
                     (return-from begin-h2
                       (fail (make-condition 'http-version-not-available
                                             :requested version-pref
                                             :negotiated nil
                                             :message "http2 system not loadable"))))
                   (let ((fresh (null mux)))
                     (when fresh
                       (let* ((pump (make-instance 'async-h2-pump-stream))
                              (session (make-async-h2-session
                                        pump
                                        :stream-class 'async-h2-streaming-client-stream)))
                         (setf mux (make-h2-mux sock :tls tls
                                                     :session session :pump pump
                                                     :event-backend event-backend
                                                     :event-loop event-loop
                                                     :pool pool
                                                     :key (h2-pool-key pool-key*)))
                         (hand-socket-to-mux mux)))
                     (touch)
                     (setf negotiated-version :http/2
                           phase :h2
                           h2-callback-finished-p nil
                           h2-req-end-p nil
                           streamed-response nil
                           (fill-pointer h2-body-buf) 0)
                     (ensure-http-version-available version-pref negotiated-version
                                                    :backend-name "async")
                     ;; Stream uploads: HEADERS without END_STREAM, DATA as we read.
                     (handler-case
                         (setf h2-req-stream
                               (h2-mux-open-stream mux #'fail #'try-h2-request-body
                                                   method uri headers
                                                   :end-stream (not stream-body-p)
                                                   :body (if stream-body-p nil body-octets))
                               h2-mux mux)
                       (serious-condition (e)
                         (cond
                           (fresh
                            (h2-mux-close mux)
                            (fail (make-condition 'http-connection-error
                                                  :message (%h2-condition-message e))))
                           (t
                            (pool-discard pool mux)
                            (do-connect)))
                         (return-from begin-h2 nil)))
                     (when (typep h2-req-stream 'async-h2-stream-hooks)
                       (setf (h2-stream-on-headers h2-req-stream) #'on-h2-headers
                             (h2-stream-on-data h2-req-stream) #'on-h2-data
                             (h2-stream-on-end h2-req-stream) #'on-h2-end))
                     (setf (async-request-cancel-hook handle)
                           (lambda ()
                             (call-on-loop
                              (lambda ()
                                (when h2-mux
                                  (release-h2-stream t))))))
                     (install-pipe-wake)
                     (h2-mux-repool mux)
                     (h2-mux-kick mux)))
                 (begin-origin-io ()
                   "After TCP (and optional SOCKS), start TLS or HTTP write."
                   (cond
                     ((and (not https) (eq version-pref :http/2))
                      (fail (make-condition 'http-version-not-available
                                            :requested :http/2
                                            :negotiated nil
                                            :message "cleartext h2c not implemented")))
                     (https
                      (setf tls (if (and (route-tls-p route) tls)
                                    ;; TLS to the origin inside the proxy's TLS tunnel (#53)
                                    (make-tunneled-tls-session
                                     tls host
                                     :verify verify
                                     :alpn-protocols (alpn-offer version-pref)
                                     ;; the client's TLS options, as for a direct origin (#127)
                                     :context (second (%ss-tls-opts st))
                                     :peer-check (third (%ss-tls-opts st)))
                                    (make-tls-session
                                     fd host
                                     :verify verify
                                     :alpn-protocols (alpn-offer version-pref)
                                     :context (second (%ss-tls-opts st))
                                     :peer-check (third (%ss-tls-opts st))))
                            (async-request-tls-stream handle) tls
                            phase :tls-hs)
                      (arm-io :write)
                      (next-tick (lambda () (on-io :ok))))
                     (t
                      (setf negotiated-version :http/1.1
                            phase :write)
                      (arm-io :write)
                      (next-tick (lambda () (on-io :ok))))))
                 (%socks-append (octets n)
                   (loop for i below n
                         do (vector-push-extend (aref octets i) socks-in)))
                 (%socks-write-step ()
                   (let ((n (socket-send-octets sock socks-out socks-wpos
                                                (length socks-out))))
                     (cond
                       ((null n) (arm-io :write) nil)
                       ((zerop n) (arm-io :write) nil)
                       (t
                        (incf socks-wpos n)
                        (if (>= socks-wpos (length socks-out))
                            t
                            (progn (arm-io :write) nil))))))
                 (do-socks ()
                   "SOCKS5 state machine on the cleartext socket."
                   (handler-case
                       (ecase socks-step
                         (:greet-write
                          (when (%socks-write-step)
                            (setf socks-step :greet-read
                                  (fill-pointer socks-in) 0)
                            (arm-io :read)))
                         (:greet-read
                          (let ((n (socket-recv-octets sock recv-buf)))
                            (when (null n) (arm-io :read) (return-from do-socks))
                            (when (zerop n)
                              (return-from do-socks
                                (fail (make-condition 'http-connection-error
                                                      :message "SOCKS5 EOF on greet"))))
                            (%socks-append recv-buf n)
                            (when (>= (fill-pointer socks-in) 2)
                              (unless (= (aref socks-in 0) #x05)
                                (return-from do-socks
                                  (fail (make-condition 'http-connection-error
                                                        :message "not SOCKS5"))))
                              (let ((method (aref socks-in 1)))
                                (case method
                                  (#x00
                                   (setf socks-out (socks5-connect-request
                                                    host port
                                                    :remote-dns (route-remote-dns-p route))
                                         socks-wpos 0
                                         socks-step :connect-write)
                                   (arm-io :write)
                                   (next-tick #'do-socks))
                                  (#x02
                                   (unless (route-user route)
                                     (return-from do-socks
                                       (fail (make-condition
                                              'http-connection-error
                                              :message "SOCKS5 auth required"))))
                                   (setf socks-out (socks5-userpass-request
                                                    (route-user route) (route-password route))
                                         socks-wpos 0
                                         socks-step :auth-write)
                                   (arm-io :write)
                                   (next-tick #'do-socks))
                                  (t
                                   (fail (make-condition
                                          'http-connection-error
                                          :message
                                          (format nil "SOCKS5 method ~D rejected"
                                                  method)))))))))
                         (:auth-write
                          (when (%socks-write-step)
                            (setf socks-step :auth-read
                                  (fill-pointer socks-in) 0)
                            (arm-io :read)))
                         (:auth-read
                          (let ((n (socket-recv-octets sock recv-buf)))
                            (when (null n) (arm-io :read) (return-from do-socks))
                            (when (zerop n)
                              (return-from do-socks
                                (fail (make-condition 'http-connection-error
                                                      :message "SOCKS5 EOF on auth"))))
                            (%socks-append recv-buf n)
                            (when (>= (fill-pointer socks-in) 2)
                              (unless (zerop (aref socks-in 1))
                                (return-from do-socks
                                  (fail (make-condition 'http-connection-error
                                                        :message "SOCKS5 auth failed"))))
                              (setf socks-out (socks5-connect-request
                                               host port
                                               :remote-dns (route-remote-dns-p route))
                                    socks-wpos 0
                                    socks-step :connect-write)
                              (arm-io :write)
                              (next-tick #'do-socks))))
                         (:connect-write
                          (when (%socks-write-step)
                            (setf socks-step :connect-read
                                  (fill-pointer socks-in) 0)
                            (arm-io :read)))
                         (:connect-read
                          (let ((n (socket-recv-octets sock recv-buf)))
                            (when (null n) (arm-io :read) (return-from do-socks))
                            (when (zerop n)
                              (return-from do-socks
                                (fail (make-condition 'http-connection-error
                                                      :message "SOCKS5 EOF on connect"))))
                            (%socks-append recv-buf n)
                            (let ((len (socks5-reply-length socks-in)))
                              (when len
                                (unless (socks5-reply-ok-p socks-in)
                                  (return-from do-socks
                                    (fail (make-condition
                                           'http-connection-error
                                           :message
                                           (format nil "SOCKS5 CONNECT failed status=~D"
                                                   (aref socks-in 1))))))
                                (begin-origin-io))))))
                     (http-error (e) (fail e))
                     (error (e)
                       (fail (make-condition 'http-connection-error
                                             :message (princ-to-string e))))))
                 (%connect-append (octets n)
                   (loop for i below n
                         do (vector-push-extend (aref octets i) connect-in)))
                 (%connect-write-step ()
                   (multiple-value-bind (pos done want)
                       ;; inside the TLS session of an https:// proxy (#53)
                       (%write-octets connect-out connect-wpos (length connect-out))
                     (setf connect-wpos pos)
                     (cond
                      (want (arm-tls-want want) nil)
                      (done t)
                      (t (arm-io :write) nil))))
                 (do-http-connect ()
                   "HTTP CONNECT tunnel (dexador make-connect-stream) before TLS."
                   (handler-case
                       (ecase connect-step
                         (:write
                          (when (%connect-write-step)
                            (setf connect-step :read
                                  (fill-pointer connect-in) 0)
                            (arm-io :read)))
                         (:read
                          (multiple-value-bind (n want)
                              ;; inside the TLS session of an https:// proxy (#53)
                              (if tls
                                  (tls-read-octets tls recv-buf)
                                  (values (socket-recv-octets sock recv-buf) nil))
                            (when (null n)
                              (if want (arm-tls-want want) (arm-io :read))
                              (return-from do-http-connect))
                            (when (zerop n)
                              (return-from do-http-connect
                                (fail (make-condition 'http-connection-error
                                                      :message "proxy CONNECT EOF"))))
                            (%connect-append recv-buf n)
                            (let ((max (getf (%ss-limits st) :max-response-header-octets)))
                              (when (and max (> (length connect-in) max)
                                         (null (%header-block-end connect-in)))
                                (error 'http-response-too-large
                                       :limit-name :max-response-header-octets :limit max
                                       :detail "proxy CONNECT reply header block over the limit"
                                       :message "proxy CONNECT reply header block over the limit")))
                            (let ((hend (%header-block-end connect-in)))
                              (when hend
                                (unless (connect-response-ok-p connect-in)
                                  (return-from do-http-connect
                                    (fail (make-condition
                                           'http-connection-error
                                           :message
                                           (format nil "proxy CONNECT failed: ~A"
                                                   (encoding-protocol:decode-utf-8-lenient connect-in :end (min hend 120)))))))
                                (begin-origin-io))))))
                     (http-error (e) (fail e))
                     (error (e)
                       (fail (make-condition 'http-connection-error
                                             :message (princ-to-string e))))))
                 (on-connected ()
                   (set-socket-nonblocking sock t)
                   (cond
                     ((eq (route-form route) :socks5)
                      (setf phase :socks
                            socks-step :greet-write
                            socks-out (socks5-greeting :username (route-user route))
                            socks-wpos 0
                            (fill-pointer socks-in) 0)
                      (arm-io :write)
                      (next-tick (lambda () (on-io :ok))))
                     ((and (route-tls-p route) (null tls))
                      ;; https:// proxy: TLS to it before any octet of CONNECT or the request,
                      ;; verified against the proxy's host name (curl, urllib3; #53). The
                      ;; handshake comes back here with TLS set.
                      (setf tls (make-tls-session fd (route-host route)
                                                  :verify verify
                                                  :alpn-protocols '("http/1.1")
                                                  :context (fifth (%ss-tls-opts st)))
                            (async-request-tls-stream handle) tls
                            phase :proxy-tls-hs)
                      (arm-io :write)
                      (next-tick (lambda () (on-io :ok))))
                     ((eq (route-form route) :connect)
                      (setf phase :http-connect
                            connect-step :write
                            connect-out (build-connect-request-octets
                                         host port
                                         :proxy-authorization
                                         (make-secret
                                          (proxy-authorization-value
                                           (route-user route) (route-password route))))
                            connect-wpos 0
                            (fill-pointer connect-in) 0)
                      (arm-io :write)
                      (next-tick (lambda () (on-io :ok))))
                     (t (begin-origin-io))))
                 (do-tls-hs ()
                   (loop
                     (ecase (tls-handshake-step tls)
                       (:done
                        (when (eq phase :proxy-tls-hs)
                          ;; TLS to the https:// proxy is up, its certificate checked against
                          ;; its host name: CONNECT or the request go inside it (#53)
                          (return (on-connected)))
                        (let* ((alpn (tls-selected-alpn tls))
                               (got (or (http-version-from-alpn alpn) :http/1.1)))
                          (setf negotiated-version got)
                          (handler-case
                              (ensure-http-version-available
                               version-pref got :backend-name "async")
                            (http-version-not-available (e)
                              (return (fail e))))
                          (if (eq got :http/2)
                              (return (begin-h2))
                              (progn
                                (setf phase :write)
                                (arm-io :write)
                                (return (do-write))))))
                       (:want-read
                        (arm-io :read)
                        (return))
                       (:want-write
                        (arm-io :write)
                        (return)))))
                 (arm-tls-want (want)
                   "Map TLS WANT_* to a single register-io direction (never :read-write)."
                   (arm-io (ecase want
                             (:want-read :read)
                             (:want-write :write))))
                 (do-write ()
                   "Write headers (+ optional body vector), or streamed body."
                   (loop
                     (cond
                       ;; 1) headers / full materialized request
                       ((and req-octets (< wpos (length req-octets)))
                        (multiple-value-bind (pos done want)
                            (%write-octets req-octets wpos (length req-octets))
                          (setf wpos pos)
                          (cond
                            (want (arm-tls-want want) (return))
                            ((not done) (return))
                            ((not stream-body-p)
                             (setf phase :read
                                   replay-octets req-octets
                                   req-octets nil)
                             (arm-io :read)
                             (return))
                            (t
                             (setf req-octets nil)
                             (%load-next-chunk)
                             (unless chunk-frame
                               (setf phase :read)
                               (arm-io :read)
                               (return))))))
                       ;; 2) stream body (chunked frames or raw length-delimited)
                       (stream-body-p
                        (unless chunk-frame
                          (%load-next-chunk)
                          (unless chunk-frame
                            (setf phase :read)
                            (arm-io :read)
                            (return)))
                        (multiple-value-bind (pos done want)
                            (%write-octets chunk-frame wpos (length chunk-frame))
                          (setf wpos pos)
                          (cond
                            (want (arm-tls-want want) (return))
                            ((not done) (return))
                            ((eq chunk-frame +chunked-terminator+)
                             (setf phase :read
                                   chunk-frame nil)
                             (arm-io :read)
                             (return))
                            (t
                             (%load-next-chunk)
                             (unless chunk-frame
                               (setf phase :read)
                               (arm-io :read)
                               (return))))))
                       (t
                        (setf phase :read)
                        (arm-io :read)
                        (return)))))
                 (do-read ()
                   (when read-paused-p
                     (return-from do-read nil))
                   (loop
                     (when read-paused-p
                       (return))
                     (multiple-value-bind (n want)
                         (if tls
                             (tls-read-octets tls recv-buf)
                             (values (socket-recv-octets sock recv-buf) nil))
                       (cond
                         ((null n)
                          (when want (arm-tls-want want))
                          (return))
                         ((and (zerop n) (stale-pooled-p))
                          (retry-on-fresh-connection)
                          (return))
                         ((zerop n)
                          ;; EOF: an empty octet vector (fast-http rejects a T vector #())
                          (funcall parse! (make-array 0 :element-type '(unsigned-byte 8)))
                          (cond
                            ((not (funcall finishedp))
                             ;; Typed (#64): HTTP-RETRY resends an idempotent
                             ;; request whose response was cut off.
                             (fail (make-condition
                                    'http-incomplete-response
                                    :octets response-octets-seen)))
                            ((ragged-close-delimited-p)
                             (fail-ragged-eof))
                            (t (finish-response)))
                          (return))
                         (t
                          (incf response-octets-seen n)
                          (when (handler-case
                                    (funcall parse! recv-buf :end n)
                                  (fast-http:fast-http-error (e)
                                    ;; Only the parser's own errors are a parse failure; a body
                                    ;; sink's or a header hook's error (and an HTTP-ERROR such as a
                                    ;; refused transfer coding) is signalled as it is.
                                    ;; Keep raw bytes: reuse bugs (pooled sockets)
                                    ;; show up as mid-stream parses.
                                    (error 'http-protocol-error
                                           :message
                                           (format nil "response parse failed (pooled=~A n=~D): ~A; bytes: ~S"
                                                   from-pool-p n e
                                                   (encoding-protocol:decode-utf-8-lenient recv-buf :end (min n 160))))))
                            (finish-response)
                            (return))
                          (when read-paused-p
                            (return)))))))
                 (on-io (status &optional code)
                   ;; (STATUS &optional CODE), like every IO callback: libuv calls
                   ;; (:ERROR code) on a failed poll. A one-argument ON-IO made
                   ;; that call itself fail, libuv only warned, and the request
                   ;; never completed (#62).
                   (when (or (async-request-canceled-p handle)
                             (eq phase :reconnect))
                     (return-from on-io nil))
                   (touch)
                   (when (eq status :error)
                     ;; The poll itself failed (libuv: the peer reset the socket).
                     ;; On a stale pooled socket that is the same as EOF before
                     ;; the response.
                     (return-from on-io
                       (if (and (member phase '(:write :read)) (stale-pooled-p))
                           (retry-on-fresh-connection)
                           (fail (make-condition
                                  (if (member phase '(:tls-hs :proxy-tls-hs))
                                      'http-tls-error
                                      'http-connection-error)
                                  :message (poll-error-message code))))))
                   (handler-case
                       (ecase phase
                         (:connecting
                          (when (tcp-connect-finish sock)
                            (on-connected)))
                         (:socks (do-socks))
                         (:proxy-tls-hs (do-tls-hs))
                         (:http-connect (do-http-connect))
                         (:tls-hs (do-tls-hs))
                         (:h2 nil)
                         (:write (do-write))
                         (:read (do-read)))
                     (http-error (e)
                       (if (and (typep e 'http-connection-error)
                                (member phase '(:write :read))
                                (stale-pooled-p))
                           (retry-on-fresh-connection)
                           (fail e)))
                     (serious-condition (e)
                       ;; ECONNRESET / EPIPE on a pooled socket the server
                       ;; already closed: same as EOF before the response.
                       (if (and (member phase '(:write :read)) (stale-pooled-p))
                           (retry-on-fresh-connection)
                           (fail (make-condition
                                  (if (or https tls) 'http-tls-error 'http-connection-error)
                                  :message (princ-to-string e))))))))
              ;; RFC 9113 h2c prior-knowledge is P2 — fail before TCP.
              (when (and (not https) (eq version-pref :http/2))
                (error 'http-version-not-available
                       :requested :http/2
                       :negotiated nil
                       :message "cleartext h2c not implemented"))
              (build-headers-and-body)
              (reset-parser)
              (with-event-backend (event-backend)
                (with-event-loop-var (event-loop)
                  (let ((total (%timeout-seconds request client)))
                    (when total
                      (setf (async-request-timer-handle handle)
                            (sleep* event-backend event-loop total
                                    :callback
                                    (lambda ()
                                      (fail (make-condition
                                             'http-timeout-error
                                             :message
                                             (format nil "request timed out after ~,1F s (~A)"
                                                     total (quri:uri-host uri)))))))))
                  (when (watchdog-tick)
                    (touch)
                    (arm-idle-watchdog (watchdog-tick)))
                  (defer event-backend event-loop #'do-connect)))
              handle)))))))
