(in-package #:http-backend-async)

;;; RFC 8441 Extended CONNECT WebSocket over HTTP/2 (cl-stack#84).
;;;
;;; Async-first: same TCP → TLS WANT_* → async-h2-pump-stream path as send-async.
;;; I/O runs on the event loop (register-io). No BT reader / no blocking
;;; connect-to-tls-server. Blocking CONNECT awaits open then keeps a loop-pump
;;; thread (event-protocol:run only).

(defvar *fast-websocket-loaded* nil)

(defun ensure-fast-websocket ()
  (or *fast-websocket-loaded*
      (with-soft-load-lock ()
        (or *fast-websocket-loaded*
            (setf *fast-websocket-loaded*
                  (soft-load-system "fast-websocket"))))))

(defmethod backend-ws-transports ((backend async-backend))
  "RFC 8441 Extended CONNECT when http2/client + fast-websocket load."
  (declare (ignore backend))
  (if (and (ensure-http2) (ensure-fast-websocket))
      '(:http/2)
      '()))

(defun make-extended-connect-ws-headers (url &key headers protocols scheme)
  "RFC 8441 header alist (protocol-owned shape)."
  (make-http2-websocket-connect-headers
   url headers :scheme scheme :protocols protocols))

;;; Slots/accessors exist at compile time; http2 mixins mixed in at load.
(defclass async-h2-ws-payload-mixin ()
  ((payload :initform (make-array 0 :element-type '(unsigned-byte 8)
                                  :adjustable t :fill-pointer 0)
            :accessor h2-ws-payload)
   (got-headers-p :initform nil :accessor h2-ws-got-headers-p)
   (peer-ended-p :initform nil :accessor h2-ws-peer-ended-p)))

(defun %ensure-h2-ws-stream-class ()
  "CLIENT-STREAM that queues DATA for RFC 6455 parsing."
  (with-soft-load-lock ()
    (%ensure-h2-ws-stream-class-1)))

(defun %ensure-h2-ws-stream-class-1 ()
  (ensure-http2)
  (let ((client-stream (find-symbol "CLIENT-STREAM" :http2/client))
        (header-m (find-symbol "HEADER-COLLECTING-MIXIN" :http2/core))
        (apply-data (find-symbol "APPLY-DATA-FRAME" :http2/core))
        (peer-ends (find-symbol "PEER-ENDS-HTTP-STREAM" :http2/core))
        (process-end (find-symbol "PROCESS-END-HEADERS" :http2/core)))
    (unless (and client-stream header-m apply-data)
      (error 'ws-transport-not-available
             :requested :http/2
             :message "http2 missing CLIENT-STREAM / APPLY-DATA-FRAME"))
    (unless (find-class 'async-h2-ws-stream nil)
      (eval `(defclass async-h2-ws-stream
                 (,client-stream ,header-m async-h2-ws-payload-mixin)
               ())))
    (eval `(defmethod ,apply-data ((stream async-h2-ws-stream) data start end)
             (loop for i from start below end
                   do (vector-push-extend (aref data i) (h2-ws-payload stream)))
             ;; Credit the octets back at once (#152): without WINDOW_UPDATE the
             ;; peer stopped after 64 KiB. The payload is bounded by
             ;; *WS-MAX-MESSAGE-OCTETS* instead.
             (%h2-write-window-update stream (- end start))))
    (when process-end
      (eval `(defmethod ,process-end :after ((connection t) (stream async-h2-ws-stream))
               (declare (ignore connection))
               (setf (h2-ws-got-headers-p stream) t))))
    (when peer-ends
      (eval `(defmethod ,peer-ends :after ((stream async-h2-ws-stream))
               (setf (h2-ws-peer-ended-p stream) t))))
    t))

(defvar *ws-max-message-octets* (* 64 1024 1024)
  "The most octets one WebSocket message may take, its fragments together
   (#153). Past it the client sends Close 1009 (message too big), fires
   :ERROR and closes. NIL: fast-websocket's own frame limit only. The default
   for a client made without :MAX-MESSAGE-OCTETS (#157), read at connect.")

(defvar *ws-close-timeout* 5
  "Seconds allowed for the closing handshake, including a blocked Close reply.
   The default for a client made without :CLOSE-TIMEOUT (#157), read at connect.")

(defclass async-ws-connection (ws-protocol:ws-connection)
  ((event-backend :initarg :event-backend :reader async-ws-event-backend)
   (event-loop :initarg :event-loop :reader async-ws-event-loop)
   (socket :initarg :socket :accessor async-ws-socket)
   (tls :initarg :tls :accessor async-ws-tls)
   (fd :initarg :fd :accessor async-ws-fd)
   (h2-pump :initarg :h2-pump :reader async-ws-h2-pump)
   (h2-session :initarg :h2-session :reader async-ws-h2-session)
   (h2-stream :initarg :h2-stream :accessor async-ws-h2-stream)
   (io-handle :initform nil :accessor async-ws-io-handle)
   (io-dir :initform nil :accessor async-ws-io-dir)
   (phase :initform :ws-open :accessor async-ws-phase)
   (out :initform nil :accessor async-ws-out)
   (out-pos :initform 0 :accessor async-ws-out-pos)
   (pending :initform nil :accessor async-ws-pending
            :documentation "Frames waiting for the HTTP/2 send window: (frame . offset) entries in order.")
   (recv-buf :initform (make-array 65536 :element-type '(unsigned-byte 8))
             :reader async-ws-recv-buf)
   (handlers :initform (make-hash-table :test #'eq) :accessor async-ws-handlers)
   (parser :initform nil :accessor async-ws-parser)
   (closed-p :initform nil :accessor async-ws-closed-p)
   (loop-thread :initform nil :accessor async-ws-loop-thread)
   (owns-loop-p :initform nil :accessor async-ws-owns-loop-p)
   ;; Closing handshake (#153), RFC 6455 §7.1.
   (close-sent-p :initform nil :accessor async-ws-close-sent-p)
   (close-received-p :initform nil :accessor async-ws-close-received-p)
   (close-after-flush-p :initform nil :accessor async-ws-close-after-flush-p
                        :documentation "Tear down once the output is written.")
   (close-fired-p :initform nil :accessor async-ws-close-fired-p)
   (close-timer :initform nil :accessor async-ws-close-timer)
   (max-message-octets :initarg :max-message-octets :initform nil
                       :accessor async-ws-max-message-octets
                       :documentation "The client's :MAX-MESSAGE-OCTETS, else *WS-MAX-MESSAGE-OCTETS* at connect.")
   (close-timeout :initarg :close-timeout :initform 5 :accessor async-ws-close-timeout
                  :documentation "The client's :CLOSE-TIMEOUT, else *WS-CLOSE-TIMEOUT* at connect.")
   (message-octets :initform 0 :accessor async-ws-message-octets
                   :documentation "Octets fed to the parser since the last whole message.")
   (in-buf :initform (make-array 0 :element-type '(unsigned-byte 8)
                                   :adjustable t :fill-pointer 0)
           :reader async-ws-in-buf
           :documentation "Inbound octets short of a whole frame (%WS-FRAME-SIZE).")))

(defun %fw-sym (name)
  (or (find-symbol name :fast-websocket)
      (error "fast-websocket symbol ~a missing" name)))

(defun %h2-sym (name &rest packages)
  (or (loop for p in packages
            for s = (and (find-package p) (find-symbol name p))
            when s return s)
      (error "http2 symbol ~a not found in ~a" name packages)))

(defun %async-ws-fire (conn event &rest args)
  (let ((fn (gethash event (async-ws-handlers conn))))
    (when fn (ignore-errors (apply fn args)))))

(defun %take-ws-payload (h2-stream)
  (let* ((buf (h2-ws-payload h2-stream))
         (n (fill-pointer buf)))
    (when (plusp n)
      (let ((out (make-array n :element-type '(unsigned-byte 8))))
        (replace out buf :end2 n)
        (setf (fill-pointer buf) 0)
        out))))

(defun %async-ws-queue-frame (conn data type &key code)
  "Queue one WebSocket frame for CONN's HTTP/2 stream. Loop thread only;
   %ASYNC-WS-FEED-PENDING writes it as DATA frames while the peer's window
   allows, in order."
  (ensure-fast-websocket)
  (let ((frame (funcall (symbol-function (%fw-sym "COMPOSE-FRAME"))
                        data :type type :code code :masking t)))
    (setf (async-ws-pending conn)
          (nconc (async-ws-pending conn) (list (cons frame 0))))
    frame))

(defun %h2-stream-window (stream)
  "The peer's HTTP/2 send window for STREAM: the smaller of the stream and
connection windows (0 when the peer has not credited any octets)."
  (let ((available (find-symbol "AVAILABLE-WINDOW-SIZE" :http2/core)))
    (if (and available (fboundp available))
        (max 0 (funcall available stream))
        most-positive-fixnum)))

(defun %async-ws-feed-pending (conn)
  "Move CONN's queued WebSocket frames into the HTTP/2 pump as DATA frames of
at most 16 KiB while the peer's stream and connection windows allow. A frame
that does not fit waits in the queue for the next WINDOW_UPDATE. Loop thread only."
  (let ((stream (async-ws-h2-stream conn))
        (session (async-ws-h2-session conn)))
    (loop
      with queue = (async-ws-pending conn)
      for entry = (first queue)
      while entry
      do (let* ((frame (car entry))
                (pos (cdr entry))
                (remaining (- (length frame) pos))
                (window (%h2-stream-window stream))
                (n (min remaining 16384 window)))
           (when (<= n 0) (return))
           (h2-write-data session stream
                          (if (and (zerop pos) (= n (length frame)))
                              frame
                              (subseq frame pos (+ pos n)))
                          :end-stream nil)
           (let ((next (+ pos n)))
             (if (>= next (length frame))
                 (setf queue (rest queue)
                       (async-ws-pending conn) queue)
                 (setf (cdr entry) next)))))))

(defun %async-ws-fire-close (conn code reason)
  "Fire :CLOSE once."
  (unless (async-ws-close-fired-p conn)
    (setf (async-ws-close-fired-p conn) t)
    (%async-ws-fire conn :close :code code :reason reason)))

(defun %async-ws-send-close (conn code reason &optional (timeout (async-ws-close-timeout conn)))
  "Queue one Close and bound the handshake even when DATA has no credit."
  (unless (async-ws-close-sent-p conn)
    (setf (async-ws-close-sent-p conn) t
          (ws-protocol:ready-state conn) :closing)
    (%async-ws-queue-frame conn (or reason "") :close :code code)
    ;; Peer replies and protocol errors can also wait forever for WINDOW_UPDATE.
    (setf (async-ws-close-timer conn)
          (sleep* (async-ws-event-backend conn) (async-ws-event-loop conn) timeout
                  :callback
                  (lambda ()
                    (setf (async-ws-close-timer conn) nil)
                    (unless (async-ws-closed-p conn)
                      (%async-ws-teardown conn :code code :reason "close timeout")))))))

(defun %async-ws-peer-close (conn code reason)
  "The peer's Close: fire :CLOSE with its code and reason, echo it (unless
   ours went first) and close the socket once that is written (RFC 6455 §5.5.1)."
  (unless (async-ws-close-received-p conn)
    (setf (async-ws-close-received-p conn) t
          (ws-protocol:ready-state conn) :closing)
    (%async-ws-fire-close conn code (and reason (plusp (length reason)) reason))
    (%async-ws-send-close conn (and code (/= code 1005) (/= code 1006) code) nil)
    (setf (async-ws-close-after-flush-p conn) t)))

(defun %async-ws-fail-protocol (conn code reason)
  "A frame the parser refused (CODE: 1002 protocol error, 1009 too big, 1007
   bad UTF-8): fire :ERROR, send Close CODE, close after it is written."
  (%async-ws-fire conn :error
                  (make-condition 'ws-protocol:ws-protocol-error
                                  :message (format nil "~A: ~A" code reason)))
  (setf (async-ws-parser conn) nil)
  (%async-ws-send-close conn code nil)
  (setf (async-ws-close-after-flush-p conn) t))

(defun %async-ws-install-parser (conn)
  "The RFC 6455 frame parser for CONN's inbound octets. Runs on the loop
   thread, inside %ASYNC-WS-DRAIN-PAYLOAD: frames it queues (Pong, the Close
   echo) go out with the next %ASYNC-WS-SERVICE-OUT."
  (ensure-fast-websocket)
  (let* ((make-ws (symbol-function (%fw-sym "MAKE-WS")))
         (make-parser (symbol-function (%fw-sym "MAKE-PARSER")))
         (ws (funcall make-ws))
         (max (async-ws-max-message-octets conn)))
    (setf (async-ws-parser conn)
          (apply make-parser ws
                 :require-masking nil
                 :message-callback
                 (lambda (msg)
                   (setf (async-ws-message-octets conn) 0)
                   (unless (async-ws-close-received-p conn)
                     (%async-ws-fire conn :message msg)))
                 ;; RFC 6455 §5.5.2: a Ping is answered with a Pong of its payload.
                 :ping-callback
                 (lambda (payload)
                   (unless (async-ws-close-sent-p conn)
                     (%async-ws-queue-frame conn payload :pong)))
                 :pong-callback
                 (lambda (payload) (%async-ws-fire conn :pong payload))
                 :close-callback
                 (lambda (reason &key code)
                   (%async-ws-peer-close conn code reason))
                 :error-callback
                 (lambda (code reason)
                   (%async-ws-fail-protocol conn code reason))
                 (when max (list :max-length (min max #x3ffffff)))))))

(defun %ws-url-parts (url)
  (let* ((uri (quri:uri url))
         (scheme (string-downcase (or (quri:uri-scheme uri) "wss")))
         (https-p (member scheme '("wss" "https") :test #'string=))
         (host (or (quri:uri-host uri)
                   (error 'ws-protocol:ws-handshake-error
                          :message "WebSocket URL missing host")))
         (port (or (quri:uri-port uri) (if https-p 443 80))))
    (unless https-p
      (error 'ws-protocol:ws-handshake-error
             :message "Extended CONNECT requires wss:// (TLS ALPN h2)"))
    (values host port uri)))

(defun %async-ws-stop-io (conn)
  (when-let ((io (async-ws-io-handle conn)))
    (ignore-errors (cancel (async-ws-event-backend conn) io))
    (setf (async-ws-io-handle conn) nil
          (async-ws-io-dir conn) nil)))

(defun %async-ws-teardown (conn &key (stop-loop t) (code nil) (reason nil))
  "Close CONN's socket and TLS session and drop its fd from the loop. Fires
   :CLOSE (CODE, REASON) unless it already fired."
  (%async-ws-stop-io conn)
  (when-let ((timer (async-ws-close-timer conn)))
    (ignore-errors (cancel (async-ws-event-backend conn) timer))
    (setf (async-ws-close-timer conn) nil))
  (ignore-errors (tls-close (async-ws-tls conn)))
  (setf (async-ws-tls conn) nil)
  (ignore-errors (close-socket (async-ws-socket conn)))
  (setf (async-ws-socket conn) nil
        (async-ws-pending conn) nil
        (async-ws-closed-p conn) t
        (ws-protocol:ready-state conn) :closed)
  (%async-ws-fire-close conn code reason)
  (when (and stop-loop (async-ws-owns-loop-p conn))
    (ignore-errors
      (stop (async-ws-event-backend conn) (async-ws-event-loop conn)))))

(defun %async-ws-arm-io (conn direction on-io)
  (let ((eb (async-ws-event-backend conn))
        (el (async-ws-event-loop conn))
        (fd (async-ws-fd conn))
        (cur (async-ws-io-handle conn)))
    (unless fd
      (error 'ws-protocol:ws-connection-error :message "arm-io before connect"))
    (cond
      ((and cur (eq (async-ws-io-dir conn) direction)) nil)
      (cur
       (update-io eb cur direction)
       (setf (async-ws-io-dir conn) direction))
      (t
       (setf (async-ws-io-dir conn) direction
             (async-ws-io-handle conn)
             (register-io eb el fd direction on-io))))))

(defun %async-ws-arm-tls-want (conn want on-io)
  (%async-ws-arm-io conn
                    (ecase want (:want-read :read) (:want-write :write))
                    on-io))

(defun %async-ws-write-octets (conn octets from to)
  (multiple-value-bind (n want)
      (tls-write-octets (async-ws-tls conn) octets from to)
    (cond
      ((null n) (values from nil want))
      ((zerop n) (values from nil nil))
      (t
       (let ((pos (+ from n)))
         (values pos (>= pos to) nil))))))

(defun %async-ws-flush-out (conn)
  "Write CONN's pending output: what is left of OUT from OUT-POS, then
   whatever the HTTP/2 session queued since, in order. New frames stay in
   the pump until OUT is written, so nothing pending is replaced (#152).
   → :DRAINED, :BLOCKED (the socket took part of it), :WANT-READ or
   :WANT-WRITE (TLS: retry with the same octets)."
  (loop
    (when (or (null (async-ws-out conn))
              (>= (async-ws-out-pos conn) (length (async-ws-out conn))))
      (setf (async-ws-out conn) nil
            (async-ws-out-pos conn) 0)
      (when (h2-pump-pending-out-p (async-ws-h2-pump conn))
        (setf (async-ws-out conn) (h2-pump-take-out (async-ws-h2-pump conn))
              (async-ws-out-pos conn) 0))
      (unless (async-ws-out conn)
        (return :drained)))
    (multiple-value-bind (pos done want)
        (%async-ws-write-octets conn
                                (async-ws-out conn)
                                (async-ws-out-pos conn)
                                (length (async-ws-out conn)))
      (setf (async-ws-out-pos conn) pos)
      (cond
        (want (return want))
        ((not done) (return :blocked))
        (t (setf (async-ws-out conn) nil
                 (async-ws-out-pos conn) 0))))))

(defun %async-ws-service-out (conn &key read-want-write)
  "Write what CONN has pending, then arm its fd: :READ when all is written,
   :READ-WRITE while output waits (or TLS asked for a write during a read),
   so a partial write goes on as soon as the socket takes more (#152). After a
   finished closing handshake: tear down once the queued frames are out."
  (%async-ws-feed-pending conn)
  (let ((state (%async-ws-flush-out conn)))
    (cond
      ((and (eq state :drained)
            (null (async-ws-pending conn))
            (async-ws-close-after-flush-p conn))
       (%async-ws-teardown conn))
      (t
       (%async-ws-arm-io conn
                         (cond (read-want-write :read-write)
                               ((eq state :drained) :read)
                               (t :read-write))
                         (%async-ws-io-callback conn))))))

(defun %ws-frame-size (buf start end)
  "Octets of the RFC 6455 frame at START in BUF (header included), or NIL
   while its header is not all in BUF[START:END]. Second value: its payload
   length.

   The parser is fed whole frames only: fast-websocket 0.1 keeps only the
   last part of an unfragmented frame that reaches it in two calls, so a
   message split across TLS reads or HTTP/2 DATA frames lost its start (#152)."
  (when (>= (- end start) 2)
    (let* ((b1 (aref buf (1+ start)))
           (len7 (logand b1 #x7f))
           (ext (case len7 (126 2) (127 8) (t 0)))
           (head (+ 2 ext (if (logbitp 7 b1) 4 0))))
      (when (>= (- end start) (+ 2 ext))
        (let ((len (if (zerop ext)
                       len7
                       (loop with n = 0
                             for i from (+ start 2) below (+ start 2 ext)
                             do (setf n (+ (ash n 8) (aref buf i)))
                             finally (return n)))))
          (values (+ head len) len))))))

(defun %async-ws-drain-payload (conn)
  "Feed the whole frames the HTTP/2 stream holds to the parser; keep a
   partial one for the next DATA. T when the connection is gone (the peer
   ended its stream)."
  (let ((chunk (%take-ws-payload (async-ws-h2-stream conn)))
        (in (async-ws-in-buf conn))
        (max (async-ws-max-message-octets conn)))
    (when (and chunk (async-ws-parser conn))
      (loop for b across chunk do (vector-push-extend b in))
      (let ((end (fill-pointer in))
            (pos 0)
            (too-big nil))
        (loop
          (multiple-value-bind (size payload) (%ws-frame-size in pos end)
            (cond
              ((and payload max (> payload max)) (setf too-big t) (return))
              ((or (null size) (> (+ pos size) end)) (return))
              (t (incf pos size)))))
        ;; the fragments of one message count together (reset by the
        ;; message callback)
        (incf (async-ws-message-octets conn) pos)
        (if (or too-big (and max (> (async-ws-message-octets conn) max)))
            (progn
              (setf (fill-pointer in) 0)
              (%async-ws-fail-protocol conn 1009 "message over the size limit"))
            (when (plusp pos)
              (let ((frames (coerce (subseq in 0 pos) '(simple-array (unsigned-byte 8) (*)))))
                (replace in in :start2 pos :end2 end)
                (setf (fill-pointer in) (- end pos))
                (funcall (async-ws-parser conn) frames)))))))
  (when (h2-ws-peer-ended-p (async-ws-h2-stream conn))
    (%async-ws-teardown conn :reason "peer end")
    t))

(defun %async-ws-schedule (conn thunk)
  "Run THUNK on the connection's event loop thread. WAKE-CALL is the
   thread-safe hop (a DEFER from another thread races the loop); a backend
   without it gets DEFER + WAKE."
  (let ((eb (async-ws-event-backend conn))
        (el (async-ws-event-loop conn)))
    (handler-case (event-protocol:wake-call eb el thunk)
      (event-protocol:unsupported-operation ()
        (defer eb el thunk)
        (ignore-errors (wake eb el))))))

;;; ---------------------------------------------------------------------------
;;; connect-async — primary path
;;; ---------------------------------------------------------------------------

(defmethod connect-async ((backend async-backend) client url
                          &key transport callback error-callback)
  (let ((resolved (resolve-ws-transport backend client :transport transport)))
    (unless (eq resolved :http/2)
      (let ((e (make-condition 'ws-transport-not-available
                               :requested (or transport (ws-client-transport client))
                               :negotiated resolved
                               :message "async-backend only speaks RFC 8441 Extended CONNECT (:http/2)")))
        (if error-callback (funcall error-callback e) (error e))
        (return-from connect-async nil)))
    (unless (and (ensure-http2) (ensure-fast-websocket))
      (let ((e (make-condition 'ws-transport-not-available
                               :requested :http/2
                               :message "http2/client or fast-websocket not loadable")))
        (if error-callback (funcall error-callback e) (error e))
        (return-from connect-async nil)))
    (when (ws-client-proxy client)
      (let ((e (make-condition 'http-protocol:unsupported-operation
                               :operation :proxy
                               :message "async Extended CONNECT proxy is P2")))
        (if error-callback (funcall error-callback e) (error e))
        (return-from connect-async nil)))
    (%ensure-h2-ws-stream-class)
    (multiple-value-bind (host port uri) (%ws-url-parts url)
      (multiple-value-bind (event-backend event-loop) (%ensure-event-context)
        (let* ((cb (or callback (lambda (c) (declare (ignore c)))))
               (eb-cb (or error-callback
                          (lambda (c) (warn "ws connect-async error: ~A" c))))
               (verify (ws-client-verify client))
               (tls-context (%carried-tls-context)) ; the caller's, from a blocking CONNECT (#123)
               (conn nil)
               (sock nil)
               (fd nil)
               (tls nil)
               (h2-pump nil)
               (h2-session nil)
               (h2-stream nil)
               (phase :connecting)
               (io-handle nil)
               (io-dir nil)
               (out nil)
               (out-pos 0)
               (recv-buf (make-array 65536 :element-type '(unsigned-byte 8)))
               (timer nil)
               (finished-p nil)
               (client-headers
                (inject-auth-headers
                 (loop for pair in (ws-client-headers client)
                       for name = (string-downcase
                                   (string (if (consp pair) (car pair) pair)))
                       for value = (if (consp pair) (cdr pair) nil)
                       when value
                         collect (cons name (if (stringp value)
                                                value
                                                (princ-to-string value))))
                 :auth (ws-client-auth client)))
               (protocols (ws-client-protocols client))
               ;; NIL in the client: the backend default, read here on the caller's thread (#157)
               (close-timeout (or (ws-protocol:ws-client-close-timeout client)
                                  *ws-close-timeout*))
               (max-message-octets (or (ws-protocol:ws-client-max-message-octets client)
                                       *ws-max-message-octets*)))
          ;; CR/LF in a handshake header or subprotocol (#151): refused before dialling.
          (handler-case
              (%check-request-head :connect (%request-target uri)
                                   (append client-headers
                                           (mapcar (lambda (p) (cons "sec-websocket-protocol" p))
                                                   protocols))
                                   :pseudo-headers-p t)
            (http-protocol-error (e)
              (if error-callback (funcall error-callback e) (error e))
              (return-from connect-async nil)))
          (labels
              ((next-tick (fn)
                 (sleep* event-backend event-loop 0 :callback fn))
               (arm-io (direction)
                 (unless fd
                   (error 'ws-protocol:ws-connection-error
                          :message "arm-io before connect"))
                 (when finished-p (return-from arm-io nil))
                 (cond
                   ((and io-handle (eq io-dir direction)) nil)
                   (io-handle
                    (update-io event-backend io-handle direction)
                    (setf io-dir direction))
                   (t
                    (setf io-dir direction
                          io-handle (register-io event-backend event-loop fd
                                                 direction #'on-io)))))
               (arm-tls-want (want)
                 (arm-io (ecase want
                           (:want-read :read)
                           (:want-write :write))))
               (stop-io-and-timer ()
                 (when io-handle
                   (ignore-errors (cancel event-backend io-handle))
                   (setf io-handle nil io-dir nil))
                 (when timer
                   (ignore-errors (cancel event-backend timer))
                   (setf timer nil)))
               (fail (condition)
                 (unless finished-p
                   (setf finished-p t)
                   (stop-io-and-timer)
                   (ignore-errors (tls-close tls))
                   (ignore-errors (close-socket sock))
                   (handler-case (funcall eb-cb condition)
                     (error (e) (warn "ws error-callback failed: ~A" e)))))
               (write-octets (octets from to)
                 (multiple-value-bind (n want)
                     (tls-write-octets tls octets from to)
                   (cond
                     ((null n) (values from nil want))
                     ((zerop n) (values from nil nil))
                     (t
                      (let ((pos (+ from n)))
                        (values pos (>= pos to) nil))))))
               (flush-out ()
                 (loop
                   (when (or (null out) (>= out-pos (length out)))
                     (setf out nil out-pos 0)
                     (when (h2-pump-pending-out-p h2-pump)
                       (setf out (h2-pump-take-out h2-pump) out-pos 0))
                     (unless out (return t)))
                   (multiple-value-bind (pos done want)
                       (write-octets out out-pos (length out))
                     (setf out-pos pos)
                     (cond
                       (want (arm-tls-want want) (return nil))
                       ((not done) (return nil))
                       (t (setf out nil out-pos 0))))))
               (deliver-open ()
                 (unless finished-p
                   (setf finished-p t)
                   (when timer
                     (ignore-errors (cancel event-backend timer))
                     (setf timer nil))
                   (setf conn
                         (make-instance 'async-ws-connection
                                        :url url
                                        :ready-state :open
                                        :event-backend event-backend
                                        :event-loop event-loop
                                        :socket sock
                                        :tls tls
                                        :fd fd
                                        :h2-pump h2-pump
                                        :h2-session h2-session
                                        :h2-stream h2-stream
                                        :max-message-octets max-message-octets
                                        :close-timeout close-timeout))
                   (setf (async-ws-io-handle conn) io-handle
                         (async-ws-io-dir conn) io-dir
                         (async-ws-phase conn) :ws-open
                         (async-ws-out conn) out
                         (async-ws-out-pos conn) out-pos)
                   (%async-ws-install-parser conn)
                   ;; Re-arm with connection steady-state callback.
                   (when io-handle
                     (ignore-errors (cancel event-backend io-handle))
                     (setf (async-ws-io-handle conn) nil
                           (async-ws-io-dir conn) nil
                           io-handle nil
                           io-dir nil))
                   (%async-ws-arm-io conn :read
                                     (%async-ws-io-callback conn))
                   (%async-ws-fire conn :open)
                   ;; DATA that came with the 200, and frames queued since: read and
                   ;; write them now, not on the next socket event.
                   (let ((c conn))
                     (next-tick (lambda () (%async-ws-on-io c :ok))))
                   (handler-case (funcall cb conn)
                     (error (e) (warn "ws callback failed: ~A" e)))))
               (begin-h2 ()
                 (setf h2-pump (make-instance 'async-h2-pump-stream)
                       h2-session (make-async-h2-session
                                   h2-pump :stream-class 'async-h2-ws-stream)
                       out (h2-pump-take-out h2-pump)
                       out-pos 0
                       phase :h2-settings)
                 (arm-io :write)
                 (next-tick (lambda () (on-io :ok))))
               (open-connect ()
                 (setf h2-stream
                       (let* ((connection (async-h2-session-connection h2-session))
                              (open (%h2-sym "OPEN-HTTP2-STREAM" :http2/core))
                              (fields (%http2-headers-for-lib
                                       (make-extended-connect-ws-headers
                                        uri
                                        :headers client-headers
                                        :protocols protocols))))
                         (funcall open connection fields
                                  :end-stream nil :end-headers t))
                       out (or (and (h2-pump-pending-out-p h2-pump)
                                    (h2-pump-take-out h2-pump))
                               out)
                       out-pos 0
                       phase :h2-connect-write)
                 (arm-io :write)
                 (next-tick (lambda () (on-io :ok))))
               (do-tls-hs ()
                 (loop
                   (ecase (tls-handshake-step tls)
                     (:done
                      (let ((alpn (tls-selected-alpn tls)))
                        (unless (equal alpn "h2")
                          (return
                           (fail (make-condition
                                  'ws-transport-not-available
                                  :requested :http/2
                                  :message
                                  (format nil "ALPN ~S (want h2)" alpn)))))
                        (return (begin-h2))))
                     (:want-read (arm-io :read) (return))
                     (:want-write (arm-io :write) (return)))))
               (do-h2-settings ()
                 "Flush preface/SETTINGS; wait for ENABLE_CONNECT_PROTOCOL=1."
                 (unless (flush-out)
                   (return-from do-h2-settings))
                 (loop
                   (when (h2-session-enable-connect-protocol-p h2-session)
                     (return (open-connect)))
                   (multiple-value-bind (n want)
                       (tls-read-octets tls recv-buf)
                     (cond
                       (want (arm-tls-want want) (return))
                       ((null n) (arm-io :read) (return))
                       ((zerop n)
                        (return (fail (make-condition
                                       'ws-protocol:ws-connection-error
                                       :message "EOF waiting for ENABLE_CONNECT"))))
                       (t
                        (h2-pump-feed-in h2-pump recv-buf n)
                        (handler-case (h2-process-pending h2-session)
                          (error (e)
                            (return (fail (make-condition
                                           'ws-protocol:ws-connection-error
                                           :message (princ-to-string e))))))
                        (when (h2-pump-pending-out-p h2-pump)
                          (setf out (h2-pump-take-out h2-pump)
                                out-pos 0
                                phase :h2-settings)
                          (arm-io :write)
                          (return (do-h2-settings)))
                        (when (h2-session-enable-connect-protocol-p h2-session)
                          (return (open-connect)))
                        (arm-io :read)
                        (return))))))
               (do-h2-connect-write ()
                 (unless (flush-out)
                   (return-from do-h2-connect-write))
                 (setf phase :h2-connect-read)
                 (arm-io :read)
                 (do-h2-connect-read))
               (do-h2-connect-read ()
                 (loop
                   (when (and h2-stream (h2-ws-got-headers-p h2-stream))
                     (let* ((get-status (%h2-sym "GET-STATUS" :http2/client :http2/core))
                            (status-s (funcall get-status h2-stream))
                            (status (ignore-errors
                                      (parse-integer (princ-to-string status-s)))))
                       (unless (and status (<= 200 status 299))
                         (return
                          (fail (make-condition
                                 'ws-protocol:ws-handshake-error
                                 :message
                                 (format nil "Extended CONNECT status ~A (want 2xx)"
                                         status-s)))))
                       (return (deliver-open))))
                   (multiple-value-bind (n want)
                       (tls-read-octets tls recv-buf)
                     (cond
                       (want (arm-tls-want want) (return))
                       ((null n) (arm-io :read) (return))
                       ((zerop n)
                        (return (fail (make-condition
                                       'ws-protocol:ws-handshake-error
                                       :message "EOF during Extended CONNECT"))))
                       (t
                        (h2-pump-feed-in h2-pump recv-buf n)
                        (handler-case (h2-process-pending h2-session)
                          (error (e)
                            (return (fail (make-condition
                                           'ws-protocol:ws-handshake-error
                                           :message (princ-to-string e))))))
                        (when (h2-pump-pending-out-p h2-pump)
                          (setf out (h2-pump-take-out h2-pump)
                                out-pos 0
                                phase :h2-connect-write)
                          (arm-io :write)
                          (return (do-h2-connect-write)))
                        (when (and h2-stream (h2-ws-got-headers-p h2-stream))
                          (return (do-h2-connect-read)))
                        (arm-io :read)
                        (return))))))
               (on-connected ()
                 (set-socket-nonblocking sock t)
                 (setf tls (make-tls-session fd host
                                             :verify verify
                                             :alpn-protocols '("h2")
                                             :context tls-context)
                       phase :tls-hs)
                 (arm-io :write)
                 (next-tick (lambda () (on-io :ok))))
               (do-connect ()
                 (handler-case
                     (multiple-value-bind (usock status)
                         (tcp-connect-nb host port
                                         :timeout 30.0
                                         :on-async
                                         (lambda (usock condition)
                                           ;; Worker thread (no nonblocking connect
                                           ;; on this Lisp, #139): hop onto the loop.
                                           (let ((thunk
                                                   (lambda ()
                                                     (cond
                                                       (finished-p (close-socket usock))
                                                       (condition
                                                        (fail (make-condition
                                                               'ws-protocol:ws-connection-error
                                                               :message (princ-to-string condition))))
                                                       (t (adopt-socket usock :connected))))))
                                             (handler-case
                                                 (event-protocol:wake-call event-backend event-loop thunk)
                                               (event-protocol:unsupported-operation ()
                                                 (defer event-backend event-loop thunk)
                                                 (ignore-errors (wake event-backend event-loop)))))))
                       (setf phase :connecting)
                       (unless (eq status :async)
                         (adopt-socket usock status)))
                   (error (e)
                     (fail (make-condition 'ws-protocol:ws-connection-error
                                           :message (princ-to-string e))))))
               (adopt-socket (usock status)
                 (handler-case
                     (progn
                       (setf sock usock
                             fd (socket-fd sock)
                             phase :connecting)
                       (ecase status
                         (:connected (on-connected))
                         (:pending (arm-io :write))))
                   (error (e)
                     (fail (make-condition 'ws-protocol:ws-connection-error
                                           :message (princ-to-string e))))))
               (on-io (status &optional code)
                 (when finished-p (return-from on-io nil))
                 (when (eq status :error)
                   (return-from on-io
                     (fail (make-condition 'ws-protocol:ws-connection-error
                                           :message (poll-error-message code)))))
                 (handler-case
                     (ecase phase
                       (:connecting
                        (when (tcp-connect-finish sock)
                          (on-connected)))
                       (:tls-hs (do-tls-hs))
                       (:h2-settings (do-h2-settings))
                       (:h2-connect-write (do-h2-connect-write))
                       (:h2-connect-read (do-h2-connect-read)))
                   (ws-protocol:ws-error (e) (fail e))
                   (http-error (e) (fail e))
                   (error (e)
                     (fail (make-condition 'ws-protocol:ws-connection-error
                                           :message (princ-to-string e)))))))
            (with-event-backend (event-backend)
              (with-event-loop-var (event-loop)
                (setf timer
                      (sleep* event-backend event-loop 30.0
                              :callback
                              (lambda ()
                                (fail (make-condition
                                       'ws-protocol:ws-handshake-error
                                       :message "Extended CONNECT timed out")))))
                (defer event-backend event-loop #'do-connect)))
            t))))))

;;; Steady-state I/O after open (loop thread).

(defun %async-ws-io-callback (conn)
  "REGISTER-IO callback for CONN: (STATUS &optional CODE), as libuv calls it."
  (lambda (status &optional code)
    (%async-ws-on-io conn status code)))

(defun %async-ws-on-io (conn status &optional code)
  "Steady-state I/O: read and parse what arrived (frames it answers are
   queued), then write what is pending and re-arm."
  (when (async-ws-closed-p conn)
    (return-from %async-ws-on-io nil))
  (when (eq status :error)
    (%async-ws-fire conn :error
                    (make-condition 'ws-protocol:ws-connection-error
                                    :message (poll-error-message code)))
    (%async-ws-teardown conn :reason "poll error")
    (return-from %async-ws-on-io nil))
  (handler-case
      (let ((read-want-write nil))
        (loop
          (multiple-value-bind (n want)
              (tls-read-octets (async-ws-tls conn) (async-ws-recv-buf conn))
            (cond
              ((eq want :want-write)
               (setf read-want-write t)
               (return))
              ((or want (null n)) (return))
              ((zerop n)
               (%async-ws-teardown conn :reason "eof")
               (return-from %async-ws-on-io nil))
              (t
               (h2-pump-feed-in (async-ws-h2-pump conn)
                                (async-ws-recv-buf conn) n)
               (h2-process-pending (async-ws-h2-session conn))
               (when (or (%async-ws-drain-payload conn)
                         (async-ws-closed-p conn))
                 (return-from %async-ws-on-io nil))))))
        (%async-ws-service-out conn :read-want-write read-want-write))
    (error (e)
      (%async-ws-fire conn :error e)
      (%async-ws-teardown conn :reason (princ-to-string e)))))

(defun %async-ws-send-frame (connection octets operation &key (type :text))
  "Queue one data or ping frame. A closing or closed CONNECTION signals
   WS-CONNECTION-CLOSED for OPERATION; its CONTINUE restart drops the frame
   and returns NIL (#121)."
  (when (ws-protocol:ensure-connection-open connection operation)
    (ensure-fast-websocket)
    ;; On the loop thread: the frame is queued behind what is pending, never
    ;; over it (#152).
    (%async-ws-schedule
     connection
     (lambda ()
       (unless (or (async-ws-closed-p connection)
                   (async-ws-close-sent-p connection))
         (handler-case
             (progn
               (%async-ws-queue-frame connection octets type)
               (%async-ws-service-out connection))
           (error (e)
             (%async-ws-fire connection :error e)
             (%async-ws-teardown connection :reason (princ-to-string e)))))))))

(defmethod send-text ((connection async-ws-connection) text &key)
  (%async-ws-send-frame connection text 'send-text :type :text))

(defmethod send-binary ((connection async-ws-connection) octets &key)
  (%async-ws-send-frame connection octets 'send-binary :type :binary))

(defmethod ping ((connection async-ws-connection) &optional payload &key)
  (%async-ws-send-frame connection (or payload #()) 'ping :type :ping))

(defmethod close-connection ((connection async-ws-connection) &key code reason)
  "Start the closing handshake: send Close CODE (default 1000) and REASON;
   the socket closes when the peer's Close arrives, or after
   *WS-CLOSE-TIMEOUT* s (#153)."
  (unless (or (async-ws-closed-p connection)
              (async-ws-close-sent-p connection))
    (setf (ws-protocol:ready-state connection) :closing)
    (let ((timeout (async-ws-close-timeout connection)))
      (%async-ws-schedule
       connection
       (lambda ()
         (unless (or (async-ws-closed-p connection)
                     (async-ws-close-sent-p connection))
           (handler-case
               (progn
                 (%async-ws-send-close connection code reason timeout)
                 (when (async-ws-close-received-p connection)
                   (setf (async-ws-close-after-flush-p connection) t))
                 (%async-ws-service-out connection))
             (error (e)
               (%async-ws-fire connection :error e)
               (%async-ws-teardown connection :reason (princ-to-string e)))))))))
  t)

(defmethod on-event ((connection async-ws-connection) event handler)
  (setf (gethash event (async-ws-handlers connection)) handler))

;;; ---------------------------------------------------------------------------
;;; Blocking CONNECT — await open; loop-pump thread keeps I/O alive
;;; ---------------------------------------------------------------------------

(defun %connect-on-group (group backend client url transport)
  "Blocking CONNECT on GROUP's I/O loop (#105): the connection lives on it,
   no thread of its own."
  ;; load on this thread, not on the I/O thread (#107)
  (ensure-http2)
  (ensure-fast-websocket)
  (ignore-errors (%ensure-h2-ws-stream-class)) ; connect-async reports a missing one
  (let* ((worker (%group-take-worker group))
         (lock (stack-concurrency:make-lock :name "async-ws-connect"))
         (cv (stack-concurrency:make-condition-variable :name "async-ws-connect"))
         (result nil) (err nil) (done nil))
    (multiple-value-bind (syms vals) (%capture-specials)
      (flet ((deliver (c e)
               (stack-concurrency:with-lock (lock)
                 (unless done
                   (setf result c err e done t)
                   (stack-concurrency:condition-notify cv)))))
        (%worker-submit
         worker
         (lambda ()
           (progv syms vals
             (handler-case
                 (connect-async backend client url
                                :transport transport
                                :callback (lambda (c) (deliver c nil))
                                :error-callback (lambda (e) (deliver nil e)))
               (error (e) (deliver nil e))))))
        (stack-concurrency:with-lock (lock)
          (loop until done
                do (stack-concurrency:condition-wait cv lock :timeout 1)
                   (unless (or done (%worker-alive-p worker))
                     (setf err (make-condition 'io-loop-error) done t))))
        (when err (error err))
        result))))

(defvar *pump-stop-timeout* 5
  "Seconds %STOP-PUMP waits for a loop pump thread to end.")

(defun %stop-pump (event-backend event-loop thread)
  "Stop EVENT-LOOP from its own THREAD and wait for THREAD to end, at most
   *PUMP-STOP-TIMEOUT* s; warn when it does not. Never DESTROY-THREAD: an
   async kill inside libuv or malloc leaves their locks held, and macOS 26
   then aborts the process (#92, cl-stack#464)."
  (handler-case (event-protocol:wake-call event-backend event-loop
                                          (lambda () (stop event-backend event-loop)))
    (error ()
      (ignore-errors (defer event-backend event-loop
                       (lambda () (stop event-backend event-loop))))
      (ignore-errors (wake event-backend event-loop))))
  (when thread
    (let ((end (+ (get-internal-real-time)
                  (* *pump-stop-timeout* internal-time-units-per-second))))
      (loop while (and (stack-concurrency:thread-alive-p thread)
                       (< (get-internal-real-time) end))
            do (sleep 0.01))
      (when (stack-concurrency:thread-alive-p thread)
        (warn "http-backend-async: loop pump ~A did not stop within ~D s"
              (stack-concurrency:thread-name thread) *pump-stop-timeout*)))))

(defmethod connect ((backend async-backend) client url &key transport)
  "Await CONNECT-ASYNC. Without a loop bound by the caller the connection
   runs on CLIENT-IO-GROUP's I/O loop. With an event backend that has no
   WAKE-CALL, a loop of its own is run by a BT thread (loop pump, not a WS
   reader) so the connection stays live after return."
  (let ((group (and (not (and event-protocol:*event-backend*
                              event-protocol:*event-loop*))
                    (%usable-io-group client nil))))
    (when group
      (return-from connect
        (%connect-on-group group backend client url transport))))
  (let ((had-context (and event-protocol:*event-backend*
                          event-protocol:*event-loop*)))
    (multiple-value-bind (event-backend event-loop) (%ensure-event-context)
      (let ((result nil)
            (err nil)
            (done nil)
            (lock (stack-concurrency:make-lock :name "async-ws-connect"))
            (cv (stack-concurrency:make-condition-variable :name "async-ws-connect"))
            (owns-loop (not had-context)))
        (with-event-backend (event-backend)
          (with-event-loop-var (event-loop)
            (connect-async
             backend client url
             :transport transport
             :callback
             (lambda (c)
               (stack-concurrency:with-lock (lock)
                 (setf result c
                       (async-ws-owns-loop-p c) owns-loop
                       done t)
                 (stack-concurrency:condition-notify cv)))
             :error-callback
             (lambda (e)
               (stack-concurrency:with-lock (lock)
                 (setf err e done t)
                 (stack-concurrency:condition-notify cv))))
            (let ((pump
                    (when owns-loop
                      (stack-concurrency:make-thread
                       (lambda ()
                         (with-event-backend (event-backend)
                           (with-event-loop-var (event-loop)
                             (run event-backend event-loop
                                  :stop-when-idle nil)
                             ;; RUN returned (the connection stopped it): the
                             ;; loop is this pump's to release.
                             (close-event-loop event-backend event-loop))))
                       :name "async-ws-event-loop"))))
              ;; If OWNS-LOOP is NIL, caller must already be pumping the loop
              ;; (do not call blocking CONNECT on the loop thread — deadlock).
              (loop until done do (sleep 0.01))
              (when err
                (when owns-loop
                  (%stop-pump event-backend event-loop pump))
                (error err))
              (when pump
                (setf (async-ws-loop-thread result) pump))
              result)))))))
