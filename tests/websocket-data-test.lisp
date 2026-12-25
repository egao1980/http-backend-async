(in-package #:http-backend-async/tests)

;;;; The RFC 8441 WebSocket data path against a local origin (#152, #153):
;;;; http2's threaded TLS server (tests/certs/origin.crt) with
;;;; SETTINGS_ENABLE_CONNECT_PROTOCOL, a stream class that answers the
;;;; Extended CONNECT with 200 and parses the client's frames with
;;;; fast-websocket. The fixture reaches into the http2 server library (a
;;;; third-party test dependency) for its connection and stream classes.

(defstruct ws-fix
  (lock (stack-concurrency:make-lock :name "ws-fix"))
  (mode :echo)                          ; :echo or :record
  (auto-credit t)                       ; hand DATA credit back immediately
  (data-octets 0)                       ; raw DATA payload received
  (messages '())                        ; received, newest first
  (pongs '())
  (close nil)                           ; (code reason) of the client's Close
  (ended nil)                           ; the client ended its stream
  (stream nil)
  (connection nil))

(defvar *ws-fix* nil
  "The running fixture's record (global: the server threads read it).")

(defun %fixture-frame-size (buf end)
  "Octets of the whole frame at the start of BUF[0:END], or NIL. The parser
   gets whole frames: fast-websocket 0.1 drops the start of a frame split
   across calls."
  (when (>= end 2)
    (let* ((b1 (aref buf 1))
           (len7 (logand b1 #x7f))
           (ext (case len7 (126 2) (127 8) (t 0))))
      (when (>= end (+ 2 ext))
        (let ((len (if (zerop ext)
                       len7
                       (loop with n = 0 for i from 2 below (+ 2 ext)
                             do (setf n (+ (ash n 8) (aref buf i)))
                             finally (return n)))))
          (let ((size (+ 2 ext (if (logbitp 7 b1) 4 0) len)))
            (and (<= size end) size)))))))

(defclass ws-fixture-stream (http2/server::vanilla-server-stream)
  ((parser :initform nil :accessor ws-fixture-parser)
   (in :initform (make-array 0 :element-type '(unsigned-byte 8) :adjustable t :fill-pointer 0)
       :reader ws-fixture-in)))

(defclass ws-fixture-connection (http2/server::vanilla-server-connection)
  ()
  (:default-initargs :stream-class 'ws-fixture-stream))

(defmethod http2/core::get-settings append ((connection ws-fixture-connection))
  '((:enable-connect-protocol . 1)))

(defmethod http2/core::add-header ((connection ws-fixture-connection) (stream ws-fixture-stream)
                                   (name (eql :protocol)) value)
  "RFC 8441 :protocol: the stock server stream refuses pseudo-headers it
   does not know."
  (declare (ignore value))
  nil)

(defun %ws-fix-write (frame)
  "Send the WebSocket FRAME (octets) to the client on the fixture's stream,
   in DATA frames of 16 KiB at most (the client's SETTINGS_MAX_FRAME_SIZE)."
  (let ((fix *ws-fix*))
    (loop for i from 0 below (length frame) by 16384
          do (http2/core:write-data-frame (ws-fix-stream fix)
                                          (subseq frame i (min (length frame) (+ i 16384)))
                                          :end-stream nil))
    (http2/core:flush-http2-data (ws-fix-connection fix))))

(defun %ws-fix-frame (data type &key code)
  "A server frame (not masked)."
  (fast-websocket:compose-frame data :type type :code code :masking nil))

(defun %ws-fix-parser (fix)
  (fast-websocket:make-parser
   (fast-websocket:make-ws)
   :require-masking t
   :max-length (* 64 1024 1024)
   :message-callback
   (lambda (msg)
     (stack-concurrency:with-lock ((ws-fix-lock fix))
       (push msg (ws-fix-messages fix)))
     (when (eq (ws-fix-mode fix) :echo)
       (%ws-fix-write (%ws-fix-frame msg (if (stringp msg) :text :binary)))))
   :ping-callback
   (lambda (payload)
     (%ws-fix-write (%ws-fix-frame payload :pong)))
   :pong-callback
   (lambda (payload)
     (stack-concurrency:with-lock ((ws-fix-lock fix))
       (push payload (ws-fix-pongs fix))))
   :close-callback
   (lambda (reason &key code)
     (stack-concurrency:with-lock ((ws-fix-lock fix))
       (setf (ws-fix-close fix) (list code reason))))))

(defmethod http2/core:process-end-headers :after ((connection ws-fixture-connection)
                                                  (stream ws-fixture-stream))
  (let ((fix *ws-fix*))
    (setf (ws-fix-stream fix) stream
          (ws-fix-connection fix) connection
          (ws-fixture-parser stream) (%ws-fix-parser fix))
    (http2/core:send-headers stream '((:status "200")) :end-stream nil)
    (http2/core:flush-http2-data connection)))

(defun %ws-fix-credit (n)
  "Send N octets of flow-control credit on the fixture's stream and connection."
  (let ((fix *ws-fix*))
    (http2/core:write-window-update-frame (ws-fix-connection fix) n)
    (http2/core:write-window-update-frame (ws-fix-stream fix) n)
    (http2/core:flush-http2-data (ws-fix-connection fix))))

(defmethod http2/core:apply-data-frame :around ((stream ws-fixture-stream) data start end)
  (let ((connection (http2/core:get-connection stream))
        (in (ws-fixture-in stream))
        (n (- end start)))
    (loop for i from start below end do (vector-push-extend (aref data i) in))
    (loop for size = (%fixture-frame-size in (fill-pointer in))
          while (and size (ws-fixture-parser stream))
          do (let ((frame (coerce (subseq in 0 size) '(simple-array (unsigned-byte 8) (*)))))
               (replace in in :start2 size)
               (decf (fill-pointer in) size)
               (funcall (ws-fixture-parser stream) frame)))
    (when (plusp n)
      (stack-concurrency:with-lock ((ws-fix-lock *ws-fix*))
        (incf (ws-fix-data-octets *ws-fix*) n))
      ;; by default hand the credit back at once: the client may send far past 64 KiB
      (when (ws-fix-auto-credit *ws-fix*)
        (http2/core:write-window-update-frame connection n)
        (http2/core:write-window-update-frame stream n)
        (http2/core:flush-http2-data connection)))))

(defmethod http2/core:peer-ends-http-stream ((stream ws-fixture-stream))
  (setf (ws-fix-ended *ws-fix*) t))

(defun call-with-ws-origin (fn &key (mode :echo) (auto-credit t))
  "Run the WebSocket origin on a loopback port; call FN with its wss:// URL."
  (setf *ws-fix* (make-ws-fix :mode mode :auto-credit auto-credit))
  (multiple-value-bind (server url)
      (http2/server:start 0 :dispatcher 'http2/server:detached-tls-threaded-dispatcher
                            :host "127.0.0.1"
                            :connection-class 'ws-fixture-connection
                            :certificate-file (%test-cert "origin.crt")
                            :private-key-file (%test-cert "origin.key"))
    (unwind-protect
         (funcall fn (format nil "wss://127.0.0.1:~D/ws" (puri:uri-port url)))
      (ignore-errors (http2/server:stop server)))))

(defun %wait-for (predicate &optional (seconds 10))
  "Poll PREDICATE until true or SECONDS pass → its value."
  (loop with end = (+ (get-internal-real-time) (* seconds internal-time-units-per-second))
        for v = (funcall predicate)
        until (or v (> (get-internal-real-time) end))
        do (sleep 0.02)
        finally (return v)))

(defmacro with-ws-connection ((conn received &key (mode :echo) (auto-credit t) client-args)
                              &body body)
  "Connect to a fresh WebSocket origin; RECEIVED is a cons box holding the
   client's received messages (newest first). CLIENT-ARGS go to MAKE-WS-CLIENT."
  `(if (not (member :http/2 (backend-ws-transports (make-async-backend))))
       (skip "http2/fast-websocket unavailable")
       (call-with-ws-origin
        (lambda (url)
          (with-no-bound-loop (hb)
            (let* ((client (apply #'make-ws-client hb :transport :http/2 :verify nil
                                  (list ,@client-args)))
                   (,conn (ws-protocol:connect hb client url :transport :http/2))
                   (,received (list '())))
              (ws-protocol:on-event ,conn :message
                                    (lambda (m) (push m (car ,received))))
              (unwind-protect (progn ,@body)
                (ignore-errors (ws-protocol:close-connection ,conn))))))
        :mode ,mode :auto-credit ,auto-credit)))

(defun %octet-pattern (n seed)
  (let ((v (make-array n :element-type '(unsigned-byte 8))))
    (dotimes (i n v) (setf (aref v i) (mod (+ seed (* i 7)) 256)))))

(deftest ws-large-binary-message-echoes-whole
  "#152: a 200 KB message goes out whole, not only its first TLS record."
  (with-ws-connection (conn received)
    (let ((msg (%octet-pattern 200000 3)))
      (ws-protocol:send-binary conn msg)
      (ok (%wait-for (lambda () (car received)))
          "the echo came back")
      (ok (equalp msg (first (car received))) "octet for octet"))))

(deftest ws-send-respects-http2-window
  "#155: DATA frames wait for WINDOW_UPDATE once the peer's 65535-byte window closes."
  (with-ws-connection (conn received :mode :record :auto-credit nil)
    (let ((msg (%octet-pattern 200000 7))
          (frame-octets (+ 14 200000)) ; binary client frame: header + 8-byte length + mask
          (sent (lambda ()
                  (stack-concurrency:with-lock ((ws-fix-lock *ws-fix*))
                    (ws-fix-data-octets *ws-fix*)))))
      (ws-protocol:send-binary conn msg)
      (ok (%wait-for (lambda () (>= (funcall sent) 65535)) 10)
          (format nil "sent ~D before credit" (funcall sent)))
      (sleep 0.1)
      (ok (= 65535 (funcall sent))
          (format nil "held at ~D before credit" (funcall sent)))
      (%ws-fix-credit 200000)
      (ok (%wait-for (lambda () (find msg (ws-fix-messages *ws-fix*) :test #'equalp)) 10)
          "the whole message arrived after WINDOW_UPDATE")
      (ok (= frame-octets (funcall sent))
          (format nil "sent ~D of ~D frame octets" (funcall sent) frame-octets)))))

(deftest ws-back-to-back-messages-are-not-overwritten
  "#152: 50 messages of 20 KB sent at once all arrive, in order, whole."
  (with-ws-connection (conn received)
    (let ((msgs (loop for i below 50 collect (%octet-pattern 20000 i))))
      (dolist (m msgs) (ws-protocol:send-binary conn m))
      (ok (%wait-for (lambda () (= 50 (length (car received)))) 20)
          (format nil "~D of 50 echoed" (length (car received))))
      (ok (equalp msgs (reverse (car received))) "all whole, in order"))))

(deftest ws-answers-ping-with-pong
  "#153: a server Ping gets a Pong with the same payload."
  (with-ws-connection (conn received)
    (ok (eq :open (ws-protocol:ready-state conn)))
    (%ws-fix-write (%ws-fix-frame (babel:string-to-octets "are-you-there") :ping))
    (ok (%wait-for (lambda () (ws-fix-pongs *ws-fix*)))
        "a Pong arrived")
    (ok (equalp (babel:string-to-octets "are-you-there") (first (ws-fix-pongs *ws-fix*))))))

(deftest ws-peer-close-is-answered-and-torn-down
  "#153: after a server Close the client echoes it and closes its socket."
  (with-ws-connection (conn received)
    (let ((closed nil))
      (ws-protocol:on-event conn :close
                            (lambda (&key code reason)
                              (setf closed (list code reason))))
      (%ws-fix-write (%ws-fix-frame "going away" :close :code 1001))
      (ok (%wait-for (lambda () (eq :closed (ws-protocol:ready-state conn))))
          (format nil "ready-state ~S" (ws-protocol:ready-state conn)))
      (ok (equal '(1001 "going away") closed) (format nil ":close event ~S" closed))
      (ok (%wait-for (lambda () (ws-fix-close *ws-fix*)))
          "the client echoed the Close")
      (ok (eql 1001 (first (ws-fix-close *ws-fix*)))
          (format nil "echoed code ~S" (ws-fix-close *ws-fix*))))))

(deftest ws-send-after-close-signals-connection-closed
  "#121: SEND-TEXT, SEND-BINARY and PING on a closed connection signal
   WS-CONNECTION-CLOSED with its operation; CONTINUE drops the message."
  (with-ws-connection (conn received)
    (%ws-fix-write (%ws-fix-frame "bye" :close :code 1000))
    (ok (%wait-for (lambda () (eq :closed (ws-protocol:ready-state conn))))
        "a peer Close sets ready-state to :closed")
    (dolist (op '(ws-protocol:send-text ws-protocol:send-binary ws-protocol:ping))
      (let ((c (handler-case
                   (progn
                     (if (eq op 'ws-protocol:send-binary)
                         (ws-protocol:send-binary
                          conn (make-array 1 :element-type '(unsigned-byte 8)
                                             :initial-element 1))
                         (funcall op conn "x"))
                     nil)
                 (ws-protocol:ws-connection-closed (c) c))))
        (ok (typep c 'ws-protocol:ws-connection-closed)
            (format nil "~S signals ws-connection-closed" op))
        (ok (and c (eq conn (ws-protocol:ws-connection-closed-connection c)))
            (format nil "~S: the condition names the connection" op))
        (ok (and c (eq op (ws-protocol:ws-connection-closed-operation c)))
            (format nil "~S: the condition names the operation" op))))
    (ok (null (handler-bind ((ws-protocol:ws-connection-closed
                               (lambda (c) (declare (ignore c))
                                 (invoke-restart 'continue))))
                (ws-protocol:send-text conn "dropped")))
        "CONTINUE drops the message and SEND-TEXT returns NIL")))

(deftest ws-peer-close-at-zero-window
  "A blocked Close echo must either flush on credit or time out (#175)."
  (dolist (credit '(t nil))
    (with-ws-connection (conn received :mode :record :auto-credit nil)
      (let ((closes 0))
        (ws-protocol:on-event conn :close
                              (lambda (&key code reason)
                                (declare (ignore code reason))
                                (incf closes)))
        ;; The masked client header takes eight bytes at this payload length.
        (ws-protocol:send-binary conn (%octet-pattern (- 65535 8) 7))
        (ok (%wait-for (lambda ()
                         (stack-concurrency:with-lock ((ws-fix-lock *ws-fix*))
                           (= 65535 (ws-fix-data-octets *ws-fix*))))))
        (%ws-fix-write (%ws-fix-frame "bye" :close :code 1001))
        (ok (%wait-for (lambda () (plusp closes))))
        (ok (null (ws-fix-close *ws-fix*)))
        (when credit (%ws-fix-credit 128))
        (ok (%wait-for (lambda () (eq :closed (ws-protocol:ready-state conn))))
            "the connection closed even when no more credit arrived")
        (ok (= 1 closes))
        (if credit
            (ok (%wait-for (lambda () (eql 1001 (first (ws-fix-close *ws-fix*))))))
            (ok (null (ws-fix-close *ws-fix*))))))))

(deftest ws-close-sends-code-and-reason
  "#153: CLOSE-CONNECTION :CODE :REASON reaches the server."
  (with-ws-connection (conn received)
    (ws-protocol:close-connection conn :code 4000 :reason "bye")
    (ok (%wait-for (lambda () (ws-fix-close *ws-fix*)))
        "the server saw a Close")
    (ok (equal '(4000 "bye") (ws-fix-close *ws-fix*))
        (format nil "got ~S" (ws-fix-close *ws-fix*)))))

(deftest ws-message-over-the-limit-closes-with-1009
  "#153: a message over *WS-MAX-MESSAGE-OCTETS* fires :ERROR, sends Close
   1009 and closes the socket."
  (let ((old *ws-max-message-octets*))
    (setf *ws-max-message-octets* 1000)
    (unwind-protect
         (with-ws-connection (conn received)
           (let ((errors '()))
             (ws-protocol:on-event conn :error (lambda (e) (push e errors)))
             (%ws-fix-write (%ws-fix-frame (%octet-pattern 5000 1) :binary))
             (ok (%wait-for (lambda () (eq :closed (ws-protocol:ready-state conn))))
                 (format nil "ready-state ~S" (ws-protocol:ready-state conn)))
             (ok (null (car received)) "the message was not delivered")
             (ok errors ":error fired")
             (ok (%wait-for (lambda () (ws-fix-close *ws-fix*)))
                 "the server got a Close")
             (ok (eql 1009 (first (ws-fix-close *ws-fix*)))
                 (format nil "code ~S" (ws-fix-close *ws-fix*)))))
      (setf *ws-max-message-octets* old))))

(deftest ws-client-max-message-octets-closes-with-1009
  "#157: a client made with :MAX-MESSAGE-OCTETS 1024 answers a 2 KiB message
   with Close 1009; the backend default stays as it was."
  (let ((default *ws-max-message-octets*))
    (with-ws-connection (conn received :client-args (:max-message-octets 1024))
      (let ((errors '()))
        (ws-protocol:on-event conn :error (lambda (e) (push e errors)))
        (%ws-fix-write (%ws-fix-frame (%octet-pattern 2048 3) :binary))
        (ok (%wait-for (lambda () (eq :closed (ws-protocol:ready-state conn))))
            (format nil "ready-state ~S" (ws-protocol:ready-state conn)))
        (ok (null (car received)) "the message was not delivered")
        (ok errors ":error fired")
        (ok (%wait-for (lambda () (ws-fix-close *ws-fix*))) "the server got a Close")
        (ok (eql 1009 (first (ws-fix-close *ws-fix*)))
            (format nil "code ~S" (ws-fix-close *ws-fix*)))))
    (ok (eql default *ws-max-message-octets*) "the special is untouched")))

(deftest ws-client-close-timeout-drops-a-silent-peer
  "#157: with :CLOSE-TIMEOUT 0.2 a peer that never answers Close is dropped
   in well under the 5 s default."
  (with-ws-connection (conn received :client-args (:close-timeout 0.2))
    (let ((start (get-internal-real-time)))
      (ws-protocol:close-connection conn)
      (ok (%wait-for (lambda () (ws-fix-close *ws-fix*))) "the server got our Close")
      (ok (%wait-for (lambda () (eq :closed (ws-protocol:ready-state conn))) 3)
          (format nil "ready-state ~S" (ws-protocol:ready-state conn)))
      (let ((s (/ (- (get-internal-real-time) start) internal-time-units-per-second)))
        (ok (< s 2) (format nil "closed after ~,2F s" s))))))
