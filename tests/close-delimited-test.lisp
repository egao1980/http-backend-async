(in-package #:http-backend-async/tests)

;;; #89: a response with neither Content-Length nor chunked framing ends when
;;; the server closes the connection (RFC 9112 §6.3 rule 8). Its body was cut
;;; at the first pause between writes: fast-http calls the message complete
;;; at the end of every read of such a body. A lull is not the end; only the
;;; peer's FIN is (or a timeout, which must fail, never truncate).

(defparameter +close-delimited-events+
  '("data: w0" "data: w1" "data: w2" "data: w3" "data: w4" "data: [DONE]"))

(defun %close-delimited-text ()
  (format nil "~{~A~%~%~}" +close-delimited-events+))

(defun %close-delimited-serve (stream &key (version "1.0") (gap 0.2) (head-gap 0)
                                      (stall nil) (content-length nil))
  "Answer one request with a close-delimited text/event-stream body: VERSION's
   status line, no Content-Length, no chunking, no Connection header. HEAD-GAP
   seconds after the header block, then each event, GAP seconds apart. STALL:
   seconds of silence after the second event, then hang up. CONTENT-LENGTH:
   claim that many octets instead (more than are sent: a truncated body)."
  (when (%drip-read-request stream)
    (let ((crlf (format nil "~C~C" #\Return #\Newline)))
      (%gate-write stream
                   (concatenate 'string
                                (format nil "HTTP/~A 200 OK~A" version crlf)
                                (format nil "Content-Type: text/event-stream~A" crlf)
                                (if content-length
                                    (format nil "Content-Length: ~D~A" content-length crlf)
                                    "")
                                crlf)))
    (sleep head-gap)
    (loop for event in +close-delimited-events+
          for i from 0
          do (%gate-write stream (format nil "~A~%~%" event))
             (when (and stall (= i 1))
               (sleep stall)
               (return))
             (sleep gap))))

(defvar *close-delimited-accepts* 0)

(defun %join-or-destroy (thread &key (seconds 5))
  "Join THREAD within SECONDS; past that destroy it (a connection thread
   still waiting for a request the client never sends)."
  (loop repeat (* seconds 20)
        while (stack-concurrency:thread-alive-p thread)
        do (sleep 0.05))
  (if (stack-concurrency:thread-alive-p thread)
      (ignore-errors (stack-concurrency:destroy-thread thread))
      (ignore-errors (stack-concurrency:join-thread thread))))

(defvar *close-delimited-tls* nil
  "T: the next CLOSE-DELIMITED-ORIGIN serves https with the test certificate.")

(defvar *close-delimited-close-notify* t
  "NIL: the next CLOSE-DELIMITED-ORIGIN drops the TCP connection without a
   TLS close_notify alert.")

(defvar *close-delimited-serve-args* nil
  "Serve args the next CLOSE-DELIMITED-ORIGIN passes to %CLOSE-DELIMITED-SERVE.")

(deffixture close-delimited-origin ()
  "Serve close-delimited answers on a loopback listener following
   *CLOSE-DELIMITED-TLS*, *CLOSE-DELIMITED-CLOSE-NOTIFY* and
   *CLOSE-DELIMITED-SERVE-ARGS*. Yields the URL; the acceptor and every
   connection thread are joined on teardown (#91)."
  (let* ((tls *close-delimited-tls*)
         (close-notify *close-delimited-close-notify*)
         (serve-args *close-delimited-serve-args*)
         (server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t
                                                      :element-type '(unsigned-byte 8)))
         (port (usocket:get-local-port server))
         (lock (stack-concurrency:make-lock :name "close-delimited-origin"))
         (conns '())
         (thread
           (stack-concurrency:make-thread
            (lambda ()
              (loop
                (handler-case
                    (let ((c (usocket:socket-accept server
                                                    :element-type '(unsigned-byte 8))))
                      (incf *close-delimited-accepts*)
                      (stack-concurrency:with-lock (lock)
                        (push
                         (stack-concurrency:make-thread
                          (lambda ()
                            (unwind-protect
                                 (ignore-errors
                                   (if tls
                                       (let ((s (cl+ssl:make-ssl-server-stream
                                                 (usocket:socket-stream c)
                                                 :certificate (%test-cert "origin.crt")
                                                 :key (%test-cert "origin.key"))))
                                         (apply #'%close-delimited-serve s serve-args)
                                         (close s :abort (not close-notify)))
                                       (apply #'%close-delimited-serve
                                              (usocket:socket-stream c) serve-args)))
                              (ignore-errors (usocket:socket-close c))))
                          :name "close-delimited-conn")
                         conns)))
                  (error () (return)))))
            :name "close-delimited-origin")))
    (setf *close-delimited-accepts* 0)
    (yield (format nil "~A://127.0.0.1:~D/sse" (if tls "https" "http") port))
    (ignore-errors (usocket:socket-close server))
    (when (stack-concurrency:thread-alive-p thread)
      ;; Closing the listener does not wake a blocked accept() on Linux.
      (ignore-errors (stack-concurrency:destroy-thread thread)))
    (dolist (c (stack-concurrency:with-lock (lock) conns))
      (%join-or-destroy c))))

(defun %close-delimited-get (url &key want-stream (timeout '(:connect 5 :read 5))
                                   client-args)
  "Blocking GET with no event loop bound, TLS unverified (a loopback test
   certificate). CLIENT-ARGS: more MAKE-HTTP-CLIENT arguments. → the
   response; a live body is read to EOF into it."
  (let* ((client (apply #'make-http-client *http-backend* :verify nil client-args))
         (res (let ((event-protocol:*event-backend* nil)
                    (event-protocol:*event-loop* nil))
                (http:request :get url :timeout timeout :want-stream want-stream
                                       :client client)))
         (body (response-body res)))
    (if (streamp body)
        (make-instance 'http-response
                       :status (response-status res)
                       :headers (response-headers res)
                       :body (unwind-protect (http-backend-async::slurp-octets
                                              (body-stream res))
                               (close body))
                       :url (response-url res)
                       :request (response-request res))
        res)))

(deftest-parametrize close-delimited-body-survives-pauses
    ((version want-stream head-gap)
     ("1.0" nil 0)
     ("1.0" t 0)
     ("1.1" nil 0)
     ("1.1" t 0)
     ;; the header block arrives alone, the body in a later read
     ("1.0" nil 0.2)
     ("1.0" t 0.2))
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* nil)
            (*close-delimited-close-notify* t)
            (*close-delimited-serve-args* (list :version version :gap 0.2 :head-gap head-gap)))
        (with-fixture (url close-delimited-origin)
          (let ((res (%close-delimited-get url :want-stream want-stream)))
            (ok (= 200 (response-status res)))
            (ok (equal (%close-delimited-text)
                       (babel:octets-to-string (response-body res) :encoding :utf-8))
                (format nil "HTTP/~A want-stream=~A: ~S" version want-stream
                        (babel:octets-to-string (response-body res)
                                                :encoding :utf-8 :errorp nil)))))))))

(deftest close-delimited-events-arrive-live
  ;; Read as a streaming SSE consumer does: every event, one at a time, as
  ;; the server writes it.
  (with-async-test (eb el hb)
    (declare (ignore eb el hb))
    (let ((*close-delimited-tls* nil)
          (*close-delimited-close-notify* t)
          (*close-delimited-serve-args* (list :gap 0.2)))
      (with-fixture (url close-delimited-origin)
        (let* ((res (%sync-live url '(:connect 5 :read 5)))
               (s (body-stream res))
               (events '()))
          (unwind-protect
               (loop for line = (%read-lf-line s)
                     while line
                     when (plusp (length line)) do (push line events))
            (close (response-body res)))
          (ok (equal +close-delimited-events+ (nreverse events))
              (format nil "~S" events)))))))

(deftest-parametrize close-delimited-pause-past-read-timeout-fails
    ((want-stream)
     (nil)
     (t))
  ;; Two events, then 4 s of silence under a 1 s read timeout: a timeout,
  ;; never a short body.
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* nil)
            (*close-delimited-close-notify* t)
            (*close-delimited-serve-args* (list :gap 0.1 :stall 4)))
        (with-fixture (url close-delimited-origin)
          (multiple-value-bind (c secs)
              (%timeout-condition
               (lambda () (%close-delimited-get url :want-stream want-stream
                                                    :timeout '(:connect 5 :read 1))))
            (ok (typep c 'http-timeout-error) (format nil "~A" c))
            (ok (< 0.9 secs 3.5) (format nil "failed after ~,2F s" secs))))))))

(defclass %counting-pool (http-backend-async::lru-connection-pool)
  ((releases :initform 0 :accessor %pool-releases)))

(defmethod pool-release :before ((pool %counting-pool) key connection &key on-evict)
  (declare (ignore key connection on-evict))
  (incf (%pool-releases pool)))

(deftest-parametrize close-delimited-response-is-never-pooled
    ((version want-stream)
     ("1.1" nil)
     ("1.1" t)
     ("1.0" nil))
  ;; HTTP/1.1 without Connection: close would otherwise read as keep-alive.
  (let ((http-protocol:*default-connection-pool* nil))
    (with-async-test (eb el hb)
      (declare (ignore eb el))
      (let ((*close-delimited-tls* nil)
            (*close-delimited-close-notify* t)
            (*close-delimited-serve-args* (list :version version :gap 0.1)))
        (with-fixture (url close-delimited-origin)
          (let* ((pool (make-instance '%counting-pool :max-size 4))
                 (client (make-http-client hb :pool pool)))
            (dotimes (i 2)
              (let* ((res (let ((event-protocol:*event-backend* nil)
                                (event-protocol:*event-loop* nil))
                            (http:request :get url :timeout '(:connect 5 :read 5)
                                          :want-stream want-stream
                                          :client client)))
                     (body (response-body res))
                     (octets (if (streamp body)
                                 (unwind-protect (http-backend-async::slurp-octets
                                                  (body-stream res))
                                   (close body))
                                 body)))
                (ok (equal (%close-delimited-text)
                           (babel:octets-to-string octets :encoding :utf-8)))))
            (ok (%wait-until (lambda () (= 2 *close-delimited-accepts*)) 2)
                (format nil "~D connections" *close-delimited-accepts*))
            (ok (zerop (%pool-releases pool))
                (format nil "~D connections went back to the pool"
                        (%pool-releases pool)))
            (pool-clear pool)))))))

(deftest-parametrize close-delimited-https-body-survives-pauses
    ((close-notify want-stream)
     (t nil)
     (t t)
     ;; Like Python requests / urllib3 (ssl suppress_ragged_eofs): a TCP close
     ;; without close_notify ends a close-delimited body. A framed body still
     ;; fails when it is cut short (http-incomplete-response).
     (nil nil)
     (nil t))
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* close-notify)
            (*close-delimited-serve-args* (list :gap 0.2)))
        (with-fixture (url close-delimited-origin)
          (let ((res (handler-case (%close-delimited-get url :want-stream want-stream)
                       (error (e) e))))
            (ok (typep res 'http-response) (format nil "~A" res))
            (when (typep res 'http-response)
              (ok (equal (%close-delimited-text)
                         (babel:octets-to-string (response-body res) :encoding :utf-8))
                  (format nil "close_notify=~A want-stream=~A" close-notify
                          want-stream)))))))))

(deftest-parametrize https-truncated-framed-body-still-fails
    ((want-stream)
     (nil)
     (t))
  ;; A TCP close without close_notify is EOF, but a Content-Length body that
  ;; it cuts short is still an incomplete response: not a short success, and
  ;; not the TLS error it was before #89.
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* nil)
            (*close-delimited-serve-args* (list :gap 0.05
                                                :content-length 4096)))
        (with-fixture (url close-delimited-origin)
          (let ((res (handler-case (%close-delimited-get url :want-stream want-stream)
                       (error (e) e))))
            (ok (typep res 'http-incomplete-response)
                (format nil "~S: ~A" (type-of res) res))))))))

;;; #94: :STRICT-TLS-EOF T. A ragged EOF (TCP close, no close_notify) on a
;;; close-delimited HTTPS body is TLS-RAGGED-EOF-ERROR; a close_notify still
;;; ends the body cleanly. Without the option see
;;; CLOSE-DELIMITED-HTTPS-BODY-SURVIVES-PAUSES above.

(defun %strict-get (url &key want-stream (client-args '(:strict-tls-eof t)))
  "%CLOSE-DELIMITED-GET → the response, or the condition it signalled."
  (handler-case (%close-delimited-get url :want-stream want-stream
                                          :client-args client-args)
    (error (e) e)))

(deftest-parametrize strict-tls-eof-ragged-close-delimited-fails
    ((want-stream how)
     (nil :option)
     (t :option)
     (nil :defaults)
     (nil :special))
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* nil)
            (*close-delimited-serve-args* (list :gap 0.05)))
        (with-fixture (url close-delimited-origin)
          (let ((res (let ((*strict-tls-eof* (eq how :special)))
                       (%strict-get url :want-stream want-stream
                                        :client-args
                                    (ecase how
                                      (:option '(:strict-tls-eof t))
                                      (:defaults '(:defaults (:strict-tls-eof t)))
                                      (:special '()))))))
            (ok (typep res 'tls-ragged-eof-error)
                (format nil "~S: ~A" (type-of res) res))
            (ok (typep res 'http-tls-error))
            (ok (typep res 'http-incomplete-response))
            (when (typep res 'tls-ragged-eof-error)
              (ok (plusp (http-incomplete-response-octets res)))
              (if want-stream
                  (ok (null (tls-ragged-eof-error-response res)))
                  (ok (equal (%close-delimited-text)
                             (babel:octets-to-string
                              (response-body (tls-ragged-eof-error-response res))
                              :encoding :utf-8)))))))))))

(deftest-parametrize strict-tls-eof-option-off-accepts-ragged
    ((want-stream)
     (nil)
     (t))
  ;; :STRICT-TLS-EOF NIL wins over a true *STRICT-TLS-EOF*.
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb)
          (*strict-tls-eof* t))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* nil)
            (*close-delimited-serve-args* (list :gap 0.05)))
        (with-fixture (url close-delimited-origin)
          (let ((res (%strict-get url :want-stream want-stream
                                      :client-args '(:strict-tls-eof nil))))
            (ok (typep res 'http-response) (format nil "~A" res))
            (when (typep res 'http-response)
              (ok (equal (%close-delimited-text)
                         (babel:octets-to-string (response-body res)
                                                 :encoding :utf-8))))))))))

(deftest-parametrize strict-tls-eof-close-notify-accepted
    ((strict want-stream)
     (t nil)
     (t t)
     (nil nil)
     (nil t))
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* t)
            (*close-delimited-serve-args* (list :gap 0.05)))
        (with-fixture (url close-delimited-origin)
          (let ((res (%strict-get url :want-stream want-stream
                                      :client-args (list :strict-tls-eof strict))))
            (ok (typep res 'http-response) (format nil "~A" res))
            (when (typep res 'http-response)
              (ok (equal (%close-delimited-text)
                         (babel:octets-to-string (response-body res)
                                                 :encoding :utf-8))
                  (format nil "strict=~A want-stream=~A" strict want-stream)))))))))

(deftest-parametrize strict-tls-eof-continue-accepts-body
    ((want-stream)
     (nil)
     (t))
  ;; CONTINUE takes the body as it is: the response from a blocking SEND, an
  ;; EOF where a streamed body ended.
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb)
          (continued 0))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* nil)
            (*close-delimited-serve-args* (list :gap 0.05)))
        (with-fixture (url close-delimited-origin)
          (let ((res (handler-case
                         (handler-bind ((tls-ragged-eof-error
                                          (lambda (c)
                                            (incf continued)
                                            (continue c))))
                           (%close-delimited-get url :want-stream want-stream
                                                     :client-args '(:strict-tls-eof t)))
                       (error (e) e))))
            (ok (= 1 continued) (format nil "~D CONTINUEs" continued))
            (ok (typep res 'http-response) (format nil "~A" res))
            (when (typep res 'http-response)
              (ok (= 200 (response-status res)))
              (ok (equal (%close-delimited-text)
                         (babel:octets-to-string (response-body res)
                                                 :encoding :utf-8))))))))))

(deftest strict-tls-eof-leaves-other-bodies-alone
  ;; Cleartext close-delimited: no TLS, nothing to check. A framed HTTPS body
  ;; cut short is still HTTP-INCOMPLETE-RESPONSE, not the ragged-EOF error.
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (let ((*close-delimited-tls* nil)
            (*close-delimited-close-notify* t)
            (*close-delimited-serve-args* (list :gap 0.05)))
        (with-fixture (url close-delimited-origin)
          (let ((res (%strict-get url)))
            (ok (typep res 'http-response) (format nil "~A" res)))))
      (let ((*close-delimited-tls* t)
            (*close-delimited-close-notify* nil)
            (*close-delimited-serve-args* (list :gap 0.05
                                                :content-length 4096)))
        (with-fixture (url close-delimited-origin)
          (let ((res (%strict-get url)))
            (ok (typep res 'http-incomplete-response) (format nil "~A" res))
            (ng (typep res 'tls-ragged-eof-error))))))))
