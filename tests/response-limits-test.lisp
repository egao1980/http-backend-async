(in-package #:http-backend-async/tests)

;;;; #154: response size limits. A header block, a run of 1xx responses, a
;;;; body read whole, its decoded size and the stacked codings each have a
;;;; limit; past it HTTP-RESPONSE-TOO-LARGE, and the connection is not pooled.

(defun %call-with-raw-origin (response fn)
  "Serve one connection on 127.0.0.1: read the request head, write RESPONSE
   (octets), hold the connection until the client closes it (10 s at most).
   Call FN with the port."
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (thread (stack-concurrency:make-thread
                  (lambda ()
                    (when (%wait-for-connection listener 10)
                      (let ((conn (usocket:socket-accept listener :element-type '(unsigned-byte 8))))
                        (unwind-protect
                             (ignore-errors
                              (setf (usocket:socket-option conn :receive-timeout) 10)
                              (let ((s (usocket:socket-stream conn)))
                                (%read-head s)
                                (write-sequence response s)
                                (finish-output s)
                                (loop while (read-byte s nil nil))))
                          (ignore-errors (usocket:socket-close conn))))))
                  :name "raw-origin-fixture")))
    (unwind-protect (funcall fn (usocket:get-local-port listener))
      (ignore-errors (usocket:socket-close listener))
      (stack-concurrency:join-thread thread))))

(defun %join-octets (&rest parts)
  "PARTS (strings in Latin-1, or octet vectors) joined."
  (apply #'concatenate '(vector (unsigned-byte 8))
         (mapcar (lambda (p) (if (stringp p) (map 'vector #'char-code p) p)) parts)))

(defun %raw-head (&rest lines)
  (format nil "~{~A~C~C~}~C~C"
          (loop for l in lines append (list l #\Return #\Newline))
          #\Return #\Newline))

(defun %raw-get (response &key defaults want-stream)
  "GET from a raw origin answering RESPONSE → response or condition."
  (%call-with-raw-origin
   response
   (lambda (port)
     (with-async-test (eb el hb)
       (let ((client (make-http-client hb :pool nil :retry nil :defaults defaults)))
         (handler-case
             (await (get-async (format nil "http://127.0.0.1:~D/" port)
                               :client client :want-stream want-stream) :timeout 10)
           (error (e) e)))))))

(defun %too-large-p (res name)
  (and (typep res 'http-response-too-large)
       (typep res 'http-protocol-error)
       (eq name (http-response-too-large-limit-name res))))

(deftest response-header-block-limit
  (let* ((pad (make-string 1000 :initial-element #\a))
         (endless (apply #'%join-octets (format nil "HTTP/1.1 200 OK~C~C" #\Return #\Newline)
                         (loop repeat 40 collect (format nil "X-Pad: ~A~C~C" pad #\Return #\Newline))))
         (res (%raw-get endless :defaults '(:max-response-header-octets 8192))))
    (ok (%too-large-p res :max-response-header-octets) (format nil "got ~A" res))
    (ok (and (typep res 'http-response-too-large)
             (= 8192 (http-response-too-large-limit res)))))
  (testing "a status line that never ends"
    (let ((res (%raw-get (%join-octets "HTTP/1.1 200 " (make-string 20000 :initial-element #\x))
                         :defaults '(:max-response-header-octets 8192))))
      (ok (%too-large-p res :max-response-header-octets) (format nil "got ~A" res))))
  (testing "a header block under the limit"
    (let ((res (%raw-get (%join-octets (%raw-head "HTTP/1.1 200 OK" "Content-Length: 2"
                                         (format nil "X-Pad: ~A" (make-string 4000 :initial-element #\a)))
                                  "ok")
                         :defaults '(:max-response-header-octets 8192))))
      (ok (%ok-response-p res) (format nil "got ~A" res)))))

(deftest interim-response-limit
  (flet ((with-interim (n)
           (apply #'%join-octets
                  (append (loop repeat n collect (%raw-head "HTTP/1.1 103 Early Hints" "Link: </a>"))
                          (list (%raw-head "HTTP/1.1 200 OK" "Content-Length: 2") "ok")))))
    (ok (%ok-response-p (%raw-get (with-interim 3))) "3 interim responses")
    (let ((res (%raw-get (with-interim (1+ *max-interim-responses*)))))
      (ok (%too-large-p res :max-interim-responses) (format nil "got ~A" res)))
    (ok (%ok-response-p (%raw-get (with-interim 40) :defaults '(:max-interim-responses nil)))
        "NIL: no limit")))

(deftest response-body-limit
  (let ((big (%join-octets (%raw-head "HTTP/1.1 200 OK" "Content-Length: 100000")
                      (make-array 100000 :element-type '(unsigned-byte 8) :initial-element 65))))
    (let ((res (%raw-get big :defaults '(:max-response-body-octets 50000))))
      (ok (%too-large-p res :max-response-body-octets) (format nil "read whole: ~A" res)))
    (let ((res (%raw-get big :defaults '(:max-response-body-octets 100000))))
      (ok (and (typep res 'http-response) (= 100000 (length (response-body res))))
          (format nil "exactly at the limit: ~A" res)))
    (testing "a close-delimited body"
      (let ((res (%raw-get (%join-octets (%raw-head "HTTP/1.1 200 OK" "Connection: close")
                                    (make-array 100000 :element-type '(unsigned-byte 8)))
                           :defaults '(:max-response-body-octets 50000))))
        (ok (%too-large-p res :max-response-body-octets) (format nil "got ~A" res))))
    (testing ":want-stream has no body limit"
      (let ((res (%raw-get big :defaults '(:max-response-body-octets 50000) :want-stream t)))
        (ok (typep res 'http-response) (format nil "got ~A" res))
        (when (typep res 'http-response)
          (close (response-body res)))))))

(deftest declared-content-length-over-limit
  (testing "Content-Length over :max-response-body-octets is refused at the head, with no body"
    (let ((reply (%join-octets
                  (%raw-head "HTTP/1.1 200 OK" "Content-Length: 20000000"))))
      (let ((res (%raw-get reply :defaults '(:max-response-body-octets 1000))))
        (ok (%too-large-p res :max-response-body-octets) (format nil "got ~A" res))
        (ok (and (typep res 'http-response-too-large)
                 (= 1000 (http-response-too-large-limit res)))))))
  (testing "a Content-Length at the limit is read normally"
    (let ((reply (%join-octets (%raw-head "HTTP/1.1 200 OK" "Content-Length: 2") "ok")))
      (let ((res (%raw-get reply :defaults '(:max-response-body-octets 2))))
        (ok (%ok-response-p res) (format nil "got ~A" res))))))

(defun %gzip-times (octets &optional (times 1))
  (loop repeat times
        do (setf octets (encode-content-codings '(:gzip) octets)))
  octets)

(deftest decoded-body-limit
  (let* ((zeros (make-array (* 4 1024 1024) :element-type '(unsigned-byte 8) :initial-element 0))
         (twice (%gzip-times zeros 2))
         (reply (%join-octets (%raw-head "HTTP/1.1 200 OK" "Content-Encoding: gzip, gzip"
                                (format nil "Content-Length: ~D" (length twice)))
                         twice)))
    (ok (< (length twice) 20000) (format nil "~D octets on the wire" (length twice)))
    (let ((res (%raw-get reply :defaults '(:max-response-body-octets 1000000))))
      (ok (%too-large-p res :max-response-body-octets) (format nil "got ~A" res)))
    (let ((res (%raw-get reply)))
      (ok (and (typep res 'http-response) (equalp zeros (response-body res)))
          (format nil "under the default limit (got ~A)" res)))))

(deftest stacked-codings-limit
  (let* ((body (%gzip-times (babel:string-to-octets "ok") 6))
         (reply (%join-octets (%raw-head "HTTP/1.1 200 OK" "Content-Encoding: gzip, gzip, gzip, gzip, gzip, gzip"
                                (format nil "Content-Length: ~D" (length body)))
                         body)))
    (let ((res (%raw-get reply)))
      (ok (%too-large-p res :max-content-codings) (format nil "6 codings (got ~A)" res)))
    (let ((res (%raw-get reply :want-stream t)))
      (ok (%too-large-p res :max-content-codings) (format nil "6 codings, streamed (got ~A)" res)))
    (let ((res (%raw-get reply :defaults '(:max-content-codings 6))))
      (ok (%ok-response-p res) (format nil "limit 6 (got ~A)" res)))))

(deftest response-over-a-limit-is-not-pooled
  (let ((*http-fixture-handler* (lambda (method path headers body)
                                  (declare (ignore method headers body))
                                  (values 200 '(("content-type" . "text/plain"))
                                          (babel:string-to-octets
                                           (if (string= path "/big")
                                               (make-string 5000 :initial-element #\a)
                                               "ok")))))
        (*http-fixture-keep-alive* t))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (let ((client (make-http-client hb :pool (make-lru-connection-pool) :retry nil
                                           :defaults '(:max-response-body-octets 1000))))
          (flet ((run (path)
                   (handler-case (await (get-async (fixture-url path) :client client) :timeout 5.0)
                     (error (e) e))))
            (ok (%ok-response-p (run "/small")))
            (ok (%too-large-p (run "/big") :max-response-body-octets))
            (ok (%ok-response-p (run "/small")))
            (ok (= 2 *fixture-accept-count*)
                (format nil "a new connection after the refused body (~D accepted)"
                        *fixture-accept-count*))))))))

(http2/server:define-exact-handler "/http-backend-async/h2-limit"
    (lambda (connection stream)
      (http2/core:send-headers stream '((:status "200")
                                        ("content-type" "application/octet-stream")))
      (dotimes (i 10)
        (http2/core:write-data-frame stream
                                     (make-array 10000 :element-type '(unsigned-byte 8)
                                                       :initial-element 66)
                                     :end-stream (= i 9))
        (http2/core:flush-http2-data connection))))

(deftest h2-response-body-limit
  "HTTP/2: a body read whole stops at the limit; the connection's other
   requests go on."
  (with-async-test (eb el hb)
    (multiple-value-bind (server url)
        (http2/server:start 0 :dispatcher 'http2/server:detached-tls-threaded-dispatcher
                              :host "127.0.0.1"
                              :certificate-file (%test-cert "origin.crt")
                              :private-key-file (%test-cert "origin.key"))
      (unwind-protect
           (let ((target (format nil "https://127.0.0.1:~D/http-backend-async/h2-limit"
                                 (puri:uri-port url))))
             (flet ((run (limit)
                      (let ((client (make-http-client hb :verify nil :retry nil
                                                         :pool (make-lru-connection-pool)
                                                         :defaults (list :max-response-body-octets limit))))
                        (handler-case
                            (await (get-async target :client client :accept-encoding nil) :timeout 10)
                          (error (e) e)))))
               (let ((res (run 50000)))
                 (ok (%too-large-p res :max-response-body-octets) (format nil "got ~A" res)))
               (let ((res (run 100000)))
                 (ok (and (typep res 'http-response)
                          (eq :http/2 (response-http-version res))
                          (= 100000 (length (response-body res))))
                     (format nil "at the limit (got ~A)" res)))))
        (ignore-errors (http2/server:stop server))))))

(deftest blocking-send-carries-limit-specials
  "A blocking SEND on the shared I/O group sees the caller's LET of each
   response size limit special (#160)."
  (flet ((raw-send (response)
           (%call-with-raw-origin
            response
            (lambda (port)
              (with-no-bound-loop (hb)
                (unwind-protect
                     (let ((client (make-http-client hb :pool nil :retry nil)))
                       (handler-case
                           (send hb client
                                 (make-http-request
                                  :method :get
                                  :url (format nil "http://127.0.0.1:~D/" port)))
                         (error (e) e)))
                  (shutdown-io-groups)))))))
    (testing "max-response-header-octets"
      (let* ((pad (make-string 1000 :initial-element #\a))
             (big-headers (apply #'%join-octets
                                 (format nil "HTTP/1.1 200 OK~C~C" #\Return #\Newline)
                                 (loop repeat 20
                                       collect (format nil "X-Pad: ~A~C~C"
                                                       pad #\Return #\Newline)))))
        (let ((*max-response-header-octets* 8192))
          (let ((res (raw-send big-headers)))
            (ok (%too-large-p res :max-response-header-octets)
                (format nil "got ~A" res))))))
    (testing "max-interim-responses"
      (let ((*max-interim-responses* 2))
        (let ((res (raw-send
                    (apply #'%join-octets
                           (append (loop repeat 3
                                         collect (%raw-head "HTTP/1.1 103 Early Hints"))
                                   (list (%raw-head "HTTP/1.1 200 OK" "Content-Length: 2")
                                         "ok"))))))
          (ok (%too-large-p res :max-interim-responses)
              (format nil "got ~A" res)))))
    (testing "max-response-body-octets"
      (let ((*max-response-body-octets* 50000))
        (let ((res (raw-send
                    (%join-octets (%raw-head "HTTP/1.1 200 OK" "Content-Length: 100000")
                                  (make-array 100000 :element-type '(unsigned-byte 8)
                                                     :initial-element 65)))))
          (ok (%too-large-p res :max-response-body-octets)
              (format nil "got ~A" res)))))
    (testing "max-content-codings"
      (let* ((body (%gzip-times (babel:string-to-octets "ok") 3))
             (reply (%join-octets
                     (%raw-head "HTTP/1.1 200 OK"
                                "Content-Encoding: gzip, gzip, gzip"
                                (format nil "Content-Length: ~D" (length body)))
                     body)))
        (let ((*max-content-codings* 2))
          (let ((res (raw-send reply)))
            (ok (%too-large-p res :max-content-codings)
                (format nil "got ~A" res))))))))
