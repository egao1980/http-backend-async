(in-package #:http-backend-async/tests)

;;;; #150: a pooled TLS connection is reused only by a client with the same
;;;; :verify. A connection opened with :verify nil never reaches a client
;;;; that verifies.

(defun %serve-keep-alive-tls (conn)
  "Answer requests on the accepted socket CONN over TLS (mtls-server.crt)
   until the client closes it."
  (unwind-protect
       (ignore-errors
        (setf (usocket:socket-option conn :receive-timeout) 10)
        (let ((tls (cl+ssl:make-ssl-server-stream
                    (usocket:socket-stream conn)
                    :certificate (%test-cert "mtls-server.crt")
                    :key (%test-cert "mtls-server.key")
                    :unwrap-stream-p nil)))
          (loop for head = (%read-head tls)
                while (plusp (length head))
                do (%answer tls t))))
    (ignore-errors (usocket:socket-close conn))))

(defun %call-with-keep-alive-tls-origin (fn)
  "Call FN with the port of a TLS origin on 127.0.0.1 that keeps
   connections alive and serves any number of them → (values result
   connections-accepted)."
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (accepted 0)
         (stop nil)
         (thread (stack-concurrency:make-thread
                  (lambda ()
                    (loop until stop
                          do (when (%wait-for-connection listener 0.2)
                               (let ((conn (ignore-errors
                                            (usocket:socket-accept
                                             listener :element-type '(unsigned-byte 8)))))
                                 (when conn
                                   (incf accepted)
                                   (stack-concurrency:make-thread
                                    (lambda () (%serve-keep-alive-tls conn))
                                    :name "keep-alive-tls-origin connection"))))))
                  :name "keep-alive-tls-origin")))
    (unwind-protect
         (values (funcall fn (usocket:get-local-port listener)) accepted)
      (setf stop t)
      (stack-concurrency:join-thread thread)
      (ignore-errors (usocket:socket-close listener)))))

(deftest unverified-connection-is-not-reused-by-a-verifying-client
  (%unless-ccl-arm64-fixture-crash
   (let ((pool (make-lru-connection-pool)))
     (multiple-value-bind (results accepted)
         (%call-with-keep-alive-tls-origin
          (lambda (port)
            (with-async-test (eb el hb)
              (let ((url (format nil "https://127.0.0.1:~D/" port))
                    (lax (make-http-client hb :verify nil :pool pool :retry nil))
                    (strict (make-http-client hb :pool pool :retry nil)))
                (flet ((run (client)
                         (handler-case
                             (%await-promise (get-async url :client client) eb el :timeout 10)
                           (error (e) e))))
                  (list (run lax) (run strict) (run lax)))))))
       (destructuring-bind (lax strict lax-again) results
         (ok (%ok-response-p lax) (format nil ":verify nil (got ~A)" lax))
         (ok (typep strict 'tls-verify-error)
             (format nil "the verifying client dials its own connection and refuses the certificate (got ~A)" strict))
         (ok (%ok-response-p lax-again)
             (format nil "the unverified connection is still pooled for :verify nil (got ~A)" lax-again))
         (ok (= 2 accepted) (format nil "connections: one unverified, one refused (got ~D)" accepted)))))))

(deftest verify-mode-keeps-pools-apart
  (let* ((hb (make-async-backend))
         (default (make-http-client hb))
         (required (make-http-client hb :verify :required))
         (lax (make-http-client hb :verify nil))
         (optional (make-http-client hb :verify :optional)))
    (ok (string= "" (client-pool-tag default)))
    (ok (string= "" (client-pool-tag required)) ":required is the default check")
    (ok (string/= "" (client-pool-tag lax)))
    (ok (string/= "" (client-pool-tag optional)))
    (ok (string/= (client-pool-tag lax) (client-pool-tag optional)))))
