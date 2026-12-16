(in-package #:http-backend-async/tests)

;;;; Client TLS options in :defaults: :tls-context (own CA, client
;;;; certificate), :tls-peer-check (key pinning), :connect-to (dial given
;;;; addresses, keep the host name for SNI and the certificate check).
;;;;
;;;; tests/certs/mtls-*: a CA, a server certificate for dns.test, localhost
;;;; and 127.0.0.1, and a client certificate, all from that CA.

(defstruct %tls-origin
  (heads '())           ; request heads read, in order
  (error nil)
  (done nil))

(defun %serve-tls-origin (listener record client-ca)
  "Answer one TLS connection on LISTENER. CLIENT-CA: require a client
   certificate from that CA file."
  (let ((conn nil)
        (ctx (and client-ca
                  (cl+ssl:make-context
                   :verify-mode (logior cl+ssl:+ssl-verify-peer+
                                        cl+ssl:+ssl-verify-fail-if-no-peer-cert+)
                   :verify-location client-ca))))
    (unwind-protect
         (handler-case
             (when (%wait-for-connection listener 10)
               (setf conn (usocket:socket-accept listener :element-type '(unsigned-byte 8)))
               (ignore-errors (setf (usocket:socket-option conn :receive-timeout) 10))
               (flet ((serve ()
                        (let* ((tls (cl+ssl:make-ssl-server-stream
                                     (usocket:socket-stream conn)
                                     :certificate (%test-cert "mtls-server.crt")
                                     :key (%test-cert "mtls-server.key")
                                     :unwrap-stream-p nil))
                               (head (%read-head tls)))
                          (when (plusp (length head))
                            (push head (%tls-origin-heads record))
                            (%answer tls nil)))))
                 (if ctx
                     (cl+ssl:with-global-context (ctx) (serve))
                     (serve))))
           (error (e)
             (setf (%tls-origin-error record) (princ-to-string e))))
      (when conn (ignore-errors (usocket:socket-close conn)))
      (when ctx (cl+ssl:ssl-ctx-free ctx))
      (setf (%tls-origin-done record) t))))

(defmacro %unless-ccl-arm64-fixture-crash (&body body)
  "BODY makes the cl+ssl server fixture abort a handshake. It reports that
   with the variadic ERR_set_error, which crashes CCL darwin-arm64
   (egao1980/cl-stack-systems#104); skipped there, as in https-proxy-test."
  #+(and ccl darwinarm64-target)
  (declare (ignore body))
  #+(and ccl darwinarm64-target)
  '(skip "CFFI varargs on CCL darwin-arm64 crash the TLS fixture (cl-stack-systems#104)")
  #-(and ccl darwinarm64-target)
  `(progn ,@body))

(defun %call-with-tls-origin (fn &key client-ca)
  "Call FN with the port of a one-connection TLS origin → (values result record)."
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (record (make-%tls-origin))
         (thread (stack-concurrency:make-thread (lambda () (%serve-tls-origin listener record client-ca))
                                                :name "tls-origin-fixture")))
    (unwind-protect
         (let ((result (funcall fn (usocket:get-local-port listener))))
           (stack-concurrency:join-thread thread)
           (values result record))
      (ignore-errors (usocket:socket-close listener)))))

(defun %context (&key client)
  (let ((ctx (cl+ssl:make-context :verify-location (%test-cert "mtls-ca.crt")
                                  :certificate-chain-file (and client (%test-cert "mtls-client.crt"))
                                  :private-key-file (and client (%test-cert "mtls-client.key")))))
    ctx))

(defun %tls-get (port defaults)
  "GET https://dns.test:PORT/ (dialled at 127.0.0.1) → response or condition."
  (with-async-test (eb el hb)
    (let ((client (make-http-client hb :verify t :pool nil :retry nil
                                       :defaults (list* :connect-to '(("dns.test" "127.0.0.1"))
                                                        defaults))))
      (handler-case
          (%await-promise (get-async (format nil "https://dns.test:~D/" port) :client client)
                          eb el :timeout 10)
        (error (e) e)))))

(deftest tls-context-and-connect-to
  (let ((ctx (%context)))
    (unwind-protect
         (multiple-value-bind (res record)
             (%call-with-tls-origin (lambda (port) (%tls-get port (list :tls-context ctx))))
           (ok (%ok-response-p res) (format nil "own CA, dialled 127.0.0.1 (got ~A)" res))
           (ok (search "host: dns.test" (string-downcase (or (first (%tls-origin-heads record)) "")))))
      (cl+ssl:ssl-ctx-free ctx)))
  (testing "without the context the test CA is not trusted"
    (%unless-ccl-arm64-fixture-crash
     (let ((res (%call-with-tls-origin (lambda (port) (%tls-get port '())))))
      (ok (typep res 'tls-verify-error) (format nil "got ~A" res))
      (ok (typep res 'http-tls-error)))))
  (testing "the certificate is checked against the URL's host"
    (%unless-ccl-arm64-fixture-crash
     (let ((ctx (%context)))
      (unwind-protect
           (let ((res (%call-with-tls-origin
                       (lambda (port)
                         (with-async-test (eb el hb)
                           (let ((client (make-http-client
                                          hb :verify t :pool nil :retry nil
                                             :defaults (list :tls-context ctx
                                                             :connect-to '(("wrong.test" "127.0.0.1"))))))
                             (handler-case
                                 (%await-promise (get-async (format nil "https://wrong.test:~D/" port)
                                                            :client client)
                                                 eb el :timeout 10)
                               (error (e) e))))))))
             (ok (typep res 'tls-verify-error) (format nil "got ~A" res)))
        (cl+ssl:ssl-ctx-free ctx))))))

(deftest tls-client-certificate
  (let ((with-cert (%context :client t))
        (without (%context)))
    (unwind-protect
         (progn
           (multiple-value-bind (res record)
               (%call-with-tls-origin (lambda (port) (%tls-get port (list :tls-context with-cert)))
                                      :client-ca (%test-cert "mtls-ca.crt"))
             (ok (%ok-response-p res) (format nil "client certificate sent (got ~A)" res))
             (ok (= 1 (length (%tls-origin-heads record)))))
           (%unless-ccl-arm64-fixture-crash
            (multiple-value-bind (res record)
                (%call-with-tls-origin (lambda (port) (%tls-get port (list :tls-context without)))
                                       :client-ca (%test-cert "mtls-ca.crt"))
              (ok (typep res 'http-error) (format nil "no certificate: refused (got ~A)" res))
              (ok (null (%tls-origin-heads record))))))
      (cl+ssl:ssl-ctx-free with-cert)
      (cl+ssl:ssl-ctx-free without))))

(define-condition %pin-mismatch (error) ())

(deftest tls-peer-check
  (let ((ctx (%context))
        (seen '()))
    (unwind-protect
         (progn
           (multiple-value-bind (res record)
               (%call-with-tls-origin
                (lambda (port)
                  (%tls-get port (list :tls-context ctx
                                       :tls-peer-check (lambda (der host)
                                                         (push (list der host) seen))))))
             (ok (%ok-response-p res))
             (ok (= 1 (length (%tls-origin-heads record)))))
           (ok (= 1 (length seen)))
           (destructuring-bind (der host) (first seen)
             (ok (equal "dns.test" host))
             (ok (typep der '(vector (unsigned-byte 8))))
             (ok (equalp der (%pem-der (%test-cert "mtls-server.crt")))
                 "the DER of the server's certificate"))
           (testing "a check that signals ends the request before it is sent"
            (%unless-ccl-arm64-fixture-crash
             (multiple-value-bind (res record)
                 (%call-with-tls-origin
                  (lambda (port)
                    (%tls-get port (list :tls-context ctx
                                         :tls-peer-check (lambda (der host)
                                                           (declare (ignore der host))
                                                           (error '%pin-mismatch))))))
               (ok (typep res 'tls-peer-check-error) (format nil "got ~A" res))
               (ok (and (typep res 'tls-peer-check-error)
                        (typep (tls-peer-check-error-cause res) '%pin-mismatch)))
               (ok (null (%tls-origin-heads record)))))))
      (cl+ssl:ssl-ctx-free ctx))))

(defun %pem-der (path)
  "DER octets of the first certificate in the PEM file PATH."
  (let* ((text (uiop:read-file-string path))
         (start (+ (search "-----BEGIN CERTIFICATE-----" text) 27))
         (end (search "-----END CERTIFICATE-----" text)))
    (coerce (stack-encoding:decode
             (remove-if (lambda (c) (member c '(#\Newline #\Return #\Space))) (subseq text start end))
             :encoding :base64)
            '(vector (unsigned-byte 8)))))

(deftest https-proxy-tunnel-takes-the-clients-tls-options
  "#127: a client's :tls-context and :tls-peer-check reach the origin's TLS
   inside an https:// proxy tunnel. The proxy hop keeps the global context."
  (testing ":tls-context: the origin is checked against the client's CA"
    (%unless-ccl-arm64-fixture-crash
      ;; trusts mtls-ca only: not the CA that signed origin.crt
      (let ((ctx (%context)))
        (unwind-protect
             (multiple-value-bind (port thread record listener) (%start-tls-proxy)
               (let* ((res (first (%call-trusting-test-ca
                                   (lambda ()
                                     (%https-proxy-get '("https://origin.test/path") port
                                                       :verify t
                                                       :defaults (list :tls-context ctx))))))
                      (record (%finish-tls-proxy thread record listener)))
                 (ok (typep res 'http-tls-error)
                     (format nil "origin certificate refused (got ~A)" res))
                 (ok (typep res 'tls-verify-error)
                     (format nil "#130: tls-verify-error, as on a direct origin (got ~S)" (type-of res)))
                 (ok (and (typep res 'tls-verify-error)
                          (equal "origin.test" (tls-verify-error-host res)))
                     "names the origin")
                 (ok (%starts-with-p "CONNECT origin.test:443" (%pr-inside record))
                     "the proxy hop, on the global context, went through")
                 (ok (null (%pr-origin record)) "no request reached the origin")))
          (cl+ssl:ssl-ctx-free ctx)))))
  (testing ":tls-peer-check sees the origin's certificate"
    (let ((seen '()))
      (multiple-value-bind (port thread record listener) (%start-tls-proxy)
        (let* ((res (first (%call-trusting-test-ca
                            (lambda ()
                              (%https-proxy-get '("https://origin.test/path") port
                                                :verify t
                                                :defaults (list :tls-peer-check
                                                                (lambda (der host)
                                                                  (push (list der host) seen))))))))
               (record (%finish-tls-proxy thread record listener)))
          (ok (%ok-response-p res) (format nil "200 through the tunnel (got ~A)" res))
          (ok (equal '("origin.test") (mapcar #'second seen))
              (format nil "called once, for the origin (~S)" (mapcar #'second seen)))
          (ok (equalp (first (first seen)) (%pem-der (%test-cert "origin.crt")))
              "the DER of the origin's certificate")
          (ok (null (%pr-error record)) (format nil "fixture: ~A" (%pr-error record)))))))
  (testing "a peer check that signals ends the request before it is sent"
    (%unless-ccl-arm64-fixture-crash
      (multiple-value-bind (port thread record listener) (%start-tls-proxy)
        (let* ((res (first (%call-trusting-test-ca
                            (lambda ()
                              (%https-proxy-get '("https://origin.test/path") port
                                                :verify t
                                                :defaults (list :tls-peer-check
                                                                (lambda (der host)
                                                                  (declare (ignore der host))
                                                                  (error '%pin-mismatch))))))))
               (record (%finish-tls-proxy thread record listener)))
          (ok (typep res 'tls-peer-check-error) (format nil "got ~A" res))
          (ok (and (typep res 'tls-peer-check-error)
                   (typep (tls-peer-check-error-cause res) '%pin-mismatch)))
          (ok (null (%pr-origin record)) "no request reached the origin"))))))

(deftest tls-options-keep-pools-apart
  (let ((plain (make-http-client (make-async-backend)))
        (pinned (make-http-client (make-async-backend)
                                  :defaults (list :tls-peer-check (lambda (d h) (declare (ignore d h)))))))
    (ok (string= "" (client-pool-tag plain)))
    (ok (plusp (length (client-pool-tag pinned))))
    (ok (string= (client-pool-tag pinned) (client-pool-tag pinned)))))

;;; #123: a blocking SEND runs on the client's I/O thread (since 0.3.0). The
;;; cl+ssl global context the caller bound with WITH-GLOBAL-CONTEXT still
;;; applies: it travels with the request.

(defun %blocking-get (hb client url)
  "Blocking GET of URL on CLIENT → response or condition."
  (handler-case (send hb client (make-http-request :method :get :url url))
    (error (e) e)))

(deftest blocking-send-carries-the-callers-tls-context
  (testing "origin: the caller's context trusts its CA"
    (let ((ctx (%context)))
      (unwind-protect
           (let ((res (with-no-bound-loop (hb)
                        (let ((client (make-http-client
                                       hb :verify t :pool nil :retry nil :timeout 10
                                       :defaults (list :connect-to '(("dns.test" "127.0.0.1"))))))
                          (unwind-protect
                               (%call-with-tls-origin
                                (lambda (port)
                                  (cl+ssl:with-global-context (ctx)
                                    (%blocking-get hb client
                                                   (format nil "https://dns.test:~D/" port)))))
                            (close-async-client client))))))
             (ok (%ok-response-p res) (format nil "own CA via WITH-GLOBAL-CONTEXT (got ~A)" res)))
        (cl+ssl:ssl-ctx-free ctx))))
  (testing "https:// proxy: both hops verified with the caller's context"
    (dolist (url '("http://origin.test/path" "https://origin.test/path"))
      (multiple-value-bind (port thread record listener) (%start-tls-proxy)
        (let* ((res (with-no-bound-loop (hb)
                      (let ((client (make-http-client
                                     hb :proxy (format nil "https://user:secret@127.0.0.1:~D" port)
                                     :verify t :retry nil :timeout 10)))
                        (unwind-protect
                             (%call-trusting-test-ca
                              (lambda () (%blocking-get hb client url)))
                          (close-async-client client)))))
               (record (%finish-tls-proxy thread record listener)))
          (ok (%ok-response-p res) (format nil "~A (got ~A)" url res))
          (ok (null (%pr-error record)) (format nil "fixture: ~A" (%pr-error record))))))))
