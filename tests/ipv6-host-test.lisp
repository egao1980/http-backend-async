(in-package #:http-backend-async/tests)

;;; #104: an IPv6 literal keeps its brackets in Host; the socket gets it bare.

(deftest-parametrize host-header-value-brackets-ipv6
    ((host port scheme expected)
     ("::1" 80 "http" "[::1]")
     ("::1" 8080 "http" "[::1]:8080")
     ("2001:db8::1" 443 "https" "[2001:db8::1]")
     ("2001:db8::1" 8443 "https" "[2001:db8::1]:8443")
     ("127.0.0.1" 8080 "http" "127.0.0.1:8080")
     ("example.com" 443 "https" "example.com"))
  (ok (string= expected (http-backend-async::host-header-value host port scheme))))

(deftest-parametrize redirect-hop-host-brackets-ipv6
    ((location expected-host expected-port)
     ("http://[::1]/next" "[::1]" 80)
     ("http://[::1]:8080/next" "[::1]:8080" 8080))
  (multiple-value-bind (method uri headers body host port)
      (http-backend-async::prepare-redirect-hop
       302 (quri:uri "http://[::1]:9000/start") (quri:uri location)
       :get #() '(("host" . "[::1]:9000")) (cl-cookie:make-cookie-jar) nil)
    (declare (ignore method uri body))
    (ok (equal expected-host (cdr (assoc "host" headers :test #'string-equal)))
        (format nil "Host ~S" (cdr (assoc "host" headers :test #'string-equal))))
    (ok (string= "::1" host) "the socket address is bare")
    (ok (eql expected-port port))))

(defvar *ipv6-host-seen* nil)

(deftest-parametrize initial-request-host-brackets-ipv6
    ((url expected)
     ("http://[::1]/h" "[::1]")
     ("http://[::1]:8080/h" "[::1]:8080"))
  ;; Through a cleartext HTTP proxy (the fixture): the request goes out in
  ;; absolute-form with its Host, and no IPv6 socket is needed.
  (setf *ipv6-host-seen* nil)
  (let ((*http-fixture-handler* (lambda (method path headers body)
                                  (declare (ignore method path body))
                                  (setf *ipv6-host-seen*
                                        (cdr (assoc "host" headers :test #'string-equal)))
                                  (values 200 nil (babel:string-to-octets "ok"))))
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (let* ((client (make-http-client hb :proxy (format nil "http://127.0.0.1:~A"
                                                           *fixture-port*)
                                            :pool nil))
               (res (await (get-async url :client client) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equal expected *ipv6-host-seen*)
              (format nil "Host ~S" *ipv6-host-seen*)))))))
