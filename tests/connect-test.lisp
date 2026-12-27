(in-package #:http-backend-async/tests)

;;; Connect and name resolution: #59, #80, #86, #109.

(defun %refused-port ()
  "A local port nobody listens on: bound, then closed."
  (let* ((server (usocket:socket-listen "127.0.0.1" 0 :reuse-address t))
         (port (usocket:get-local-port server)))
    (usocket:socket-close server)
    port))

(deftest refused-connect-fails-at-once
  "#59: a refused connect is a connection error at once on every OS, not a
   timeout after the request's whole :timeout."
  (with-async-test (eb el hb)
    (let* ((port (%refused-port))
           (start (get-internal-real-time))
           (outcome (handler-case
                        (await (get-async (format nil "http://127.0.0.1:~D/" port)
                                          :timeout 20) :timeout 15)
                      (error (e) e)
                      (http-connection-error (e) e)))
           (secs (%elapsed-since start)))
      (ok (typep outcome 'http-connection-error)
          (format nil "connection error (got ~A: ~A)" (type-of outcome) outcome))
      (ok (< secs 5) (format nil "failed within 5 s (took ~,1F s)" secs)))))

(defun %get-dialling (hb port addresses)
  "GET http://many.test:PORT/ok, many.test being ADDRESSES → response or condition."
  (let ((client (make-http-client hb :pool nil :retry nil
                                     :defaults (list :connect-to
                                                     (list (cons "many.test" addresses))))))
    (handler-case
        (await (get-async (format nil "http://many.test:~D/ok" port)
                          :client client :timeout 10)
               :timeout 15)
      (error (e) e))))

(deftest refused-address-is-followed-by-the-next
  "#223: a host with several addresses, the first ones refusing: the request goes
   on to the next one, as curl does. The refusal of a pending connect counts too."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (port http-fixture)
      (with-async-test (eb el hb)
        (dolist (addresses '(("::1" "127.0.0.1")
                             ("::1" "::1" "127.0.0.1")))
          (let ((res (%get-dialling hb port addresses)))
            (ok (typep res 'http-response) (format nil "~A: ~A" addresses res))))))))

(deftest every-address-refused-is-a-connection-error
  (with-async-test (eb el hb)
    (let ((res (%get-dialling hb (%refused-port) '("127.0.0.1" "127.0.0.1"))))
      (ok (typep res 'http-connection-error) (format nil "~A: ~A" (type-of res) res)))))

(deftest bound-event-backend-without-loop
  "#80: a bound *EVENT-BACKEND* and no *EVENT-LOOP* or maker: a blocking
   request makes its own loop of that backend."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore el hb))
        (let ((res (let ((*event-backend-maker* nil)
                         (event-protocol:*event-backend* eb)
                         (event-protocol:*event-loop* nil))
                     (handler-case (http:get (fixture-url "/ok") :timeout 10)
                       (http-error (e) e)))))
          (ok (typep res 'http-response) (princ-to-string res))
          (ok (and (typep res 'http-response) (= 200 (response-status res)))))))))

(define-condition %report-fails (error) ()
  (:report (lambda (c stream)
             (declare (ignore c stream))
             (error "the report itself failed"))))

(deftest condition-text-survives-a-failing-report
  "#86: a condition whose report signals (SBCL's NAME-SERVICE-ERROR on
   Windows) still gets a message."
  (let ((text (http-backend-async::%condition-text (make-condition '%report-fails))))
    (ok (search "report-fails" text) text))
  (ok (equal "plain" (http-backend-async::%condition-text
                      (make-condition 'simple-error :format-control "plain")))))

(deftest dns-failure-names-the-host
  "#86: the message of a failed lookup names the host, on every OS."
  (with-async-test (eb el hb)
    (let ((outcome (handler-case
                       (await (get-async "http://origin.invalid/a" :timeout 10) :timeout 15)
                     (http-error (e) e))))
      (ok (typep outcome 'http-connection-error)
          (format nil "~A: ~A" (type-of outcome) outcome))
      (ok (search "origin.invalid" (princ-to-string outcome))
          (princ-to-string outcome))
      (ok (not (search "gai_strerror" (princ-to-string outcome)))))))

(deftest-parametrize address-literal-octets
    ((host expected)
     ("127.0.0.1" #(127 0 0 1))
     ("::1" #(0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 1))
     ("[::1]" #(0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 1))
     ("2001:db8::2" #(32 1 13 184 0 0 0 0 0 0 0 0 0 0 0 2))
     ("example.com" nil)
     ("cafe.be" nil)
     ("1.2.3" nil))
  (ok (equalp expected (http-backend-async::%address-literal host))
      (format nil "~A → ~A" host (http-backend-async::%address-literal host))))

(defun %ipv6-loopback-p ()
  "T when usocket opens a real IPv6 listener on ::1 here. On Windows SBCL it
   resolves ::1 through gethostbyname, which knows no IPv6, so the fixture
   would not be listening on ::1 at all."
  (handler-case
      (let ((l (usocket:socket-listen "::1" 0)))
        (unwind-protect (eql 16 (length (usocket:get-local-address l)))
          (usocket:socket-close l)))
    (error () nil)))

(deftest ipv6-literal-url-connects
  "#109: http://[::1]:PORT/ dials an IPv6 socket (was EADDRNOTAVAIL on macOS:
   SBCL's lookup of ::1 returned no IPv4 address)."
  (if (not (%ipv6-loopback-p))
      (skip "no IPv6 listener on ::1 from usocket here")
      (let ((*http-fixture-host* "::1")
            (*http-fixture-handler* nil)
            (*http-fixture-keep-alive* nil))
        (with-fixture (port http-fixture)
          (with-async-test (eb el hb)
            (let ((res (handler-case
                           (await (get-async (format nil "http://[::1]:~D/ok" port)
                                             :timeout 10) :timeout 15)
                         (error (e) e))))
              (ok (typep res 'http-response) (princ-to-string res))
              (ok (and (typep res 'http-response)
                       (equal "ok" (%body-text res))))))))))
