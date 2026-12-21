(in-package #:http-backend-async/tests)

;;; User-Agent on the wire (http-protocol#54): the protocol default, client
;;; and request overrides, NIL removes. Python reference:
;;; fixtures/user-agent-python.sexp from fixtures/user-agent-python.py.

(defvar *seen-user-agents* nil)

(defun %ua-handler (method path headers body)
  (declare (ignore method path body))
  (setf *seen-user-agents*
        (loop for (name . value) in headers
              when (string-equal name "user-agent")
                collect value))
  (values 200 '(("content-type" . "text/plain")) (babel:string-to-octets "ok")))

(defun %ua-fixture ()
  (with-open-file (in (asdf:system-relative-pathname
                       "http-backend-async" "tests/fixtures/user-agent-python.sexp"))
    (let ((*read-eval* nil)
          (*package* (find-package '#:http-backend-async/tests)))
      (read in))))

(defun %ua-headers (ua)
  (if (eq ua :absent) nil (list (cons "User-Agent" ua))))

(deftest user-agent-python-parity
  (let ((cases (getf (%ua-fixture) :cases))
        (agree 0))
    (let ((*http-fixture-handler* #'%ua-handler)
          (*http-fixture-keep-alive* nil))
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (loop for (name client-ua request-ua sent) in cases
                for want = (substitute *default-user-agent* :default sent)
                do (with-async-test (eb el hb)
                     (let ((client (make-http-client hb :headers (%ua-headers client-ua))))
                       (setf *seen-user-agents* :none)
                       (await (get-async (fixture-url "/ok")
                                         :client client
                                         :headers (%ua-headers request-ua)) :timeout 5.0)
                       (ok (equal want *seen-user-agents*)
                           (format nil "~(~A~): ~S" name *seen-user-agents*))
                       (when (equal want *seen-user-agents*) (incf agree)))))))
    (ok (= 7 (length cases)))
    (ok (= agree (length cases)) (format nil "~D of ~D agree" agree (length cases)))))

(deftest user-agent-request-overrides-other-client-headers
  (let ((*http-fixture-handler* (lambda (method path headers body)
                                  (declare (ignore method path body))
                                  (setf *seen-user-agents*
                                        (loop for (name . value) in headers
                                              when (string-equal name "x-app")
                                                collect value))
                                  (values 200 nil (babel:string-to-octets "ok"))))
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (let ((client (make-http-client hb :headers '((:x-app . "client")))))
          (await (get-async (fixture-url "/ok") :client client
                                                :headers '(("X-App" . "request"))) :timeout 5.0)
          (ok (equal '("request") *seen-user-agents*)))))))
