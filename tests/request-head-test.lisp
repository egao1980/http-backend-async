(in-package #:http-backend-async/tests)

;;;; #151: CR, LF or NUL in a header name or value, the method or the URL
;;;; path would end the request line or a header line on the wire (request
;;;; splitting). Each is refused with HTTP-PROTOCOL-ERROR and nothing reaches
;;;; the server.

(defun %crlf (before after)
  (format nil "~A~C~C~A" before #\Return #\Newline after))

(defun %bad-request-outcome (method path headers)
  "Send METHOD PATH (on the fixture) with HEADERS → (values condition-or-response
   requests-the-fixture-saw)."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignorable hb))
        (let ((res (handler-case
                       (await (request-async method (fixture-url path)
                                             :headers headers :max-redirects 0) :timeout 5.0)
                     (error (e) e))))
          (values res *fixture-request-count*))))))

(deftest-parametrize request-head-refuses-control-characters
    ((what method path headers)
     ("CRLF in a header value" :get "/ok" (list (cons "x-a" (%crlf "1" "Injected: yes"))))
     ("LF in a header value" :get "/ok" (list (cons "x-a" (format nil "1~CInjected: yes" #\Newline))))
     ("CR in a header value" :get "/ok" (list (cons "x-a" (format nil "1~CInjected: yes" #\Return))))
     ("NUL in a header value" :get "/ok" (list (cons "x-a" (format nil "1~C" #\Nul))))
     ("CRLF in a header name" :get "/ok" (list (cons (%crlf "x-a: 1" "Injected") "yes")))
     ("space in a header name" :get "/ok" (list (cons "x a" "1")))
     ("CRLF in the method" (%crlf "GET / HTTP/1.1" "Host: evil") "/ok" '())
     ("CRLF in the path" :get (%crlf "/a" "X-Inj: 1") '())
     ("space in the path" :get "/a b" '())
     ("NUL in the query" :get (format nil "/ok?q=~C" #\Nul) '())
     ("CRLF in the query" :get (%crlf "/ok?q=1" "X-Inj: 1") '()))
  (multiple-value-bind (res seen) (%bad-request-outcome method path headers)
    (ok (typep res 'http-protocol-error) (format nil "~A: refused (got ~A)" what res))
    (ok (zerop seen) (format nil "~A: nothing reached the server (~D requests)" what seen))))

(deftest request-head-error-does-not-show-the-value
  (multiple-value-bind (res seen)
      (%bad-request-outcome :get "/ok" (list (cons "authorization" (%crlf "Bearer s3cret" "x"))))
    (ok (typep res 'http-protocol-error))
    (ok (zerop seen))
    (ok (not (search "s3cret" (princ-to-string res))) (format nil "report: ~A" res))))

(deftest request-head-accepts-ordinary-requests
  (multiple-value-bind (res seen)
      (%bad-request-outcome :get "/ok" (list (cons "x-a" (format nil "tab~Cand é" #\Tab))
                                             (cons "X-Custom_Name.1" "1")))
    (ok (and (typep res 'http-response) (= 200 (response-status res)))
        (format nil "got ~A" res))
    (ok (= 1 seen))))

(deftest h2-open-request-refuses-control-characters
  (if (not (ensure-http2))
      (skip "http2/client not loadable")
      (flet ((open-with (method uri headers)
               (handler-case
                   (h2-open-request (make-async-h2-session (make-instance 'async-h2-pump-stream))
                                    method (quri:uri uri) headers)
                 (error (e) e))))
        (ok (typep (open-with :get "https://h.test/" (list (cons "x-a" (%crlf "1" "x: y"))))
                   'http-protocol-error)
            "header value")
        (ok (typep (open-with :get "https://h.test/" (list (cons "x a" "1")))
                   'http-protocol-error)
            "header name")
        (ok (typep (open-with :get (%crlf "https://h.test/a" "b") '()) 'http-protocol-error)
            "path")
        (ok (typep (open-with "G T" "https://h.test/" '()) 'http-protocol-error)
            "method")
        (ok (not (typep (open-with :get "https://h.test/" (list (cons "x-a" "1"))) 'error))
            "an ordinary request opens a stream"))))
