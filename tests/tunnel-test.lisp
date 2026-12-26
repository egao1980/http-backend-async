(in-package #:http-backend-async/tests)

;;;; The proxy handshakes as plain octets, no server (#182).

(defun %feed (handshake &rest octets)
  "The proxy answers OCTETS. → the step's result or its condition."
  (handler-case
      (http-backend-async::handshake-feed
       handshake (coerce octets '(vector (unsigned-byte 8))) (length octets))
    (http-error (e) e)))

(defun %output (handshake)
  (coerce (http-backend-async::handshake-output handshake) 'list))

(defun %failure-p (outcome text)
  (and (typep outcome 'http-connection-error)
       (search text (princ-to-string outcome))
       t))

(defun %socks5 (&rest keys)
  (apply #'http-backend-async::make-socks5-handshake "1.2.3.4" 80 keys))

(deftest socks5-handshake-without-auth
  (let ((h (%socks5)))
    (ok (equal '(5 1 0) (%output h)))
    (ok (eq :need-more (%feed h 5)) "half a reply")
    (ok (eq :send (%feed h 0)))
    (ok (equal '(5 1 0 1 1 2 3 4 0 80) (%output h)))
    (ok (eq :need-more (%feed h 5 0 0 1 9 9)))
    (ok (eq :done (%feed h 9 9 0 1 42 43)))
    (ok (equalp #(42 43) (http-backend-async::handshake-input h))
        "octets after the reply belong to the tunnel")))

(deftest socks5-handshake-with-a-password
  (let ((h (%socks5 :user "u" :password "pw")))
    (ok (equal '(5 2 0 2) (%output h)))
    (ok (eq :send (%feed h 5 2)))
    (ok (equal '(1 1 117 2 112 119) (%output h)))
    (ok (eq :send (%feed h 1 0)))
    (ok (eq :done (%feed h 5 0 0 1 0 0 0 0 0 0)))))

(deftest socks5-handshake-refusals
  (ok (%failure-p (%feed (%socks5) 4 0) "not SOCKS5"))
  (ok (%failure-p (%feed (%socks5) 5 255) "method 255 rejected"))
  (ok (%failure-p (%feed (%socks5) 5 2) "auth required"))
  (ok (%failure-p (%feed (%socks5)) "EOF on greet"))
  (let ((h (%socks5 :user "u" :password "pw")))
    (%feed h 5 2)
    (ok (%failure-p (%feed h 1 1) "auth failed")))
  (let ((h (%socks5)))
    (%feed h 5 0)
    (ok (%failure-p (%feed h 5 5 0 1 0 0 0 0 0 0) "status=5"))))

(defun %connect-feed (text &rest keys)
  (let ((h (apply #'http-backend-async::make-connect-handshake "example.com" 443 keys)))
    (values (apply #'%feed h (coerce (babel:string-to-octets
                                      (substitute #\Return #\_ text))
                                     'list))
            h)))

(deftest connect-handshake-replies
  (multiple-value-bind (outcome h) (%connect-feed (format nil "HTTP/1.1 200 OK_~%_~%"))
    (ok (eq :done outcome))
    (ok (search "CONNECT example.com:443 HTTP/1.1"
                (babel:octets-to-string (http-backend-async::handshake-output h)))))
  (ok (eq :need-more (%connect-feed (format nil "HTTP/1.1 200 OK_~%"))))
  (ok (%failure-p (%connect-feed (format nil "HTTP/1.1 407 No_~%_~%"))
                  "proxy CONNECT failed: HTTP/1.1 407 No"))
  (ok (%failure-p (%connect-feed "") "proxy CONNECT EOF"))
  (ok (typep (%connect-feed (make-string 100 :initial-element #\a) :max-reply-octets 64)
             'http-response-too-large)))
