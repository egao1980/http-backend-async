(in-package #:http-backend-async/tests)

;;; Proxy wire form (dexador#202): CONNECT, Proxy-Authorization, absolute-form.

(deftest connect-request-octets
  (let ((req (build-connect-request-octets "example.com" 443)))
    (let ((text (babel:octets-to-string req :encoding :utf-8)))
      (ok (search "CONNECT example.com:443 HTTP/1.1" text))
      (ok (search "Host: example.com:443" text))
      (ok (not (search "Proxy-Authorization" text)))))
  (let* ((auth (proxy-authorization-value "u" "p"))
         (req (build-connect-request-octets "example.com" 443
                                            :proxy-authorization auth))
         (text (babel:octets-to-string req :encoding :utf-8)))
    (ok (search "Proxy-Authorization: Basic " text))
    (ok (string= auth (proxy-authorization-value "u" "p")))))

(deftest connect-framing-ignores-default-encoding
  (let* ((babel:*default-character-encoding* :utf-16le)
         (request (build-connect-request-octets "example.com" 443))
         (end (length request)))
    (ok (equalp #(13 10 13 10) (subseq request (- end 4))))
    (ok (not (find 0 request)))))

(deftest connect-response-ok
  (let ((ok (babel:string-to-octets
             (format nil "HTTP/1.1 200 Connection Established~C~C~C~C"
                     #\Return #\Newline #\Return #\Newline)))
        (fail (babel:string-to-octets
               (format nil "HTTP/1.1 407 Proxy Auth Required~C~C~C~C"
                       #\Return #\Newline #\Return #\Newline)))
        (partial (babel:string-to-octets "HTTP/1.1 200 OK")))
    (ok (connect-response-ok-p ok))
    (ok (not (connect-response-ok-p fail)))
    (ok (not (connect-response-ok-p partial)))))

(deftest proxy-authorization-basic
  (ok (null (proxy-authorization-value nil nil)))
  (ok (null (proxy-authorization-value "" "x")))
  (let ((v (proxy-authorization-value "alice" "s3cret")))
    (ok (string= "Basic " (subseq v 0 6)))
    (ok (string= v (authorization-header-value '(:basic "alice" "s3cret"))))))

(defvar *proxy-test-saw-auth* nil)

(defun %proxy-auth-handler (method path headers body)
  (declare (ignore method body))
  (when (assoc "proxy-authorization" headers :test #'string-equal)
    (setf *proxy-test-saw-auth* t))
  (%default-handler "GET" path headers nil))

(deftest http-proxy-absolute-form-and-auth
  "Cleartext via HTTP proxy: absolute-form + Proxy-Authorization (dexador)."
  (setf *proxy-test-saw-auth* nil
        *fixture-last-request-target* nil)
  (let ((*http-fixture-handler* #'%proxy-auth-handler)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (let* ((proxy (format nil "http://user:secret@127.0.0.1:~A" *fixture-port*))
               (url (fixture-url "/ok"))
               (client (make-http-client hb :proxy proxy :pool nil))
               (res (await (get-async url :client client) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "ok") (response-body res)))
          (ok *proxy-test-saw-auth*)
          (ok (and *fixture-last-request-target*
                   (>= (length *fixture-last-request-target*) 7)
                   (string-equal "http://" *fixture-last-request-target* :end2 7)))
          (ok (search "/ok" *fixture-last-request-target*)))))))

(defun %apply-env-bindings (bindings)
  "Apply BINDINGS = ((name value)…). VALUE NIL unsets.
Unset before set so Windows case-insensitive env (http_proxy/HTTP_PROXY)
does not wipe a just-set value when both casings appear."
  (dolist (b bindings)
    (destructuring-bind (name value) b
      (unless value
        (process-protocol:unset-environment-variable name))))
  (dolist (b bindings)
    (destructuring-bind (name value) b
      (when value
        (setf (process-protocol:environment-variable name) value)))))

(defun %call-with-env (bindings thunk)
  (let ((saved (mapcar (lambda (b)
                         (list (first b) (process-protocol:environment-variable (first b))))
                       bindings)))
    (unwind-protect
         (progn
           (%apply-env-bindings bindings)
           (funcall thunk))
      (%apply-env-bindings saved))))

(deftest http-proxy-from-env-system-automatic
  "SYSTEM path: live HTTP_PROXY (env > registry) → absolute-form via async."
  (setf *fixture-last-request-target* nil)
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (%call-with-env
         `(("http_proxy" ,(format nil "http://127.0.0.1:~A" *fixture-port*))
           ("HTTP_PROXY" nil)
           ("https_proxy" nil) ("HTTPS_PROXY" nil)
           ("all_proxy" nil) ("ALL_PROXY" nil)
           ("no_proxy" nil) ("NO_PROXY" nil))
         (lambda ()
           (let* ((cfg (make-http-proxy-config :system nil
                                               :system-automatic-p t
                                               :proxy nil))
                  (client (make-http-client hb :proxy cfg :pool nil))
                  (res (await (get-async (fixture-url "/ok") :client client) :timeout 5.0)))
             (ok (= 200 (response-status res)))
             (ok (equalp (babel:string-to-octets "ok") (response-body res)))
             (ok (and *fixture-last-request-target*
                      (>= (length *fixture-last-request-target*) 7)
                      (string-equal "http://" *fixture-last-request-target*
                                    :end2 7))))))))))
