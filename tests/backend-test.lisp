(in-package #:http-backend-async/tests)

;;; --- requests-shaped local fixture (httpbin paths) ---

(deftest test-http-200-ok-get
  "requests: TestRequests.test_HTTP_200_OK_GET_ALTERNATIVE (local fixture)."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (get-async (fixture-url "/ok")) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "ok") (response-body res))))))))

(deftest test-decompress-gzip
  "requests: TestRequests.test_decompress_gzip — body decodes after CE gzip."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let* ((res (await (get-async (fixture-url "/gzip") :accept-encoding '(:gzip)) :timeout 5.0))
               (text (%body-text res)))
          (ok (= 200 (response-status res)))
          ;; Our policy: strip CE after decode (stricter than stock requests headers).
          (ok (null (response-header res :content-encoding)))
          (ok (search "gzipped" text :test #'char-equal))
          ;; requests asserts r.content.decode("ascii") succeeds
          (ok (every (lambda (c) (< (char-code c) 128)) text)))))))

(deftest test-decompress-deflate
  "urllib3 test_decode_deflate / httpbin /deflate."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let* ((res (await (get-async (fixture-url "/deflate") :accept-encoding '(:deflate)) :timeout 5.0))
               (text (%body-text res)))
          (ok (= 200 (response-status res)))
          (ok (null (response-header res :content-encoding)))
          (ok (search "deflated" text :test #'char-equal)))))))

(deftest test-content-encoding-case-insensitive
  "urllib3 test_decode_deflate_case_insensitve — CE token case."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let* ((res (await (get-async (fixture-url "/gzip-case") :accept-encoding '(:gzip)) :timeout 5.0))
               (text (%body-text res)))
          (ok (= 200 (response-status res)))
          (ok (search "gzipped" text :test #'char-equal)))))))

(deftest test-post-echo
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let* ((payload (babel:string-to-octets "ping"))
               (res (await (post-async (fixture-url "/echo") :content payload) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp payload (response-body res))))))))

(deftest test-post-form-data-urlencoded
  "http-protocol 0.2 :form-data → urlencoded body on the wire."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (post-async (fixture-url "/echo")
                                      :form-data '(("q" . "hi there") ("n" . "1"))) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "q=hi+there&n=1")
                      (response-body res))))))))

(deftest test-post-typed-data-text
  "http-protocol 0.2 :data + :data-type :text."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (post-async (fixture-url "/echo")
                                      :data "hello" :data-type :text) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "hello") (response-body res))))))))

(deftest test-response-data-with-deserializer
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (get-async (fixture-url "/json")) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (with-data-deserializer (:json (lambda (octets)
                                           (babel:octets-to-string octets
                                                                   :encoding :utf-8)))
            (ok (search "ok"
                        (response-data res :json)
                        :test #'char-equal))))))))

(deftest test-cancel-in-flight
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (let* ((url (fixture-url "/ok"))
               (client (make-http-client hb))
               (req (make-http-request :method :get :url url))
               (canceled nil)
               (handle
                 (send-async
                  hb client req
                  :callback (lambda (r) (declare (ignore r)))
                  :error-callback
                  (lambda (c)
                    (when (typep c 'http-canceled)
                      (setf canceled t))
                    (stop eb el)))))
          (cancel-request hb handle)
          (defer eb el (lambda () (stop eb el)))
          (event-protocol:run eb el :stop-when-idle t)
          (ok (async-request-canceled-p handle))
          (ok (null canceled)))))))

(deftest test-session-cookie-jar
  "requests Session: Set-Cookie persisted and sent on next request."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (http:with-client (client)
          (let ((res1 (await (get-async (fixture-url "/cookies/set") :client client) :timeout 5.0)))
            (ok (= 200 (response-status res1)))
            (ok (= 1 (length (response-cookies res1))))
            (ok (plusp (length (cl-cookie:cookie-jar-cookies
                                (http-client-cookie-jar client))))))
          ;; Fresh event loop for second hop (fixture still up).
          (let* ((eb2 (%make-event-backend))
                 (el2 (make-event-loop eb2)))
            (with-event-backend (eb2)
              (with-event-loop-var (el2)
                (let* ((res2 (await (get-async (fixture-url "/cookies") :client client) :timeout 5.0))
                       (text (%body-text res2)))
                  (ok (= 200 (response-status res2)))
                  (ok (search "session=abc" text)))))))))))

(deftest test-redirect-follow
  "requests: follow 302 → final 200; history has the redirect hop."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (get-async (fixture-url "/redirect/1")) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "ok") (response-body res)))
          (ok (= 1 (length (response-history res))))
          (ok (= 302 (response-status (first (response-history res))))))))))

(defun %one-shot-server (body)
  "Listener on 127.0.0.1 that answers one request with 200 BODY. → (values port thread)."
  (let* ((server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t :element-type '(unsigned-byte 8)))
         (port (usocket:get-local-port server))
         (thread (stack-concurrency:make-thread
                  (lambda ()
                    (unwind-protect
                         (let* ((client (usocket:socket-accept server :element-type '(unsigned-byte 8)))
                                (stream (usocket:socket-stream client)))
                           (unwind-protect
                                (progn
                                  ;; read the request head
                                  (loop with tail = 0
                                        for b = (read-byte stream nil nil)
                                        while b
                                        do (setf tail (logand #xffffffff (logior (ash tail 8) b)))
                                        until (= tail #x0d0a0d0a))
                                  (write-sequence
                                   (babel:string-to-octets
                                    (format nil "HTTP/1.1 200 OK~C~CContent-Length: ~D~C~CConnection: close~C~C~C~C~A"
                                            #\Return #\Newline (length body) #\Return #\Newline
                                            #\Return #\Newline #\Return #\Newline body))
                                   stream)
                                  (finish-output stream))
                             (usocket:socket-close client)))
                      (usocket:socket-close server)))
                  :name "one-shot origin")))
    (values port thread)))

(deftest test-redirect-to-another-origin
  "A redirect to another host:port dials that origin, not the first one."
  (multiple-value-bind (other-port thread) (%one-shot-server "other")
    (let ((*http-fixture-handler* nil)
          (*http-fixture-keep-alive* nil))
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (with-async-test (eb el hb)
          (declare (ignore hb))
          (let ((res (await (get-async (fixture-url (format nil "/absolute/~D/x" other-port))) :timeout 5.0)))
            (ok (= 200 (response-status res)))
            (ok (equalp (babel:string-to-octets "other") (response-body res)))
            (ok (= 1 (length (response-history res))))))))
    (stack-concurrency:join-thread thread)))

(deftest test-redirect-chain
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (get-async (fixture-url "/redirect/2")) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (= 2 (length (response-history res)))))))))

(deftest test-redirect-max-zero
  "max-redirects 0 → return 302, empty history."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (get-async (fixture-url "/redirect/1") :max-redirects 0) :timeout 5.0)))
          (ok (= 302 (response-status res)))
          (ok (null (response-history res))))))))

(deftest test-redirect-exceeded
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (ok (signals
             (await (get-async (fixture-url "/redirect/2") :max-redirects 1) :timeout 5.0)
             'http-redirect-error))))))

(deftest test-redirect-set-cookie
  "Set-Cookie on redirect hop is sent to the final URL."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (http:with-client (client)
          (let* ((res (await (get-async (fixture-url "/redirect/set-cookie")
                                        :client client) :timeout 5.0))
                 (text (%body-text res)))
            (ok (= 200 (response-status res)))
            (ok (search "redir=1" text))))))))

(deftest test-redirect-absolute
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let* ((url (fixture-url (format nil "/absolute/~A/ok" *fixture-port*)))
               (res (await (get-async url) :timeout 5.0)))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "ok") (response-body res))))))))

(deftest test-want-stream-body
  "cl-stack#71: async :want-stream delivers a readable Gray stream (not a vector)."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (multiple-value-bind (res octets)
            (%await-stream-promise
             (http:stream-async :get (fixture-url "/bytes/64"))
             eb el)
          (ok (= 200 (response-status res)))
          (ok (streamp (response-body res)))
          (ok (= 64 (length octets)))
          (ok (equalp (loop for i below 64 collect (mod i 256))
                      (coerce octets 'list))))))))

(deftest test-async-body-queue-bounded
  "cl-stack#71: cooperative producer keeps peak buffered octets O(limit), not O(body)."
  (let* ((limit 1024)
         (chunk 256)
         (body-size (* 40 1024))
         (peak 0)
         (s (http-backend-async::make-async-body-input-stream :limit limit))
         (producer
           (stack-concurrency:make-thread
            (lambda ()
              (loop with pos = 0
                    while (< pos body-size)
                    do (loop while (http-backend-async::async-body-full-p s)
                             do (sleep 0.0005))
                       (let* ((n (min chunk (- body-size pos)))
                              (piece (make-array n :element-type '(unsigned-byte 8)
                                                   :initial-element 7)))
                         (http-backend-async::async-body-feed s piece)
                         (stack-concurrency:with-lock ((http-backend-async::async-body-lock s))
                           (setf peak (max peak (http-backend-async::async-body-buffered s))))
                         (incf pos n)))
              (http-backend-async::async-body-eof s))
            :name "async-body-producer")))
    (let ((buf (make-array 128 :element-type '(unsigned-byte 8)))
          (got 0))
      (loop for n = (read-sequence buf s)
            while (plusp n)
            do (incf got n)
               (sleep 0.0002))
      (stack-concurrency:join-thread producer)
      (ok (= body-size got))
      ;; One in-flight chunk may land after FULL-P was false → limit+chunk.
      (ok (<= peak (+ limit chunk)))
      (ok (< peak body-size)))))

(deftest test-want-stream-gzip
  "cl-stack#71: streamed response + CE decode via Gray wrap."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (multiple-value-bind (res octets)
            (%await-stream-promise
             (http:stream-async :get (fixture-url "/gzip")
                                :accept-encoding '(:gzip))
             eb el)
          (ok (= 200 (response-status res)))
          (ok (streamp (response-body res)))
          (ok (null (response-header res :content-encoding)))
          (let ((text (babel:octets-to-string octets :encoding :utf-8 :errorp nil)))
            (ok (search "gzipped" text :test #'char-equal))))))))

(deftest test-want-stream-redirect
  "want-stream follows redirect; final body is a stream."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (multiple-value-bind (res octets)
            (%await-stream-promise
             (http:stream-async :get (fixture-url "/redirect/1"))
             eb el)
          (ok (= 200 (response-status res)))
          (ok (streamp (response-body res)))
          (ok (equalp (babel:string-to-octets "ok") octets))
          (ok (= 1 (length (response-history res)))))))))

(deftest test-sync-send-awaits-async
  "Blocking SEND on async-backend runs the event loop to completion."
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* nil))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore eb el))
        (let* ((client (make-http-client hb :timeout (make-http-timeout :total 5)))
               (res (send hb client (make-http-request :method :get
                                                       :url (fixture-url "/ok")))))
          (ok (= 200 (response-status res)))
          (ok (equalp (babel:string-to-octets "ok") (response-body res))))))))

;;; --- responses without a body (RFC 9110 §6.4.1, §9.3.2) ---

(defun %head-handler (method path headers body)
  "HEAD /blob → the headers a GET would get (a gzip body of 1234 octets), no body.
   /no-content → 204 with a stale Content-Length."
  (declare (ignore headers body))
  (cond ((string= path "/no-content")
         (values 204 '(("content-length" . "10"))))
        ((string-equal method "HEAD")
         (values 200 '(("content-length" . "1234") ("content-encoding" . "gzip")
                       ("docker-content-digest" . "sha256:00"))))
        (t (values 200 '(("content-type" . "text/plain")) (babel:string-to-octets "ok")))))

(deftest-parametrize head-response-ends-with-its-headers
    ((keep-alive)
     (nil)
     ;; a kept-alive connection: waiting for 1234 body octets hung until the
     ;; timeout (every cl-repo blob push on 0.27.5-0.27.6)
     (t))
  (let ((*http-fixture-handler* #'%head-handler)
        (*http-fixture-keep-alive* keep-alive))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore hb))
        (let ((res (await (head-async (fixture-url "/blob")) :timeout 3.0)))
          (ok (= 200 (response-status res)))
          (ok (zerop (length (response-body res))) "no body, nothing decoded")
          (ok (equal "sha256:00" (response-header res :docker-content-digest))))
        (let ((res (await (get-async (fixture-url "/no-content")) :timeout 3.0)))
          (ok (= 204 (response-status res))))
        (when keep-alive
          (let ((res (await (get-async (fixture-url "/ok")) :timeout 3.0)))
            (ok (equalp (babel:string-to-octets "ok") (response-body res))
                "the connection is reusable after a HEAD")))))))

;;; --- blocking SEND releases the event loop it made ---

(defun %open-fd-count ()
  "Open descriptors of this process, or NIL where there is no fd directory."
  (let ((dir (find-if #'uiop:directory-exists-p '("/proc/self/fd/" "/dev/fd/"))))
    (when dir
      (length (uiop:directory* (merge-pathnames "*" dir))))))

(deftest-parametrize sync-send-closes-its-event-loop
    ((keep-alive)
     (nil)
     (t))
  ;; With no loop bound, each SEND makes one from *EVENT-BACKEND-MAKER*. An
  ;; unclosed libuv loop keeps a kqueue/epoll descriptor: cl-repo held ~1900
  ;; descriptors after 39 pulls and SBCL serve-event (FD_SETSIZE) refused the
  ;; next pipe.
  (let ((*http-fixture-handler* nil)
        (*http-fixture-keep-alive* keep-alive))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (with-async-test (eb el hb)
        (declare (ignore eb el))
        (let ((event-protocol:*event-backend* nil)
              (event-protocol:*event-loop* nil)
              (client (make-http-client hb :timeout (make-http-timeout :total 5))))
          (flet ((get-ok ()
                   (send hb client (make-http-request :method :get
                                                      :url (fixture-url "/ok")))))
            (get-ok)
            (let ((before (%open-fd-count)))
              (dotimes (i 100)
                (let ((res (get-ok)))
                  (unless (= 200 (response-status res))
                    (fail "a send failed"))))
              (let ((after (%open-fd-count)))
                (if before
                    (ok (<= after (+ before 8))
                        (format nil "descriptors ~D -> ~D over 100 sends" before after))
                    (skip "no fd directory on this platform"))))))))))

(deftest test-make-async-backend-never-touches-asdf
  "#52, #120: br and zstd load with the system, so MAKE-ASYNC-BACKEND never
   calls ASDF (no recursive OPERATE inside a consumer's test-op)."
  (let ((deps (asdf:system-depends-on (asdf:find-system "http-backend-async"))))
    (dolist (name '("http-encoding-brotli" "http-encoding-zstd"))
      (ok (find name deps :test #'equal
                          :key (lambda (d) (if (consp d) (second d) d)))
          (format nil "~A is a dependency" name))
      (ok (asdf:component-loaded-p name) (format nil "~A loaded" name))))
  (let ((calls 0))
    #+sbcl (sb-int:encapsulate 'asdf:operate 'count-calls
                               (lambda (f &rest args) (incf calls) (apply f args)))
    (unwind-protect
         (dotimes (i 3)
           (ok (typep (http-backend-async::make-async-backend)
                      'http-backend-async::async-backend)))
      #+sbcl (sb-int:unencapsulate 'asdf:operate 'count-calls))
    (ok (zerop calls))))

;;; #65: a Lisp whose sockets have no OS descriptor (ABCL) cannot run this
;;; backend; MAKE-ASYNC-BACKEND says so, with a USE-VALUE restart.

(deftest make-async-backend-checks-the-implementation
  #-abcl
  (ok (socket-fd-supported-p) "this Lisp gives sockets an fd")
  #+abcl
  (ok (not (socket-fd-supported-p)))
  (let ((http-backend-async::*socket-fd-readers* '(("NO-SUCH-PACKAGE-65" "SOCKET-FD")))
        (http-backend-async::*socket-fd-holders* '()))
    (ok (not (socket-fd-supported-p)))
    (ok (signals (make-async-backend) 'unsupported-implementation))
    (let ((c (handler-case (make-async-backend) (error (e) e))))
      (ok (typep c 'unsupported-operation))
      (ok (eq :register-io (unsupported-operation-operation c)))
      (ok (equal (lisp-implementation-type) (unsupported-implementation-implementation c)))
      (ok (search (lisp-implementation-type) (princ-to-string c))))
    (ok (eq :fallback
            (handler-bind ((unsupported-implementation
                             (lambda (c) (use-value :fallback c))))
              (make-async-backend)))
        "USE-VALUE returns the caller's value")))

;;; #166: a Lisp whose descriptor must be held (Miser) acquires it once per
;;; socket in SOCKET-FD and releases it after CLOSE-SOCKET has closed.

(defvar *held-fd-log* '())

(defun %test-acquire-fd (impl)
  (declare (ignore impl))
  (push :acquire *held-fd-log*)
  4242)

(defun %test-release-fd (impl)
  (declare (ignore impl))
  (push :release *held-fd-log*)
  nil)

(deftest socket-fd-holds-the-descriptor-until-close
  (let ((http-backend-async::*socket-fd-readers* '())
        (http-backend-async::*socket-fd-holders*
          '(("HTTP-BACKEND-ASYNC/TESTS" "%TEST-ACQUIRE-FD" "%TEST-RELEASE-FD")))
        (*held-fd-log* '())
        (usock (usocket:socket-listen "127.0.0.1" 0 :reuse-address t)))
    (ok (socket-fd-supported-p) "a holder makes the Lisp supported")
    (ok (eql 4242 (http-backend-async::socket-fd usock)))
    (ok (eql 4242 (http-backend-async::socket-fd usock)) "the held one again")
    (ok (equal '(:acquire) *held-fd-log*) "acquired once")
    (http-backend-async::close-socket usock)
    (ok (equal '(:release :acquire) *held-fd-log*) "released at close")
    (http-backend-async::close-socket usock)
    (ok (equal '(:release :acquire) *held-fd-log*) "released only once")))
