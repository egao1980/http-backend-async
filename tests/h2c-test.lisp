(in-package #:http-backend-async/tests)

;;;; #190: HTTP/2 over cleartext with prior knowledge (h2c, RFC 9113 §3.3),
;;;; against http2's own server without TLS.

(http2/server:define-exact-handler "/http-backend-async/h2c-echo"
    (lambda (connection stream)
      ;; 200 with the request body, or 200,000 octets for an empty one
      (let* ((sent (babel:string-to-octets (http2/server:http-stream-to-string stream)))
             (body (if (plusp (length sent))
                       sent
                       (make-array 200000 :element-type '(unsigned-byte 8) :initial-element 7))))
        (http2/core:send-headers stream '((:status "200")
                                          ("content-type" "application/octet-stream")))
        (loop for start from 0 below (length body) by 16000
              for end = (min (length body) (+ start 16000))
              do (http2/core:write-data-frame stream (subseq body start end)
                                              :end-stream (= end (length body))))
        (http2/core:flush-http2-data connection))))

(deffixture h2c-origin ()
  "An HTTP/2 origin without TLS on a loopback port; yields its base URL."
  (let ((server nil) (url nil))
    (multiple-value-setq (server url)
                         (http2/server:start 0 :dispatcher 'http2/server:detached-threaded-dispatcher
                                               :host "127.0.0.1"))
    (yield (format nil "http://127.0.0.1:~D/http-backend-async" (puri:uri-port url)))
    (ignore-errors (http2/server:stop server))))

(deftest h2c-round-trips-on-one-pooled-connection
  (with-async-test (eb el hb)
    (with-fixture (base h2c-origin)
      (let* ((pool (make-lru-connection-pool :max-size 8))
             (client (make-http-client hb :http-version :http/2 :pool pool))
             (url (concatenate 'string base "/h2c-echo"))
             (before *h2-mux-count*)
             (get (%outcome (get-async url :client client :accept-encoding nil)))
             (post (%outcome (request-async :post url :client client :accept-encoding nil
                                            ;; the server keeps the body of a text request only
                                            :headers '(("content-type" . "text/plain; charset=utf-8"))
                                            :content "over cleartext"))))
        (ok (eq :http/2 (response-http-version get)))
        (ok (= 200 (response-status get)))
        (ok (= 200000 (length (response-body get))) "a body past the first window")
        (ok (equal "over cleartext" (babel:octets-to-string (response-body post))))
        (ok (= 1 (- *h2-mux-count* before)) "one connection")
        (let ((many (%outcome (blackbird:all
                               (loop repeat 5 collect (get-async url :client client
                                                                     :accept-encoding nil))))))
          (ok (and (listp many)
                   (every (lambda (r) (= 200000 (length (response-body r)))) many))
              "concurrent requests"))
        (drop-loop-connections pool el)))))

(deftest h2c-blocking-send-streams-the-body
  (with-no-bound-loop (hb)
    (with-fixture (base h2c-origin)
      (let ((client (make-http-client hb :http-version :http/2 :io-loop :own)))
        (unwind-protect
             (let* ((res (send hb client (make-http-request
                                          :method :get :want-stream t
                                          :url (concatenate 'string base "/h2c-echo"))))
                    (body (body-stream res))
                    (buffer (make-array 4096 :element-type '(unsigned-byte 8))))
               (ok (eq :http/2 (response-http-version res)))
               (ok (= 200000 (loop for n = (read-sequence buffer body)
                                   sum n while (= n 4096)))))
          (close-http-client client))))))

(deftest a-stale-h2-connection-is-replaced
  "#201: the origin restarts while its connection sits in the pool."
  (with-async-test (eb el hb)
    (let* ((pool (make-lru-connection-pool :max-size 8))
           (client (make-http-client hb :http-version :http/2 :pool pool))
           (servers '())
           (port 0))
      (flet ((start-origin ()
               (multiple-value-bind (server url)
                   (http2/server:start port :dispatcher 'http2/server:detached-threaded-dispatcher
                                            :host "127.0.0.1")
                 (push server servers)
                 (setf port (puri:uri-port url))))
             (stop-origin ()
               (ignore-errors (http2/server:stop (pop servers)))
               ;; the loop runs on: the closing server is seen or not, both must work
               (await (event-protocol/promises:sleep-promise el 0.5) :timeout 5.0))
             (request (method)
               (%outcome (request-async method
                                        (format nil "http://127.0.0.1:~D/http-backend-async/h2c-echo" port)
                                        :client client :accept-encoding nil))))
        (unwind-protect
             (progn
               (start-origin)
               (ok (= 200 (response-status (request :get))))
               (stop-origin)
               (start-origin)
               (let ((again (request :get)))
                 (ok (and (typep again 'http-response) (= 200 (response-status again)))
                     (format nil "a GET is sent again: ~A" again)))
               (stop-origin)
               (start-origin)
               (ok (typep (request :post) 'http-connection-error) "a POST is not"))
          (loop while servers do (ignore-errors (http2/server:stop (pop servers))))
          (drop-loop-connections pool el))))))

(defun %relay (from to)
  (ignore-errors
    (loop for octet = (read-byte from nil nil)
          while octet
          do (write-byte octet to)
             (unless (listen from) (force-output to))))
  (ignore-errors (close to)))

(defun %serve-socks5 (client)
  "One SOCKS5 tunnel. The success reply shares its packet with the first half of
   an empty SETTINGS frame, as when the origin speaks first."
  (flet ((take (n) (loop repeat n collect (read-byte client)))
         (put (&rest octets)
           (write-sequence (coerce octets '(vector (unsigned-byte 8))) client)
           (force-output client)))
    (take 3)
    (put 5 0)
    (let* ((request (take 10))
           (origin (usocket:socket-stream
                    (usocket:socket-connect "127.0.0.1"
                                            (+ (* 256 (nth 8 request)) (nth 9 request))
                                            :element-type '(unsigned-byte 8)))))
      (put 5 0 0 1 0 0 0 0 0 0   0 0 0 4)
      (sleep 0.2)
      (put 0 0 0 0 0)
      (let ((up (stack-concurrency:make-thread (lambda () (%relay client origin))
                                               :name "socks-up")))
        (%relay origin client)
        (%join-or-destroy up)))))

(defun %cold-outcomes (loop client url count)
  "Send COUNT requests to URL at once. → what each ended with: a response or an
error. AWAIT-TIMEOUT when one of them never ends."
  (let ((outcomes '()))
    (multiple-value-bind (all-ended resolve) (event-protocol/promises:make-promise :loop loop)
      (loop repeat count
            do (event-protocol/promises:on-settled
                (get-async url :client client :accept-encoding nil)
                (lambda (state result)
                  (push (if (eq state :resolved) (first result) result) outcomes)
                  (when (= count (length outcomes))
                    (funcall resolve t)))))
      (await all-ended :timeout 20.0))
    outcomes))

(deffixture socks5-proxy ()
  "A SOCKS5 proxy for one tunnel; yields its URL."
  (let* ((server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t
                                                      :element-type '(unsigned-byte 8)))
         (thread (stack-concurrency:make-thread
                  (lambda ()
                    (ignore-errors
                      (let ((c (usocket:socket-accept server :element-type '(unsigned-byte 8))))
                        (unwind-protect (%serve-socks5 (usocket:socket-stream c))
                          (ignore-errors (usocket:socket-close c))))))
                  :name "socks5-proxy")))
    (yield (format nil "socks5://127.0.0.1:~D" (usocket:get-local-port server)))
    (ignore-errors (usocket:socket-close server))
    (%join-or-destroy thread)))

(deftest h2c-through-a-socks5-proxy
  (with-async-test (eb el hb)
    (with-fixture (base h2c-origin)
      (with-fixture (proxy socks5-proxy)
        (let* ((pool (make-lru-connection-pool :max-size 8))
               (res (%outcome (get-async (concatenate 'string base "/h2c-echo")
                                         :client (make-http-client hb :http-version :http/2
                                                                      :proxy proxy :pool pool)
                                         :accept-encoding nil))))
          (ok (typep res 'http-response) (format nil "~A" res))
          (ok (eq :http/2 (response-http-version res)))
          (ok (= 200000 (length (response-body res))))
          (drop-loop-connections pool el))))))

(deftest h2c-is-never-guessed
  (with-async-test (eb el hb)
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (ok (eq :http/1.1 (response-http-version (%outcome (get-async (fixture-url "/ok")))))
          ":auto on http:// stays HTTP/1.1")
      (ok (typep (%outcome (get-async (fixture-url "/ok") :http-version :http/2)) 'http-error)
          "an HTTP/1.1-only origin fails the forced request"))))

(deffixture resetting-origin ()
  "A listener that takes each connection and closes it with the client's first
octets unread: the client sees a reset, sometimes an EOF first. Yields its port."
  (let* ((server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t :backlog 128
                                                      :element-type '(unsigned-byte 8)))
         (thread (stack-concurrency:make-thread
                  (lambda ()
                    (ignore-errors
                      (loop
                        (let ((c (usocket:socket-accept server :element-type '(unsigned-byte 8))))
                          (ignore-errors (usocket:wait-for-input c :timeout 5 :ready-only t))
                          (ignore-errors (usocket:socket-close c))))))
                  :name "resetting-origin")))
    (yield (usocket:get-local-port server))
    (ignore-errors (usocket:socket-close server))
    (%join-or-destroy thread)))

(deftest cold-requests-end-when-connecting-fails
  "#206: requests sent at once, each on a new connection that fails while it is
set up. Every one ends with an error; none waits for ever."
  (with-async-test (eb el hb)
    (flet ((check (scheme port rounds what)
             (let ((outcomes
                     (loop repeat rounds
                           append (let* ((pool (make-lru-connection-pool :max-size 8))
                                         (client (make-http-client hb :http-version :http/2
                                                                      :pool pool)))
                                    (unwind-protect
                                         (%cold-outcomes el client
                                                         (format nil "~A://127.0.0.1:~D/" scheme port)
                                                         8)
                                      (drop-loop-connections pool el))))))
               (ok (and (= (* 8 rounds) (length outcomes))
                        (every (lambda (outcome) (typep outcome 'http-error)) outcomes))
                   (format nil "~A, ~A" scheme what)))))
      (with-fixture (port resetting-origin)
        (check "http" port 20 "reset")
        (check "https" port 20 "reset during the handshake"))
      (let* ((closed (usocket:socket-listen "127.0.0.1" 0))
             (port (usocket:get-local-port closed)))
        (usocket:socket-close closed)
        (check "http" port 2 "refused")
        (check "https" port 2 "refused")))))
