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

(deftest h2c-is-never-guessed
  (with-async-test (eb el hb)
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (ok (eq :http/1.1 (response-http-version (%outcome (get-async (fixture-url "/ok")))))
          ":auto on http:// stays HTTP/1.1")
      (ok (typep (%outcome (get-async (fixture-url "/ok") :http-version :http/2)) 'http-error)
          "an HTTP/1.1-only origin fails the forced request"))))
