;;;; HTTP/2 preference + (optional) live ALPN negotiation.

(in-package #:http-backend-async/tests)

(deftest http2-cleartext-forced-signals
  (testing "forced :http/2 on http:// is not available (no h2c yet)"
    (with-async-test (eb el backend)
      (declare (ignore eb el))
      (let* ((client (make-http-client backend :http-version :http/2))
             (req (make-http-request :url "http://example.test/"
                                     :http-version :http/2)))
        ;; Fail before TCP when cleartext + forced :http/2 (no h2c yet).
        (ok (signals (send backend client req)
                     'http-version-not-available))))))

(deftest http2-alpn-helpers
  (ok (equal '("h2" "http/1.1") (alpn-protocols-for-version :auto)))
  (ok (eq :http/2 (http-version-from-alpn "h2")))
  (ok (equal '(:http/1.1 :http/2)
             (backend-http-versions (make-async-backend)))))

(deftest alpn-offer-without-http2
  "GHCR picks h2 when offered; without a loadable http2 :AUTO must offer only
   http/1.1 (cl-repo 0.27.5 publishes failed with \"http2 system not loadable\")."
  (let ((http-backend-async::*http2-loaded* :unavailable))
    (ok (equal '("http/1.1") (http-backend-async::alpn-offer :auto)))
    (ok (equal '("h2" "http/1.1") (http-backend-async::alpn-offer :http/2)))
    (ok (equal '("http/1.1") (http-backend-async::alpn-offer :http/1.1)))
    (ok (null (http-backend-async::ensure-http2)) "a failed load is not retried"))
  (when (http-backend-async::ensure-http2)
    (ok (equal '("h2" "http/1.1") (http-backend-async::alpn-offer :auto)))))

(deftest http2-client-package-alone-is-not-loaded
  "http2/server creates the HTTP2/CLIENT package (shared package file) without
   loading the client: ENSURE-HTTP2 must still load http2/client (ws-parity#8)."
  (let ((pkg (make-package (symbol-name (gensym "FAKE-HTTP2-CLIENT-")) :use nil)))
    (unwind-protect
         (progn
           (ok (not (http-backend-async::%http2-client-loaded-p pkg))
               "package with no CLIENT-STREAM symbol")
           (intern "CLIENT-STREAM" pkg)
           (ok (not (http-backend-async::%http2-client-loaded-p pkg))
               "CLIENT-STREAM symbol but no class"))
      (delete-package pkg)))
  (ok (not (http-backend-async::%http2-client-loaded-p
            (symbol-name (gensym "NO-SUCH-PACKAGE-"))))))

(deftest http2-streaming-hooks-feed-data
  (let* ((s (make-instance 'async-h2-stream-hooks))
         (got nil))
    (setf (http-backend-async:h2-stream-on-data s)
          (lambda (data start end)
            (setf got (subseq data start end))))
    (http-backend-async::%h2-streaming-apply-data s #(10 20 30 40) 1 3)
    (ok (equalp #(20 30) got))
    (ok (zerop (http-backend-async:h2-stream-pending-window s)))))

(deftest http2-streaming-hooks-hold-window
  (let ((s (make-instance 'async-h2-stream-hooks)))
    (setf (http-backend-async:h2-stream-hold-window-p s) t)
    (http-backend-async::%h2-streaming-apply-data s #(1 2 3) 0 3)
    (ok (= 3 (http-backend-async:h2-stream-pending-window s)))
    (http-backend-async:h2-stream-release-window s)
    (ok (zerop (http-backend-async:h2-stream-pending-window s)))
    (ok (not (http-backend-async:h2-stream-hold-window-p s)))))

(deftest http2-buf-append
  (let ((buf (make-array 0 :element-type '(unsigned-byte 8)
                         :adjustable t :fill-pointer 0)))
    (http-backend-async::h2-buf-append buf #(1 2 3 4) 1 4)
    (ok (equalp #(2 3 4) buf))))

(defun %count-preface (octets)
  (let ((needle (babel:string-to-octets "PRI * HTTP/2.0"))
        (count 0)
        (start 0))
    (loop for pos = (search needle octets :start2 start)
          while pos
          do (incf count)
             (setf start (+ pos (length needle))))
    count))

(deftest h2-second-stream-omits-connection-preface
  "A second H2-OPEN-REQUEST on the same session is a new stream, not a new
   connection. The client preface is written only when the session is created."
  (if (not (ensure-http2))
      (skip "http2/client not loadable")
      (let* ((pump (make-instance 'async-h2-pump-stream))
             (session (make-async-h2-session
                       pump
                       :stream-class 'http-backend-async::async-h2-streaming-client-stream))
             (uri (quri:uri "https://example.test/a")))
        (ok (http-backend-async::h2-session-idle-p session))
        (h2-open-request session :get uri nil)
        (let ((first (http-backend-async::h2-pump-take-out pump)))
          (ok (= 1 (%count-preface first))))
        ;; Stream 1 is still open: do not treat the session as reusable.
        (ok (not (http-backend-async::h2-session-idle-p session)))
        (ok (not (http-backend-async::h2-session-reusable-p session)))
        ;; Peer SETTINGS (empty) + HEADERS :status 200, END_STREAM, on stream 1.
        ;; Static-table index 8 is :status 200 (HPACK indexed, 0x88).
        (http-backend-async::h2-pump-feed-in
         pump
         #(0 0 0 4 0 0 0 0 0
           0 0 1 1 5 0 0 0 1
           #x88))
        (http-backend-async::h2-process-pending session)
        (ok (http-backend-async::h2-session-idle-p session))
        (h2-open-request session :get (quri:uri "https://example.test/b") nil)
        (let ((second (http-backend-async::h2-pump-take-out pump)))
          (ok (plusp (length second)))
          (ok (zerop (%count-preface second)))))))

(deftest h2-goaway-session-is-not-reusable
  "GOAWAY is not a queryable flag on the http2 connection. DO-GOAWAY records
   it, and a parse error while draining also refuses reuse."
  (if (not (ensure-http2))
      (skip "http2/client not loadable")
      (let* ((pump (make-instance 'async-h2-pump-stream))
             (session (make-async-h2-session pump)))
        ;; length=8 type=GOAWAY (0x07), the prefix seen as INVALID-VERSION
        ;; when an h1 writer was pointed at an h2 socket.
        (http-backend-async::h2-pump-feed-in
         pump
         #(0 0 8 7 0 0 0 0 0
           0 0 0 0
           0 0 0 0))
        (ok (not (http-backend-async::h2-session-reusable-p session)))
        (ok (http-backend-async::h2-connection-saw-goaway-p
             (http-backend-async::async-h2-session-connection session))))))

(deftest h2-open-request-streaming-body
  "HEADERS without END_STREAM, then DATA chunks."
  (if (not (ensure-http2))
      (skip "http2/client not loadable")
      (let* ((pump (make-instance 'async-h2-pump-stream))
             (session (make-async-h2-session pump))
             (uri (quri:uri "https://example.test/upload"))
             (stream (h2-open-request session :post uri
                                      '(("content-type" . "application/octet-stream"))
                                      :end-stream nil)))
        (ok stream)
        (h2-write-data session stream #(1 2 3) :end-stream nil)
        (h2-write-data session stream #(4) :end-stream t)
        (ok (plusp (length (http-backend-async::h2-pump-take-out pump)))))))

(deftest h2-whole-body-sends-content-length
  (flet ((cl (headers body end-stream)
           (cdr (assoc "content-length" (http-backend-async::%h2-body-headers headers body end-stream)
                       :test #'string-equal))))
    (ok (equal "3" (cl '(("content-type" . "x")) #(1 2 3) t)))
    (ok (equal "9" (cl '(("Content-Length" . "9")) #(1 2 3) t)) "the caller's value stays")
    (ok (null (cl '() #(1 2 3) nil)) "streaming: length unknown")
    (ok (null (cl '() nil t)))))

(deftest http2-live-want-stream
  "Live H2 :want-stream — gate with HTTP_ASYNC_H2_LIVE=1."
  (if (not (process-protocol:environment-variable "HTTP_ASYNC_H2_LIVE"))
      (skip "HTTP_ASYNC_H2_LIVE unset")
      (with-async-test (eb el backend)
        (declare (ignore backend))
        (multiple-value-bind (res octets)
            (%await-stream-promise
             (http:stream-async :get "https://www.cloudflare.com/"
                                :http-version :http/2
                                :timeout 20.0)
             eb el :timeout 25.0)
          (ok (member (response-http-version res) '(:http/1.1 :http/2) :test #'eq))
          (ok (streamp (response-body res)))
          (ok (plusp (length octets)))))))

(deftest http2-live-sequential-same-client
  "Two h2 GETs on one client/pool: the second must not replay HTTP/1.1 on a
   pooled ALPN=h2 socket (INVALID-VERSION on GOAWAY). HTTP_ASYNC_H2_LIVE=1."
  (if (not (process-protocol:environment-variable "HTTP_ASYNC_H2_LIVE"))
      (skip "HTTP_ASYNC_H2_LIVE unset")
      (with-async-test (eb el backend)
        (let ((client (make-http-client backend :http-version :http/2 :verify t)))
          (dotimes (i 2)
            (let ((res (%await-promise
                        (http:get-async "https://www.cloudflare.com/"
                                        :client client :timeout 20.0)
                        eb el :timeout 25.0)))
              (ok (eq :http/2 (response-http-version res))
                  (format nil "request ~D over h2" (1+ i)))
              (ok (<= 200 (response-status res) 399))))))))

(deftest http2-live-concurrent-requests-multiplex
  "Concurrent h2 GETs on one client share a pooled connection, at most
   *H2-MAX-STREAMS-PER-CONNECTION* streams each. HTTP_ASYNC_H2_LIVE=1."
  (if (not (process-protocol:environment-variable "HTTP_ASYNC_H2_LIVE"))
      (skip "HTTP_ASYNC_H2_LIVE unset")
      (with-async-test (eb el backend)
        (let* ((url "https://www.cloudflare.com/")
               (*h2-max-streams-per-connection* 4)
               (client (make-http-client backend :http-version :http/2 :verify t))
               (pool (http-protocol::effective-connection-pool client))
               ;; pinned to the test's loop (#105)
               (key (h2-pool-key (loop-pool-key
                                  (pool-key "https" "www.cloudflare.com" 443) el)))
               (before *h2-mux-count*)
               ;; http2 < 2.1.2 cannot report the peer's limit: one stream each.
               (cap (if (find-symbol "GET-PEER-MAX-CONCURRENT-STREAMS" :http2/core) 4 1)))
          (pool-clear pool)
          ;; Warm-up: the peer's SETTINGS are known and the mux sits in the pool.
          (%await-promise (http:get-async url :client client :timeout 20.0)
                          eb el :timeout 25.0)
          (ok (= 1 (- *h2-mux-count* before)) "warm-up dialed once")
          (let ((responses (%await-promise
                            (blackbird:all
                             (loop repeat 6
                                   collect (http:get-async url :client client
                                                               :timeout 20.0)))
                            eb el :timeout 40.0))
                (muxes (loop for m = (pool-acquire pool key)
                             while m collect m)))
            (ok (= 6 (length responses)))
            (ok (every (lambda (r) (and (eq :http/2 (response-http-version r))
                                        (<= 200 (response-status r) 399)))
                       responses))
            (when (= cap 4)
              (ok (<= (- *h2-mux-count* before) 3)
                  "6 requests at 4 streams per connection: no connection per request")
              (ok (member 4 (mapcar #'h2-mux-peak-streams muxes))
                  "the pooled connection carried 4 streams at once"))
            (ok (every (lambda (m) (<= (h2-mux-peak-streams m) cap)) muxes)
                "never above the stream cap")
            (dolist (m muxes) (pool-discard pool m)))))))

#+ (or)
(deftest http2-live-nghttp2
  "Live: requires network. Enable with HTTP_ASYNC_H2_LIVE."
  (when (process-protocol:environment-variable "HTTP_ASYNC_H2_LIVE")
    (with-async-test (eb el backend)
      (declare (ignore eb el))
      (let* ((client (make-http-client backend :http-version :http/2
                                               :verify t))
             (req (make-http-request :url "https://www.cloudflare.com/"
                                     :http-version :auto
                                     :timeout 20.0))
             (res (send backend client req)))
        (ok (member (response-http-version res) '(:http/1.1 :http/2) :test #'eq))
        (ok (<= 200 (response-status res) 399))))))

(deftest h2-condition-message-names-the-inner-error
  "DECOMPRESSION-FAILED says what broke inside the header block (CI once showed
   only the wrapper; the cause was HEADER-STRING-TOO-LONG)."
  (ensure-http2)
  (let ((c (make-condition (find-symbol "DECOMPRESSION-FAILED" :http2/core)
                           :internal-error (make-condition 'simple-error
                                                           :format-control "boom"))))
    (ok (equal "HTTP/2 decompression-failed: boom"
               (http-backend-async::%h2-condition-message c)))))
