(in-package #:http-backend-async/tests)

;;; #178: a kept-alive request to a loopback server that answers at once
;;; takes well under a millisecond on macOS and Linux; on Windows it took
;;; 33 ms or more. The diagnostics name where the time goes.

(defun %ms-since (t0)
  (/ (- (get-internal-real-time) t0) (/ internal-time-units-per-second 1000.0)))

(defun %median (xs)
  (let ((v (sort (coerce xs 'vector) #'<)))
    (aref v (floor (length v) 2))))

(defun %timed (n fn)
  "Milliseconds of N calls of FN, the first two (warm-up) dropped."
  (nthcdr 2 (loop repeat (+ n 2)
                  collect (let ((t0 (get-internal-real-time)))
                            (funcall fn)
                            (%ms-since t0)))))

(defmacro %with-keep-alive-origin (() &body body)
  `(let ((http-protocol:*default-connection-pool* nil)
         (*http-fixture-handler* #'%no-keep-alive-header-handler)
         (*http-fixture-keep-alive* t))
     (with-fixture (fixture http-fixture)
       (declare (ignore fixture))
       ,@body)))

(defun %drain-streamed-get (url client)
  (let ((r (http:get url :client client :want-stream t)))
    (with-open-stream (s (http-protocol:response-body r))
      (loop while (read-byte s nil)))))

(deftest loopback-request-latency
  "#178: blocking and async requests on a kept-alive loopback connection
   take a few milliseconds at most, also on Windows."
  (let (blocking post fresh streamed timed async sleep0 defer cl-sleep)
    (%with-keep-alive-origin ()
      (with-no-bound-loop (hb)
        (let ((client (make-http-client hb :pool (make-lru-connection-pool :max-size 4)))
              ;; as ui-backend-webview's tests make it (#178)
              (timed-client (make-http-client hb :pool (make-lru-connection-pool :max-size 4)
                                                 :cookie-jar (http-protocol:ensure-cookie-jar nil)
                                                 :max-redirects 0 :timeout 10)))
          (setf blocking (%timed 20 (lambda () (http:get (fixture-url "/x") :client client)))
                post (%timed 20 (lambda ()
                                  (http:post (fixture-url "/x") :client client :content "{}")))
                streamed (%timed 10 (lambda () (%drain-streamed-get (fixture-url "/x") client))))
          ;; the fixture serves one connection at a time: drop CLIENT's first
          (http-protocol:pool-clear (http-protocol:http-client-pool client))
          (setf timed (%timed 20 (lambda () (http:get (fixture-url "/x") :client timed-client)))))))
    ;; A new connection per request needs an origin that closes after each response.
    (let ((http-protocol:*default-connection-pool* nil)
          (*http-fixture-handler* #'%no-keep-alive-header-handler)
          (*http-fixture-keep-alive* nil))
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (with-no-bound-loop (hb)
          (let ((no-pool (make-http-client hb :pool nil)))
            (setf fresh (%timed 10 (lambda () (http:get (fixture-url "/x") :client no-pool))))))))
    (%with-keep-alive-origin ()
      (with-async-test (eb el hb)
        (let ((client (make-http-client hb :pool (make-lru-connection-pool :max-size 4))))
          (setf async (%timed 20 (lambda ()
                                   (await (get-async (fixture-url "/x") :client client)
                                          :timeout 5.0)))
                sleep0 (%timed 20 (lambda ()
                                    (await (event-protocol/promises:sleep-promise el 0)
                                           :timeout 5.0)))
                defer (%timed 20 (lambda ()
                                   (await (event-protocol/promises:defer-promise
                                              el (lambda () t))
                                          :timeout 5.0)))))))
    (setf cl-sleep (%timed 5 (lambda () (sleep 0.001))))
    (let ((report (format nil "median ms: blocking ~,2F, POST ~,2F, new connection ~,2F, want-stream ~,2F, cookies+timeout ~,2F, async ~,2F, sleep* 0 ~,2F, defer ~,2F, (sleep 0.001) ~,2F; cookies+timeout ~{~,1F~^ ~}"
                          (%median blocking) (%median post) (%median fresh) (%median streamed)
                          (%median timed) (%median async) (%median sleep0) (%median defer)
                          (%median cl-sleep) timed)))
      (ok (< (%median blocking) 10) report)
      (ok (< (%median post) 10) report)
      (ok (< (%median timed) 10) report)
      (ok (< (%median async) 10) report))))

;;; #219: the I/O thread's binding of the configuration took the loaded one with
;;; it, so every blocking request loaded the system's again (33 ms on Windows).
(deftest the-default-proxy-configuration-is-loaded-once
  (let ((http-protocol:*default-proxy-config* nil))
    (%with-keep-alive-origin ()
      (with-no-bound-loop (hb)
        (let ((client (make-http-client hb :pool (make-lru-connection-pool :max-size 4))))
          (http:get (fixture-url "/x") :client client)
          (let ((loaded http-protocol:*default-proxy-config*))
            (ok loaded "the first request leaves it to its caller")
            (http:get (fixture-url "/x") :client client)
            (ok (eq http-protocol:*default-proxy-config* loaded))))))))

(defclass %slow-pool (lru-connection-pool) ()
  (:documentation "An LRU pool that takes its time to take a connection back."))

(defmethod http-protocol:pool-release :before ((pool %slow-pool) key connection
                                               &key on-evict)
  (declare (ignore key connection on-evict))
  (sleep 0.2))

(deftest a-streamed-body-ends-after-its-connection-is-pooled
  "#211: who read a streamed body to its end finds the connection in the pool.
   The fixture serves one connection at a time: a second request on a new
   connection would wait for the first one's for ever."
  (%with-keep-alive-origin ()
    (with-no-bound-loop (hb)
      (let* ((pool (make-instance '%slow-pool :max-size 4))
             (client (make-http-client hb :pool pool :timeout 3)))
        (dotimes (i 2)
          (%drain-streamed-get (fixture-url "/x") client))
        (ok (= 200 (response-status (http:get (fixture-url "/x") :client client))))
        (ok (= 1 *fixture-accept-count*))
        (http-protocol:pool-clear pool)))))
