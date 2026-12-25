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
