(in-package #:http-backend-async/tests)

;;;; #191: a request's event-protocol cancel token. Canceling it aborts the
;;;; request in any phase, closes its connection and rejects with the reason.

(defun %canceled ()
  (make-condition 'event-protocol:event-canceled :message "no longer wanted"))

(defun %outcome (promise)
  "PROMISE's value or condition."
  (handler-case (await promise :timeout 5.0) (error (e) e)))

(deftest a-canceled-token-fails-before-connect
  (with-async-test (eb el hb)
    (declare (ignorable eb el))
    (ok (backend-supports-cancel-token-p hb))
    (with-fixture (fixture http-fixture)
      (declare (ignore fixture))
      (let ((token (event-protocol:make-cancel-token))
            (reason (%canceled)))
        (event-protocol:request-cancel token reason)
        (ok (eq reason (%outcome (get-async (fixture-url "/ok") :token token)))
            "rejected with the reason")
        (ok (zerop *fixture-accept-count*) "nothing connected")))))

(deftest canceling-mid-response-closes-the-connection
  (with-async-test (eb el hb)
    (dolist (deadline '(nil t))
      (testing (if deadline "a deadline" "an explicit cancel")
        (let ((*gate-origin-serve-args* (list :events 100 :gap 0.05 :gated nil)))
          (with-fixture (origin gate-origin)
            (let* ((pool (make-lru-connection-pool :max-size 8))
                   (client (make-http-client hb :pool pool))
                   (reason (%canceled))
                   (token (if deadline
                              (event-protocol:make-cancel-token :timeout 0.3 :backend eb :loop el)
                              (event-protocol:make-cancel-token)))
                   (promise (get-async (gate-origin-url origin) :client client :token token)))
              (unless deadline
                (sleep* eb el 0.3 :callback (lambda ()
                                              (event-protocol:request-cancel token reason))))
              (let ((outcome (%outcome promise)))
                (ok (if deadline
                        (typep outcome 'event-protocol:event-timeout)
                        (eq outcome reason))
                    (format nil "~S" outcome)))
              (ok (plusp (length (gate-origin-sent origin))) "the body had begun")
              (ok (%wait-until (lambda () (gate-origin-write-failed-at origin)) 5)
                  "the origin saw the connection close")
              (ok (zerop (http-backend-async::lru-pool-count pool)) "not pooled"))))))))

(deftest canceling-ends-a-streamed-body
  (with-no-bound-loop (hb)
    (let ((*gate-origin-serve-args* (list :events 100 :gap 0.05 :gated nil)))
      (with-fixture (origin gate-origin)
        (let* ((token (event-protocol:make-cancel-token))
               (reason (%canceled))
               (res (send hb (make-http-client hb :timeout '(:connect 5 :read 5))
                          (make-http-request :method :get :url (gate-origin-url origin)
                                             :want-stream t :token token)))
               (body (body-stream res)))
          (ok (equal "data: e0" (%read-lf-line body)))
          (event-protocol:request-cancel token reason)
          (ok (eq reason (handler-case (loop while (%read-lf-line body)) (error (e) e)))
              "the reader gets the reason")
          (ignore-errors (close (response-body res)))
          (ok (%wait-until (lambda () (gate-origin-write-failed-at origin)) 5)
              "the origin saw the connection close"))))))

(deftest canceling-a-blocking-send-from-another-thread
  (with-no-bound-loop (hb)
    (let ((*gate-origin-serve-args* (list :events 100 :gap 0.05 :gated nil)))
      (with-fixture (origin gate-origin)
        (let* ((client (make-http-client hb :io-loop :own :max-in-flight 1))
               (token (event-protocol:make-cancel-token))
               (reason (%canceled))
               (outcomes
                 (%run-threads
                  3 (lambda (i)
                      ;; 0 cancels; of 1 and 2 one runs, one waits for the slot
                      (if (zerop i)
                          (progn (sleep 0.4) (event-protocol:request-cancel token reason) reason)
                          (handler-case
                              (send hb client (make-http-request
                                               :method :get :url (gate-origin-url origin)
                                               :token token))
                            (error (e) e)))))))
          (ok (every (lambda (o) (eq o reason)) outcomes) (format nil "~S" outcomes))
          (ok (%wait-until (lambda () (zerop (io-group-in-flight (client-io-group client)))) 3)
              "the slot is back")
          (close-http-client client))))))

(deftest a-token-canceled-after-the-response-changes-nothing
  (let ((*http-fixture-keep-alive* t))
    (with-async-test (eb el hb)
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (let* ((pool (make-lru-connection-pool :max-size 8))
               (client (make-http-client hb :pool pool))
               (token (event-protocol:make-cancel-token)))
          (ok (= 200 (response-status (%outcome (get-async (fixture-url "/ok")
                                                           :client client :token token)))))
          (event-protocol:request-cancel token (%canceled))
          (ok (= 200 (response-status (%outcome (get-async (fixture-url "/ok") :client client))))
              "the next request")
          (ok (= 1 *fixture-accept-count*) "on the same pooled connection")
          (drop-loop-connections pool el))))))

(deftest canceling-an-h2-request-resets-its-stream-only
  (with-async-test (eb el hb)
    (with-fixture (url h2-drip-origin)
      (let* ((pool (make-lru-connection-pool :max-size 8))
             (client (make-http-client hb :verify nil :pool pool))
             (token (event-protocol:make-cancel-token))
             (reason (%canceled))
             (promise (get-async url :client client :token token :accept-encoding nil)))
        (sleep* eb el 1 :callback (lambda () (event-protocol:request-cancel token reason)))
        (ok (eq reason (%outcome promise)))
        (ok (= 1 (http-backend-async::lru-pool-count pool)) "the connection serves other streams")
        (drop-loop-connections pool el)))))
