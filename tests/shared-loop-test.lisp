(in-package #:http-backend-async/tests)

;;; #105: blocking requests from many threads share one I/O loop per client.
;;; Helpers: shared-loop-bench.lisp.

;;; ---------------------------------------------------------------------------

(deftest many-threads-share-one-loop-and-its-connections
  "8 threads x 25 blocking requests through ONE client of one I/O thread:
   one loop made, the connections reused (accepts well below requests)."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((client (make-http-client hb :io-threads 1 :timeout 10))
             (loops-before *loops-made*)
             (results (%run-threads
                       8 (lambda (i)
                           (declare (ignore i))
                           (loop repeat 25
                                 collect (send hb client
                                               (make-http-request
                                                :method :get
                                                :url (%mt-url origin "/ok"))))))))
        (unwind-protect
             (progn
               (ok (every #'listp results) (format nil "no thread failed: ~S"
                                                   (remove-if #'listp results)))
               (ok (every (lambda (rs) (and (listp rs) (every #'%ok-text-p rs))) results)
                   "200 requests all answered ok")
               (ok (= 200 (mt-requests origin)))
               (ok (= 1 (- *loops-made* loops-before))
                   (format nil "loops made: ~D" (- *loops-made* loops-before)))
               (ok (= 1 (io-group-loops-created (client-io-group client))))
               (ok (<= (mt-accepts origin) 16)
                   (format nil "~D accepts for 200 requests" (mt-accepts origin)))
               (ok (zerop (io-group-in-flight (client-io-group client)))))
          (close-async-client client))))))

(deftest fresh-clients-share-the-process-loop
  "HTTP:REQUEST makes a client per call: they all run on the shared group,
   so at most one loop per I/O thread of that group is made for 40 requests
   from 4 threads."
  (with-no-bound-loop (hb)
    hb                                  ; HTTP:REQUEST takes *HTTP-BACKEND*
    (with-fixture (origin mt-origin)
      (let* ((loops-before *loops-made*)
             (results (%run-threads
                       4 (lambda (i)
                           (declare (ignore i))
                           (loop repeat 10
                                 collect (http:request :get (%mt-url origin "/ok")
                                                       :timeout 10))))))
        (ok (every (lambda (rs) (and (listp rs) (every #'%ok-text-p rs))) results))
        (ok (<= (- *loops-made* loops-before)
                (io-group-io-threads (client-io-group (make-http-client hb))))
            (format nil "loops made: ~D" (- *loops-made* loops-before)))
        (ok (< (mt-accepts origin) 40)
            (format nil "~D accepts for 40 requests" (mt-accepts origin)))))))

(deftest streaming-from-several-threads
  "4 threads stream at once; the I/O loop feeds every body, no pump thread."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((client (make-http-client hb :io-loop :own :timeout '(:connect 5 :read 5)))
             (results
               (%run-threads
                4 (lambda (i)
                    (declare (ignore i))
                    (let* ((res (send hb client
                                      (make-http-request
                                       :method :get :want-stream t
                                       :url (%mt-url origin "/stream?n=5&gap=60"))))
                           (s (response-body res)))
                      (unwind-protect
                           (loop for line = (%read-lf-line s)
                                 while line collect line)
                        (close s)))))))
        (unwind-protect
             (progn
               (ok (every (lambda (lines)
                            (equal lines '("data: 0" "data: 1" "data: 2" "data: 3" "data: 4")))
                          results)
                   (format nil "~S" results))
               (ok (null (%pump-threads)) "no pump thread")
               (ok (%wait-until (lambda ()
                                  (zerop (io-group-in-flight (client-io-group client))))
                                2)
                   "every slot back"))
          (close-async-client client))))))

(deftest timeouts-and-cancel-while-others-run
  "A request that times out and one whose caller is interrupted end alone;
   requests from other threads carry on on the same loop."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((client (make-http-client hb :io-loop :own))
             (timed-out nil)
             (canceled nil)
             (others nil)
             (hang-thread nil))
        (unwind-protect
             (let ((threads
                     (list
                      (%spawn
                       (lambda ()
                         (setf timed-out
                               (handler-case
                                   (send hb client (make-http-request
                                                    :method :get :timeout 1
                                                    :url (%mt-url origin "/hang")))
                                 (http-timeout-error (e) e)))))
                      (setf hang-thread
                            (%spawn
                             (lambda ()
                               (setf canceled
                                     (catch 'cancel
                                       (send hb client (make-http-request
                                                        :method :get
                                                        :timeout '(:connect 5)
                                                        :url (%mt-url origin "/hang"))))))))
                      (%spawn
                       (lambda ()
                         (setf others
                               (loop repeat 20
                                     collect (handler-case
                                                 (send hb client
                                                       (make-http-request
                                                        :method :get :timeout 5
                                                        :url (%mt-url origin "/ok?ms=20")))
                                               (error (e) e)))))))))
               (sleep 0.5)
               (stack-concurrency:interrupt-thread hang-thread (lambda () (throw 'cancel :canceled)))
               (dolist (th threads) (%join th 30))
               (ok (typep timed-out 'http-timeout-error) (format nil "~S" timed-out))
               (ok (eq :canceled canceled))
               (ok (and (= 20 (length others)) (every #'%ok-text-p others))
                   (format nil "~S" (remove-if #'%ok-text-p others)))
               (ok (%wait-until (lambda ()
                                  (zerop (io-group-in-flight (client-io-group client))))
                                3)
                   "the timed-out and the canceled request gave their slots back"))
          (close-async-client client))))))

(deftest close-with-requests-in-flight
  "CLOSE-ASYNC-CLIENT fails the requests still running with
   HTTP-CLIENT-CLOSED-ERROR, ends the I/O thread; later sends fail the same."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((threads-before (length (%io-threads)))
             (client (make-http-client hb :io-threads 1 :timeout 30))
             (started (get-internal-real-time))
             (results nil))
        (let ((callers (loop repeat 3
                             collect (%spawn
                                      (lambda ()
                                        (handler-case
                                            (send hb client (make-http-request
                                                             :method :get
                                                             :url (%mt-url origin "/hang")))
                                          (error (e) e)))))))
          (sleep 0.5)
          (ok (= (1+ threads-before) (length (%io-threads))) "one I/O thread")
          (close-async-client client)
          (setf results (mapcar (lambda (th) (%join th 10)) callers)))
        (ok (every (lambda (r) (typep r 'http-client-closed-error)) results)
            (format nil "~S" results))
        (ok (< (%elapsed-since started) 5) "they failed at once")
        (ok (%wait-until (lambda () (= threads-before (length (%io-threads)))) 3)
            "the I/O thread ended")
        (ok (signals (send hb client (make-http-request :method :get
                                                        :url (%mt-url origin "/ok")))
                     'http-client-closed-error))))))

;;; #192: the protocol's CLOSE-HTTP-CLIENT, and so HTTP:WITH-CLIENT.
(deftest close-http-client-closes-its-own-io-loop
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (flet ((request () (make-http-request :method :get :url (%mt-url origin "/ok"))))
        (let ((client (make-http-client hb :io-loop :own)))
          (ok (= 200 (response-status (send hb client (request)))))
          (ok (eq client (close-http-client client)))
          (ok (signals (send hb client (request)) 'http-client-closed-error))
          (ok (eq client (close-http-client client)) "twice"))
        (let ((shared (make-http-client hb)))
          (close-http-client shared)
          (ok (= 200 (response-status (send hb shared (request))))
              "a client on the shared group closes nothing"))))))

(deftest burst-is-paced-by-the-in-flight-limit
  "60 threads at once: at most *MAX-IN-FLIGHT-PER-HOST* requests reach the
   origin together; every one succeeds."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((client (make-http-client hb :io-loop :own :timeout 30
                                          :max-in-flight-per-host 8))
             (results (%run-threads
                       60 (lambda (i)
                            (declare (ignore i))
                            (send hb client (make-http-request
                                             :method :get
                                             :url (%mt-url origin "/ok?ms=50")))))))
        (unwind-protect
             (progn
               (ok (every #'%ok-text-p results)
                   (format nil "~S" (remove-if #'%ok-text-p results)))
               (ok (<= (io-group-peak-in-flight (client-io-group client)) 8)
                   (format nil "peak in flight ~D"
                           (io-group-peak-in-flight (client-io-group client))))
               (ok (<= (mt-peak origin) 8)
                   (format nil "origin saw ~D at once" (mt-peak origin))))
          (close-async-client client))))))

(deftest default-in-flight-limits
  (ok (eql 64 *max-in-flight*))
  (ok (eql 16 *max-in-flight-per-host*)))

(deftest pooled-connections-stay-on-their-loop
  "A connection pooled from one loop is never handed to another: the key
   carries the loop. Closing a loop drops its entries."
  (let* ((pool (make-lru-connection-pool :max-size 8))
         (base (pool-key "http" "example.com" 80))
         (loop-a (cons :loop :a))
         (loop-b (cons :loop :b))
         (a (make-instance 'h1-pool-stub :socket nil))
         (b (make-instance 'h1-pool-stub :socket nil)))
    (ok (string/= (loop-pool-key base loop-a) (loop-pool-key base loop-b)))
    (ok (string= (loop-pool-key base loop-a) (loop-pool-key base loop-a)))
    (pool-release pool (loop-pool-key base loop-a) a)
    (pool-release pool (loop-pool-key base loop-b) b)
    (ok (eq b (pool-acquire pool (loop-pool-key base loop-b))))
    (ok (null (pool-acquire pool (loop-pool-key base loop-b))))
    (pool-release pool (loop-pool-key base loop-b) b)
    (pool-release pool (h2-pool-key (loop-pool-key base loop-a))
                  (make-instance 'h1-pool-stub :socket nil))
    (ok (= 2 (drop-loop-connections pool loop-a)))
    (ok (null (pool-acquire pool (loop-pool-key base loop-a))))
    (ok (eq b (pool-acquire pool (loop-pool-key base loop-b))))))

;;; #196: a closed loop's idle connections hold pool slots nobody can use.
(deftest a-closing-loop-leaves-nothing-in-the-pool
  (let ((*http-fixture-keep-alive* t))
    (with-fixture (origin http-fixture)
      (with-async-test (eb el hb)
        (let* ((pool (make-lru-connection-pool :max-size 8))
               (client (make-http-client hb :pool pool :timeout '(:connect 5 :read 5))))
          (flet ((get-stats (want-stream)
                   (send hb client (make-http-request :method :get :url (fixture-url "/bytes/64")
                                                      :want-stream want-stream)))
                 (idle () (http-backend-async::lru-pool-count pool)))
            (testing "a loop the caller owns: DROP-LOOP-CONNECTIONS"
              (get-stats nil)
              (ok (= 1 (idle)) "one idle connection")
              (ok (= 0 (drop-loop-connections pool (cons :another :loop))) "another loop's: none")
              (ok (= 1 (idle)))
              (ok (= 1 (drop-loop-connections pool el)))
              (ok (= 0 (idle)))
              (ok (= 0 (drop-loop-connections pool el)) "again: none left")
              (ok (= 200 (response-status (get-stats nil))) "the loop still serves")
              (drop-loop-connections pool el))
            (testing "a loop made for one streamed SEND: dropped as it closes"
              (let ((body (response-body (get-stats t))))
                (loop while (%read-lf-line body))
                (close body))
              (ok (%wait-until (lambda () (null (%pump-threads))) 5) "the pump ended")
              (ok (= 0 (idle)))))
          (event-protocol:close-event-loop eb el))))))

(deftest blocking-send-on-the-io-thread-is-refused
  "A blocking SEND from a callback on the I/O loop would wait on itself."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((client (make-http-client hb :io-loop :own :timeout 5))
             (group (progn (send hb client (make-http-request
                                            :method :get :url (%mt-url origin "/ok")))
                      (client-io-group client)))
             (worker (aref (slot-value group 'http-backend-async::workers) 0))
             (lock (stack-concurrency:make-lock)) (cv (stack-concurrency:make-condition-variable))
             (result :none))
        (unwind-protect
             (progn
               (http-backend-async::%worker-submit
                worker
                (lambda ()
                  (let ((r (handler-case
                               (send hb client (make-http-request
                                                :method :get :url (%mt-url origin "/ok")))
                             (http-error (e) e))))
                    (stack-concurrency:with-lock (lock) (setf result r) (stack-concurrency:condition-notify cv)))))
               (stack-concurrency:with-lock (lock)
                 (loop while (eq result :none)
                       do (stack-concurrency:condition-wait cv lock :timeout 5)))
               (ok (typep result 'http-error) (format nil "~S" result)))
          (close-async-client client))))))


(define-condition io-test-fatal (serious-condition) ()
  (:documentation "Not an ERROR: the event backend's callback guard lets it
   through, so it ends the I/O thread."))

(deftest a-dead-io-thread-fails-its-requests-and-restarts
  "A condition that escapes the loop ends the I/O thread: the request on it
   fails with IO-LOOP-ERROR at once (no hang), the next one starts a new
   thread and loop."
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((client (make-http-client hb :io-loop :own :timeout 30))
             (group (client-io-group client))
             (worker (aref (slot-value group 'http-backend-async::workers) 0))
             (start (get-internal-real-time))
             (caller (%spawn (lambda ()
                               (handler-case
                                   (send hb client (make-http-request
                                                    :method :get
                                                    :url (%mt-url origin "/hang")))
                                 (error (e) e))))))
        (unwind-protect
             (progn
               (%wait-until (lambda () (= 1 (io-group-in-flight group))) 3)
               (http-backend-async::%worker-submit
                worker (lambda () (error 'io-test-fatal)))
               (let ((r (%join caller 10)))
                 (ok (typep r 'io-loop-error) (format nil "~S" r))
                 (ok (typep (and (typep r 'io-loop-error) (io-loop-error-cause r))
                            'io-test-fatal)))
               (ok (< (%elapsed-since start) 5) "failed at once")
               (ok (zerop (io-group-in-flight group)) "its slot is back")
               (ok (%ok-text-p (send hb client (make-http-request
                                                :method :get
                                                :url (%mt-url origin "/ok")))))
               (ok (= 2 (io-group-loops-created group)) "a new loop"))
          (close-async-client client))))))
