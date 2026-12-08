(in-package #:http-backend-async/tests)

;;; #108: an ASYNC-IO-GROUP of several I/O threads (a loop group).
;;; Helpers: shared-loop-bench.lisp.

(defun %group-workers (group)
  (slot-value group 'http-backend-async::workers))

(defun %workers-used (group)
  "How many workers of GROUP have run a request."
  (count-if (lambda (w) (plusp (http-backend-async::io-worker-served w)))
            (%group-workers group)))

(defmacro unless-ccl (&body body)
  "BODY, or a skip on CCL: several I/O loops deadlock there (#113)."
  #+ccl (progn body `(skip "CCL: one I/O thread (#113)"))
  #-ccl `(progn ,@body))

(defun %hammer (hb client origin threads per-thread &optional (path "/ok"))
  "THREADS x PER-THREAD blocking GETs through CLIENT. → the number answered
   ok, seconds taken."
  (let* ((start (get-internal-real-time))
         (results (%run-threads
                   threads (lambda (i)
                             (declare (ignore i))
                             (loop repeat per-thread
                                   count (%ok-text-p
                                          (send hb client
                                                (make-http-request
                                                 :method :get
                                                 :url (%mt-url origin path)))))))))
    (values (reduce #'+ (remove-if-not #'integerp results))
            (max 1d-6 (%elapsed-since start)))))

(deftest io-threads-option
  (with-no-bound-loop (hb)
    (let ((c (make-http-client hb :io-threads 3)))
      (unwind-protect
           (progn
             (ok (client-io-group c) ":io-threads implies :io-loop :own")
             (ok (= 3 (io-group-io-threads (client-io-group c)))))
        (close-async-client c)))
    (let ((c (make-http-client hb :io-loop :own)))
      (unwind-protect
           (ok (= (default-io-threads) (io-group-io-threads (client-io-group c))))
        (close-async-client c)))
    (ok (signals (make-http-client hb :io-threads 0) 'type-error))
    (ok (<= 1 (default-io-threads) 4) (format nil "~D" (default-io-threads)))))

(deftest one-caller-uses-one-io-thread
  "Sequential requests stay on the first worker: one thread, one loop, one
   connection. The other threads never start."
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (let* ((threads-before (length (%io-threads)))
             (client (make-http-client hb :io-threads 4 :timeout 10)))
        (unwind-protect
             (progn
               (ok (= 20 (%hammer hb client origin 1 20)))
               (ok (= 1 (io-group-loops-created (client-io-group client))))
               (ok (= (1+ threads-before) (length (%io-threads))) "one I/O thread")
               (ok (= 1 (mt-accepts origin))
                   (format nil "~D accepts" (mt-accepts origin))))
          (close-async-client client))))))

(deftest concurrent-callers-spread-over-workers
  "8 threads through a group of 4: every worker runs requests, each keeps
   its own keep-alive connections (accepts well below requests)."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (let* ((client (make-http-client hb :io-threads 4 :timeout 10))
             (group (client-io-group client)))
        (unwind-protect
             (progn
               (ok (= 400 (%hammer hb client origin 8 50 "/ok?ms=2")))
               (ok (= 4 (io-group-loops-created group))
                   (format nil "loops: ~D" (io-group-loops-created group)))
               (ok (= 4 (%workers-used group))
                   (format nil "workers used: ~D" (%workers-used group)))
               (ok (<= (mt-accepts origin) 16)
                   (format nil "~D accepts for 400 requests" (mt-accepts origin)))
               (ok (zerop (io-group-in-flight group))))
          (close-async-client client)))))))

(defun %spin (n)
  (let ((x 0))
    (declare (fixnum x))
    (dotimes (i n x)
      (setf x (logand #xFFFFFF (+ x (* i 7)))))))

(defun %cpu-speedup (&optional (threads 4) (n 20000000))
  "How much faster THREADS threads spin than one, now: THREADS on an idle
   machine with that many cores, less when other jobs share it."
  (flet ((timed (k)
           (let ((start (get-internal-real-time))
                 (ths (loop repeat k
                            collect (bt:make-thread (lambda () (%spin n))
                                                    :name "spin"))))
             (dolist (th ths) (%join th 60))
             (max 1d-6 (%elapsed-since start)))))
    (let ((one (timed 1)) (many (timed threads)))
      (/ (* threads one) many))))

(deftest group-throughput-beats-one-io-thread
  "8 caller threads: a group of 4 I/O threads runs more requests/s than a
   group of 1 (#108). Relative: the median of 7 back-to-back pairs (CI machines are noisy),
   and only when 4 threads can run at once now."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
     (let (speedup)
      (cond
        ((equal "self-hosted" (uiop:getenv "RUNNER_ENVIRONMENT"))
         ;; Other jobs share that Mac: the ratio swung 0.73-1.03 on main and
         ;; on unrelated PRs (#116). Hosted runners still run it.
         (skip "shared self-hosted runner: a throughput ratio is noise there (#116)"))
        ((< (setf speedup (%cpu-speedup)) 3)
          (skip (format nil "4 threads spin only ~,1Fx faster than 1: a busy machine" speedup)))
        (t
          (let ((c1 (make-http-client hb :io-threads 1 :timeout 10))
                (c4 (make-http-client hb :io-threads 4 :timeout 10))
                (one 0) (four 0) (ratios '()))
            (flet ((rate (client)
                     (multiple-value-bind (ok secs) (%hammer hb client origin 8 250)
                       (if (= ok 2000) (/ ok secs) 0))))
              (unwind-protect
                   (progn
                     (%hammer hb c1 origin 8 50) ; warm: connections
                     (%hammer hb c4 origin 8 50)
                     ;; Pairs back to back, judged by the median ratio: a
                     ;; load spike on a shared machine spoils a pair, not
                     ;; the verdict.
                     (dotimes (i 7)
                       (let ((a (rate c1)) (b (rate c4)))
                         (setf one (max one a) four (max four b))
                         (when (plusp a) (push (/ b a) ratios))))
                     (setf ratios (sort ratios #'<))
                     (let ((median (if ratios (nth (floor (length ratios) 2) ratios) 0)))
                       (format t "~&    group bench: 8 threads, 1 I/O thread ~,0F req/s, 4 I/O threads ~,0F req/s (best); median pair ratio ~,2F~%"
                               one four median)
                       (ok (plusp one))
                       (ok (> median 1.1)
                           (format nil "median 4-vs-1 ratio ~,2F over ~D pairs"
                                   median (length ratios)))))
                (close-async-client c1)
                (close-async-client c4)))))))))))

(deftest a-busy-loop-does-not-stall-the-group
  "Worker 0 is stuck in a callback for 2 s: a request placed on it waits,
   but one sent meanwhile from another thread runs on worker 1 at once. With
   one I/O thread it would wait the 2 s too."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (let* ((client (make-http-client hb :io-threads 2 :timeout 10))
             (group (client-io-group client))
             (w0 (svref (%group-workers group) 0))
             (stuck nil)
             (fast-ms nil))
        (unwind-protect
             (progn
               (ok (%ok-text-p (send hb client (make-http-request
                                                :method :get
                                                :url (%mt-url origin "/ok")))))
               (http-backend-async::%worker-submit w0 (lambda () (sleep 2)))
               (setf stuck (%spawn (lambda ()
                                     (send hb client (make-http-request
                                                      :method :get
                                                      :url (%mt-url origin "/ok"))))))
               (ok (%wait-until (lambda () (= 1 (io-group-in-flight group))) 2)
                   "one request waits on worker 0")
               (let ((start (get-internal-real-time)))
                 (ok (%ok-text-p (send hb client (make-http-request
                                                  :method :get
                                                  :url (%mt-url origin "/ok")))))
                 (setf fast-ms (round (* 1000 (%elapsed-since start)))))
               (ok (< fast-ms 1000) (format nil "the second request took ~D ms" fast-ms))
               (ok (%ok-text-p (%join stuck 10)) "the stuck one ends after the stall"))
          (close-async-client client)))))))

(deftest limits-are-group-wide
  "60 threads at once on 4 workers: the per-host and the total limit bound
   the whole group, not each worker."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (let* ((client (make-http-client hb :io-threads 4 :timeout 30
                                          :max-in-flight-per-host 8))
             (group (client-io-group client))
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
               (ok (> (%workers-used group) 1) "the burst used several workers")
               (ok (<= (io-group-peak-in-flight group) 8)
                   (format nil "peak in flight ~D" (io-group-peak-in-flight group)))
               (ok (<= (mt-peak origin) 8)
                   (format nil "origin saw ~D at once" (mt-peak origin))))
          (close-async-client client)))
      (let* ((client (make-http-client hb :io-threads 4 :timeout 30
                                          :max-in-flight 5))
             (group (client-io-group client))
             (results (%run-threads
                       60 (lambda (i)
                            (declare (ignore i))
                            (send hb client (make-http-request
                                             :method :get
                                             :url (%mt-url origin "/ok?ms=20")))))))
        (unwind-protect
             (progn
               (ok (every #'%ok-text-p results))
               (ok (<= (io-group-peak-in-flight group) 5)
                   (format nil "peak in flight ~D" (io-group-peak-in-flight group))))
          (close-async-client client)))))))

(deftest close-fails-requests-on-every-worker
  "6 hanging requests on a group of 3: CLOSE-ASYNC-CLIENT fails them all with
   HTTP-CLIENT-CLOSED-ERROR at once and ends every I/O thread."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (let* ((threads-before (length (%io-threads)))
             (client (make-http-client hb :io-threads 3 :timeout 30))
             (group (client-io-group client))
             (callers (loop repeat 6
                            collect (%spawn
                                     (lambda ()
                                       (handler-case
                                           (send hb client (make-http-request
                                                            :method :get
                                                            :url (%mt-url origin "/hang")))
                                         (error (e) e))))))
             (started nil)
             (results nil))
        (ok (%wait-until (lambda () (= 6 (io-group-in-flight group))) 5) "6 in flight")
        (ok (= 3 (%workers-used group)) "on all 3 workers")
        (ok (= (+ 3 threads-before) (length (%io-threads))) "3 I/O threads")
        (setf started (get-internal-real-time))
        (close-async-client client)
        (setf results (mapcar (lambda (th) (%join th 10)) callers))
        (ok (every (lambda (r) (typep r 'http-client-closed-error)) results)
            (format nil "~S" results))
        (ok (< (%elapsed-since started) 5) "they failed at once")
        (ok (%wait-until (lambda () (= threads-before (length (%io-threads)))) 5)
            "every I/O thread ended"))))))

(deftest shutdown-stops-every-worker
  "SHUTDOWN-IO-GROUPS ends all threads of a shared group of several."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (shutdown-io-groups)
      (let ((threads-before (length (%io-threads))))
        (let ((old *io-threads*))
          ;; global: the shared group is made on a caller thread
          (setf *io-threads* 3)
          (unwind-protect
               (ok (= 24 (%hammer hb (make-http-client hb :timeout 10) origin 6 4
                                  "/ok?ms=20")))
            (setf *io-threads* old)))
        (ok (> (length (%io-threads)) (1+ threads-before)) "several I/O threads ran")
        (ok (= 3 (io-group-io-threads (client-io-group (make-http-client hb)))))
        (shutdown-io-groups)
        (ok (%wait-until (lambda () (= threads-before (length (%io-threads)))) 5)
            "every I/O thread ended"))))))

(deftest loop-group-bench
  "Prints requests/s for 8 caller threads by group size (the data behind
   DEFAULT-IO-THREADS). Asserts only that every request succeeded."
  (unless-ccl
  (with-no-bound-loop (hb)
    (with-mt-origin (origin)
      (dolist (n '(1 2 4 8))
        (let ((client (make-http-client hb :io-threads n :timeout 10)))
          (unwind-protect
               (progn
                 (%hammer hb client origin 8 50)
                 (let ((best 0) (all-ok t))
                   (dotimes (i 3)
                     (multiple-value-bind (ok secs) (%hammer hb client origin 8 250)
                       (unless (= ok 2000) (setf all-ok nil))
                       (setf best (max best (/ ok secs)))))
                   (format t "~&    group bench: 8 threads, ~D I/O thread~:P: ~,0F req/s (best of 3)~%"
                           n best)
                   (ok all-ok)))
            (close-async-client client))))))))

(deftest io-loop-error-prints
  "Its report read an unexported HTTP-PROTOCOL reader under the wrong
   package: printing one signalled UNDEFINED-FUNCTION."
  (ok (string= "the client's I/O thread ended"
               (princ-to-string (make-condition 'io-loop-error))))
  (ok (search "boom" (princ-to-string
                      (make-condition 'io-loop-error
                                      :cause (make-condition 'simple-error
                                                             :format-control "boom"))))))
