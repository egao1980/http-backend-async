(in-package #:http-backend-async/tests)

;;; #105 helpers and the before/after bench: blocking requests from many
;;; threads. A thread-per-connection keep-alive origin, so concurrency is
;;; real. Uses only API older than #105, so it runs on either side.

(defvar *loops-made* 0
  "MAKE-EVENT-LOOP calls in this image (the :BEFORE method below).")

(defvar *loops-made-guard* (stack-concurrency:make-lock :name "loops-made"))

(defmethod make-event-loop :before ((backend event-protocol:event-backend) &key)
  (stack-concurrency:with-lock (*loops-made-guard*)
    (incf *loops-made*)))

(defstruct (mt-origin (:conc-name mt-))
  socket port thread
  (lock (stack-concurrency:make-lock :name "mt-origin"))
  (accepts 0) (requests 0) (active 0) (peak 0)
  (conns '()) (stopped nil))

(defun %mt-count (origin slot delta)
  (stack-concurrency:with-lock ((mt-lock origin))
    (ecase slot
      (:accepts (incf (mt-accepts origin) delta))
      (:requests (incf (mt-requests origin) delta))
      (:active (incf (mt-active origin) delta)
               (setf (mt-peak origin) (max (mt-peak origin) (mt-active origin)))))))

(defun %mt-query-int (path name default)
  (let* ((q (position #\? path))
         (pairs (and q (split-sequence #\& (subseq path (1+ q)))))
         (hit (find-if (lambda (p) (and (> (length p) (length name))
                                        (string= name p :end2 (length name))
                                        (char= #\= (char p (length name)))))
                       pairs)))
    (if hit (parse-integer hit :start (1+ (length name)) :junk-allowed t) default)))

(defun %mt-write (stream fmt &rest args)
  (write-sequence (babel:string-to-octets (apply #'format nil fmt args)) stream)
  (force-output stream))

(defun %mt-serve-request (origin stream)
  "One request on STREAM. → T to keep the connection."
  (let ((req-line (%read-line-octets stream))
        (crlf (format nil "~C~C" #\Return #\Newline)))
    (unless req-line (return-from %mt-serve-request nil))
    (loop for line = (%read-line-octets stream)
          while (and line (> (length line) 2)))
    (let* ((path (second (split-sequence #\Space (string-right-trim crlf req-line)))))
      (%mt-count origin :requests 1)
      (%mt-count origin :active 1)
      (unwind-protect
           (cond
             ((search "/hang" path)
              (loop until (mt-stopped origin) do (sleep 0.05))
              nil)
             ((search "/stream" path)
              (let ((n (%mt-query-int path "n" 5))
                    (gap (%mt-query-int path "gap" 50)))
                (%mt-write stream "HTTP/1.1 200 OK~ATransfer-Encoding: chunked~AContent-Type: text/event-stream~A~A"
                           crlf crlf crlf crlf)
                (dotimes (i n)
                  (sleep (/ gap 1000.0))
                  (let ((line (format nil "data: ~D~C" i #\Newline)))
                    (%mt-write stream "~X~A~A~A" (length line) crlf line crlf)))
                (%mt-write stream "0~A~A" crlf crlf)
                t))
             (t
              (let ((ms (%mt-query-int path "ms" 0)))
                (when (plusp ms) (sleep (/ ms 1000.0)))
                (%mt-write stream "HTTP/1.1 200 OK~AContent-Length: 2~AConnection: keep-alive~A~Aok"
                           crlf crlf crlf crlf)
                t)))
        (%mt-count origin :active -1)))))

(defun %mt-serve-connection (origin client)
  "Serve CLIENT until its peer hangs up, then close it. This thread alone closes
   it (#210): two threads that close one SBCL stream at once can each put its
   buffer back for reuse, and two later connections then share that buffer."
  (unwind-protect
       (handler-case
           (loop while (%mt-serve-request origin (usocket:socket-stream client)))
         (error () nil))
    (stack-concurrency:with-lock ((mt-lock origin))
      (setf (mt-conns origin) (remove client (mt-conns origin)))
      (ignore-errors (usocket:socket-close client)))))

(defun %mt-start ()
  (let* ((server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t :backlog 128
                                                      :element-type '(unsigned-byte 8)))
         (origin (make-mt-origin :socket server
                                 :port (usocket:get-local-port server))))
    (setf (mt-thread origin)
          (stack-concurrency:make-thread
           (lambda ()
             (loop
               (let ((client (handler-case
                                 (usocket:socket-accept server
                                                        :element-type '(unsigned-byte 8))
                               (error () nil))))
                 (unless client (return))
                 (when (mt-stopped origin)
                   (ignore-errors (usocket:socket-close client))
                   (return))
                 (%mt-count origin :accepts 1)
                 (stack-concurrency:with-lock ((mt-lock origin))
                   (push client (mt-conns origin)))
                 (stack-concurrency:make-thread
                  (lambda () (%mt-serve-connection origin client))
                  :name "mt-origin conn"))))
           :name "mt-origin accept"))
    origin))

(defun %join (thread seconds)
  "stack-concurrency:join-thread with a deadline, so a hang fails the test instead of
   blocking the run: → (values result T), or (values :timeout NIL)."
  (let ((end (+ (get-internal-real-time) (* seconds internal-time-units-per-second))))
    (loop while (and (stack-concurrency:thread-alive-p thread) (< (get-internal-real-time) end))
          do (sleep 0.02))
    (if (stack-concurrency:thread-alive-p thread)
        (values :timeout nil)
        (values (stack-concurrency:join-thread thread) t))))

(defun %mt-stop (origin)
  (setf (mt-stopped origin) t)
  ;; Linux: closing a listening socket does not wake a thread blocked in
  ;; accept(). Connect once, so it returns and sees STOPPED.
  (ignore-errors
    (usocket:socket-close
     (usocket:socket-connect "127.0.0.1" (mt-port origin)
                             :element-type '(unsigned-byte 8) :timeout 2)))
  (%join (mt-thread origin) 5)
  (ignore-errors (usocket:socket-close (mt-socket origin)))
  ;; Shut down only: each connection's own thread then reads the end and
  ;; closes it. Under the lock, so none is closed meanwhile.
  (flet ((conns-left ()
           (stack-concurrency:with-lock ((mt-lock origin)) (length (mt-conns origin)))))
    (stack-concurrency:with-lock ((mt-lock origin))
      (dolist (c (mt-conns origin))
        (ignore-errors (usocket:socket-shutdown c :io))))
    (loop repeat 250 while (plusp (conns-left)) do (sleep 0.02))
    (when (plusp (conns-left))
      (warn "mt-origin: ~D connection~:P still open after 5 s" (conns-left)))))

(deffixture mt-origin ()
  "A thread-per-connection keep-alive origin for the blocking-request tests."
  (let ((origin (%mt-start)))
    (yield origin)
    (%mt-stop origin)))

(defun %mt-url (origin path)
  (format nil "http://127.0.0.1:~D~A" (mt-port origin) path))

(defun %io-threads ()
  (remove-if-not (lambda (th)
                   (and (stack-concurrency:thread-alive-p th)
                        (search "http-backend-async io" (stack-concurrency:thread-name th))))
                 (stack-concurrency:all-threads)))

(defmacro with-no-bound-loop ((http-backend-var) &body body)
  "A test event backend as *EVENT-BACKEND-MAKER*, no loop bound: blocking
   requests take the I/O group path."
  (let ((eb (gensym)) (el (gensym)))
    `(with-async-test (,eb ,el ,http-backend-var)
       ,el                              ; unused: no loop is bound below
       (let ((event-protocol:*event-backend* nil)
             (event-protocol:*event-loop* nil)
             (*event-backend-maker* (let ((b ,eb)) (lambda () b))))
         ,@body))))

(defun %spawn (fn &optional (name "shared-loop-test caller"))
  "A thread running FN with the caller's event backend maker and HTTP
   backend, and no loop bound (specials are per thread)."
  (let ((maker *event-backend-maker*)
        (hb *http-backend*))
    (stack-concurrency:make-thread
     (lambda ()
       (let ((*event-backend-maker* maker)
             (*http-backend* hb)
             (event-protocol:*event-backend* nil)
             (event-protocol:*event-loop* nil))
         (funcall fn)))
     :name name)))

(defun %run-threads (n fn)
  "FN of the thread index on N threads; → the list of results (a condition
   when one signalled)."
  (let* ((results (make-array n :initial-element nil))
         (threads (loop for i below n
                        collect (let ((i i))
                                  (%spawn (lambda ()
                                            (setf (aref results i)
                                                  (handler-case (funcall fn i)
                                                    (error (e) e)))))))))
    (dolist (th threads)
      (multiple-value-bind (r joined) (%join th 60)
        (declare (ignore r))
        (unless joined (error "a caller thread hung for 60 s"))))
    (coerce results 'list)))

(defun %ok-text-p (res)
  (and (typep res 'http-response)
       (= 200 (response-status res))
       (string= "ok" (%body-text res))))

;;; ---------------------------------------------------------------------------
;;; Before/after numbers (#105): requests/s and loops made, 1 and 8 threads.
;;; Prints; asserts only that every request succeeded.

(defun %bench-best (hb origin threads per-thread &key (runs 3))
  "%BENCH RUNS times; → the number of successful requests of all runs."
  (loop repeat runs sum (%bench hb origin threads per-thread)))

(defun %bench (hb origin threads per-thread)
  (let* ((loops-before *loops-made*)
         (accepts-before (mt-accepts origin))
         (start (get-internal-real-time))
         (results (%run-threads
                   threads (lambda (i)
                             (declare (ignore i))
                             (loop repeat per-thread
                                   count (%ok-text-p
                                          (send hb (make-http-client hb :timeout 10)
                                                (make-http-request
                                                 :method :get
                                                 :url (%mt-url origin "/ok"))))))))
         (secs (max 1d-6 (%elapsed-since start)))
         (n (* threads per-thread)))
    (format t "~&    bench: ~D thread~:P x ~D: ~,0F req/s, ~D loop~:P made, ~D accept~:P~%"
            threads per-thread (/ n secs) (- *loops-made* loops-before)
            (- (mt-accepts origin) accepts-before))
    (let ((err (find-if (lambda (r) (typep r 'condition)) results)))
      (when err (format t "~&    bench: a thread failed: ~A~%" err)))
    (reduce #'+ (remove-if-not #'integerp results))))

(deftest shared-loop-bench
  (with-no-bound-loop (hb)
    ;; a cold start: the shared group, when there is one (#105), starts over
    (let ((shutdown (find-symbol "SHUTDOWN-IO-GROUPS" :http-backend-async)))
      (when shutdown (funcall shutdown)))
    (with-fixture (origin mt-origin)
      (ok (= 900 (%bench-best hb origin 1 300)))
      (ok (= 2400 (%bench-best hb origin 8 100))))))

;;; #204: on CCL a collection while a request's closures were made corrupted
;;; them; two allocating threads beside the requests killed the image at once.
(deftest requests-beside-allocating-threads
  (with-no-bound-loop (hb)
    (with-fixture (origin mt-origin)
      (let* ((stop nil)
             (keep (make-array 2 :initial-element nil))
             (allocators
               (loop for i below 2
                     collect (let ((i i))
                               (stack-concurrency:make-thread
                                (lambda ()
                                  (loop until stop
                                        do (loop repeat 20
                                                 do (setf (svref keep i) (make-array 20000)))
                                           (sleep 0.001)))
                                :name "allocator")))))
        (unwind-protect (ok (= 1600 (%bench hb origin 8 200)))
          (setf stop t)
          (dolist (thread allocators)
            (ok (nth-value 1 (%join thread 10)) "an allocating thread ended")))))))
