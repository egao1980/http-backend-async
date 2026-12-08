(in-package #:http-backend-async/tests)

;;; H2-MUX against an in-process http2/core server: no sockets, no event loop.
;;; MEM-MUX swaps the transport generics for byte queues; DRIVE-MUX shuttles
;;; frames until both sides are quiet.

(defclass mem-mux (h2-mux)
  ((to-server :initform (make-array 0 :element-type '(unsigned-byte 8)
                                      :adjustable t :fill-pointer 0)
              :reader mem-mux-to-server)
   (to-client :initform (make-array 0 :element-type '(unsigned-byte 8)
                                      :adjustable t :fill-pointer 0)
              :accessor mem-mux-to-client)
   (armed :initform nil :accessor mem-mux-armed)
   (closed :initform nil :accessor mem-mux-closed)
   (ticks :initform '() :accessor mem-mux-ticks
          :documentation "Thunks the mux scheduled, newest first (RUN-TICKS).")
   (timers :initform '() :accessor mem-mux-timers
           :documentation "Timer handles (FN) newest first; FN NIL once canceled.")))

(defmethod http-backend-async::h2-mux-schedule ((mux mem-mux) function)
  (push function (mem-mux-ticks mux)))

(defmethod http-backend-async::h2-mux-start-timer ((mux mem-mux) seconds function)
  (declare (ignore seconds))
  (let ((handle (list function)))
    (push handle (mem-mux-timers mux))
    handle))

(defmethod http-backend-async::h2-mux-cancel-timer ((mux mem-mux) timer)
  (when timer (setf (car timer) nil)))

(defun run-ticks (mux)
  "Run what MUX scheduled, oldest first, including what those runs schedule."
  (loop while (mem-mux-ticks mux)
        do (let ((fn (car (last (mem-mux-ticks mux)))))
             (setf (mem-mux-ticks mux) (butlast (mem-mux-ticks mux)))
             (funcall fn))))

(defun fire-timers (mux)
  "Expire every live timer MUX started."
  (dolist (handle (reverse (shiftf (mem-mux-timers mux) '())))
    (when (car handle) (funcall (car handle)))))

(defmethod connection-alive-p ((mux mem-mux))
  (http-backend-async::h2-mux-usable-p mux))

(defmethod http-backend-async::h2-mux-read ((mux mem-mux) buffer)
  (let* ((in (mem-mux-to-client mux))
         (n (min (length buffer) (length in))))
    (if (zerop n)
        (values nil :want-read)
        (progn
          (replace buffer in :end2 n)
          (setf (mem-mux-to-client mux)
                (let ((rest (make-array (- (length in) n) :element-type '(unsigned-byte 8)
                                                          :adjustable t
                                                          :fill-pointer (- (length in) n))))
                  (replace rest in :start2 n)
                  rest))
          n))))

(defmethod http-backend-async::h2-mux-write ((mux mem-mux) octets start end)
  (loop for i from start below end
        do (vector-push-extend (aref octets i) (mem-mux-to-server mux)))
  (- end start))

(defmethod http-backend-async::h2-mux-arm ((mux mem-mux) direction)
  (setf (mem-mux-armed mux) direction))

(defmethod http-backend-async::h2-mux-disarm ((mux mem-mux))
  (setf (mem-mux-armed mux) nil))

(defmethod http-backend-async::h2-mux-close-transport ((mux mem-mux))
  (setf (mem-mux-closed mux) t))

(defvar *mem-ended* nil
  "Server streams whose request ended, newest first.")

(defun %h2c (name)
  (find-symbol name :http2/core))

(defun %ensure-mem-server-classes ()
  (ensure-http2)
  (unless (find-class 'mem-server-stream nil)
    (eval `(defclass mem-server-stream (,(%h2c "HTTP2-STREAM")) ()))
    (eval `(defmethod ,(%h2c "PEER-ENDS-HTTP-STREAM") ((s mem-server-stream))
             (push s *mem-ended*)))
    (eval `(defclass mem-server (,(%h2c "SERVER-HTTP2-CONNECTION")
                                 ,(%h2c "WRITE-BUFFER-CONNECTION-MIXIN"))
             ()
             (:default-initargs :stream-class 'mem-server-stream)))))

(defstruct (mem-pair (:constructor %make-mem-pair))
  mux server (preface-p nil) (paths '())
  ;; Server frame parser state: the next parse function and its octet count.
  (parse-fn nil) (parse-need 0)
  (pending (make-array 0 :element-type '(unsigned-byte 8) :adjustable t :fill-pointer 0)))

(defun %server-feed (pair octets)
  "Parse OCTETS on the server one frame part at a time (as H2-PROCESS-PENDING
   does on the client): PROCESS-FRAMES in http2 < 2.1.2 misreads SETTINGS."
  (let ((pending (mem-pair-pending pair))
        (server (mem-pair-server pair)))
    (loop for b across octets do (vector-push-extend b pending))
    (loop with pos = 0
          for need = (mem-pair-parse-need pair)
          while (<= (+ pos need) (length pending))
          do (multiple-value-bind (next size)
                 (funcall (mem-pair-parse-fn pair) server
                          (coerce (subseq pending pos (+ pos need))
                                  '(simple-array (unsigned-byte 8) (*))))
               (incf pos need)
               (setf (mem-pair-parse-fn pair) next
                     (mem-pair-parse-need pair) (or size 0)))
          finally (let ((rest (subseq pending pos)))
                    (setf (fill-pointer pending) 0)
                    (loop for b across rest do (vector-push-extend b pending))))))

(defun make-mem-pair (&key max-streams pool (event-loop :mem-loop))
  (%ensure-mem-server-classes)
  (let* ((pump (make-instance 'async-h2-pump-stream))
         (session (make-async-h2-session
                   pump :stream-class 'http-backend-async::async-h2-streaming-client-stream))
         (mux (make-instance 'mem-mux :socket nil :https t :session session :pump pump
                                      :event-backend nil :event-loop event-loop
                                      :pool pool :key "mem|h2"))
         (server (if max-streams
                     (make-instance 'mem-server :max-concurrent-streams max-streams)
                     (make-instance 'mem-server))))
    (http-backend-async::h2-mux-kick mux)
    (%make-mem-pair :mux mux :server server)))

(defun %server-take (server)
  (let* ((buffer (funcall (%h2c "GET-TO-WRITE") server))
         (octets (coerce buffer '(simple-array (unsigned-byte 8) (*)))))
    (setf (fill-pointer buffer) 0)
    octets))

(defun drive-mux (pair &key (rounds 50))
  "Run client IO and server frame processing until neither side has work."
  (let ((mux (mem-pair-mux pair))
        (server (mem-pair-server pair)))
    (loop repeat rounds
          for progress = nil
          do (when (eq (mem-mux-armed mux) :write)
               (http-backend-async::h2-mux-on-io mux :ok)
               (setf progress t))
             (let ((sent (mem-mux-to-server mux)))
               (when (plusp (length sent))
                 (let ((octets (coerce sent '(simple-array (unsigned-byte 8) (*)))))
                   (setf (fill-pointer sent) 0)
                   (unless (mem-pair-preface-p pair)
                     (let ((n (length (symbol-value (%h2c "+CLIENT-PREFACE-START+")))))
                       (multiple-value-bind (fn need)
                           (funcall (%h2c "PARSE-CLIENT-PREFACE") server (subseq octets 0 n))
                         (setf (mem-pair-parse-fn pair) fn
                               (mem-pair-parse-need pair) need))
                       (setf octets (subseq octets n)
                             (mem-pair-preface-p pair) t)))
                   (%server-feed pair octets)
                   (setf progress t))))
             (let ((reply (%server-take server)))
               (when (plusp (length reply))
                 (loop for b across reply
                       do (vector-push-extend b (mem-mux-to-client mux)))
                 (setf progress t)))
             (when (and (plusp (length (mem-mux-to-client mux)))
                        (member (mem-mux-armed mux) '(:read :write)))
               (http-backend-async::h2-mux-on-io mux :ok)
               (setf progress t))
          while progress)))

(defun mem-respond (stream status body &key (end-stream t))
  (let ((octets (babel:string-to-octets body)))
    (funcall (%h2c "SEND-HEADERS") stream `((:status ,(princ-to-string status)))
             :end-stream nil)
    (funcall (%h2c "WRITE-DATA-FRAME") stream octets :end-stream end-stream)))

(defun mem-open (pair path results &key errors)
  "Open GET PATH on the pair's mux. On end, push (PATH . body-string) to RESULTS
   (a cons cell used as a box); on error push (PATH . condition) to ERRORS."
  (let* ((mux (mem-pair-mux pair))
         (body (make-array 0 :element-type '(unsigned-byte 8) :adjustable t :fill-pointer 0))
         (stream (http-backend-async::h2-mux-open-stream
                  mux
                  (lambda (c) (when errors (push (cons path c) (car errors))))
                  nil :get (quri:uri (format nil "https://mem.test~A" path)) nil)))
    (push (cons (funcall (%h2c "GET-STREAM-ID") stream) path) (mem-pair-paths pair))
    (setf (h2-stream-on-data stream)
          (lambda (data start end)
            (loop for i from start below end do (vector-push-extend (aref data i) body)))
          (h2-stream-on-end stream)
          (lambda (s)
            (declare (ignore s))
            (push (cons path (babel:octets-to-string body)) (car results))))
    (http-backend-async::h2-mux-kick mux)
    stream))

(defun %server-path (pair stream)
  "The request path of server STREAM, by stream id."
  (cdr (assoc (funcall (%h2c "GET-STREAM-ID") stream) (mem-pair-paths pair))))

(defun warm-up (pair)
  "One finished request, so the peer's SETTINGS have been read (an idle mux
   does not read the socket)."
  (let ((*mem-ended* nil)
        (mux (mem-pair-mux pair)))
    (drive-mux pair)
    (mem-open pair "/warmup" (list nil))
    (drive-mux pair)
    (mem-respond (first *mem-ended*) 200 "")
    (drive-mux pair)
    ;; Not H2-MUX-STREAM-DONE: a mux without a pool would close.
    (setf (http-backend-async::h2-mux-users mux) '()
          (http-backend-async::h2-mux-peak-streams mux) 0)
    (http-backend-async::h2-mux-kick mux)
    (drive-mux pair)))

(deftest h2-mux-learns-peer-max-concurrent-streams
  (if (null (find-symbol "GET-PEER-MAX-CONCURRENT-STREAMS" :http2/core))
      (skip "http2 < 2.1.2 does not report SETTINGS_MAX_CONCURRENT_STREAMS")
      (let ((pair (make-mem-pair :max-streams 3)))
        (warm-up pair)
        (ok (= 3 (h2-mux-peer-max-streams (mem-pair-mux pair))))
        (let ((*h2-max-streams-per-connection* 2))
          (ok (= 2 (h2-mux-peer-max-streams (mem-pair-mux pair))))))))

(deftest h2-mux-carries-concurrent-streams
  (if (null (find-symbol "GET-PEER-MAX-CONCURRENT-STREAMS" :http2/core))
      (skip "http2 < 2.1.2: sequential reuse only")
      (let* ((*mem-ended* nil)
             (pair (make-mem-pair :max-streams 3
                                  :pool (make-lru-connection-pool :max-size 4)))
             (mux (mem-pair-mux pair))
             (results (list nil))
             (errors (list nil)))
        (warm-up pair)
        (let ((streams (mapcar (lambda (p) (mem-open pair p results :errors errors))
                               '("/a" "/b" "/c"))))
          (ok (= 3 (h2-mux-active-count mux)))
          (ok (not (http-backend-async::h2-mux-has-capacity-p mux)) "full at the peer's limit")
          (ok (signals (mem-open pair "/d" results) 'http-connection-error)
              "a fourth stream is refused locally, not sent")
          (drive-mux pair)
          (ok (= 3 (length *mem-ended*)) "all three requests reached the server together")
          ;; Answer out of order: the streams are independent.
          (dolist (s *mem-ended*)
            (mem-respond s 200 (format nil "body~A" (%server-path pair s))))
          (drive-mux pair)
          (ok (equal '(("/a" . "body/a") ("/b" . "body/b") ("/c" . "body/c"))
                     (sort (copy-list (car results)) #'string< :key #'car)))
          (ok (null (car errors)))
          (ok (= 3 (h2-mux-peak-streams mux)))
          (dolist (s streams)
            (http-backend-async::h2-mux-stream-done mux s))
          (ok (zerop (h2-mux-active-count mux)))
          (ok (eq :open (http-backend-async::h2-mux-state mux)))))))

(deftest h2-mux-repools-while-it-has-capacity
  (if (null (find-symbol "GET-PEER-MAX-CONCURRENT-STREAMS" :http2/core))
      (skip "http2 < 2.1.2")
      (let* ((*mem-ended* nil)
             (pool (make-lru-connection-pool :max-size 4))
             (pair (make-mem-pair :max-streams 2 :pool pool))
             (mux (mem-pair-mux pair))
             (results (list nil)))
        (warm-up pair)
        (http-backend-async::h2-mux-repool mux)
        (multiple-value-bind (conn kind)
            (http-backend-async::acquire-pooled-connection pool "mem" :mem-loop :https t)
          (ok (eq mux conn))
          (ok (eq :h2 kind)))
        (let ((s1 (mem-open pair "/1" results)))
          (http-backend-async::h2-mux-repool mux)
          (ok (http-backend-async::h2-mux-pooled-p mux) "one stream open, one free: pooled")
          (multiple-value-bind (conn kind)
              (http-backend-async::acquire-pooled-connection pool "mem" :mem-loop :https t)
            (ok (eq mux conn) "a second request shares the connection")
            (ok (eq :h2 kind)))
          (let ((s2 (mem-open pair "/2" results)))
            (http-backend-async::h2-mux-repool mux)
            (ok (not (http-backend-async::h2-mux-pooled-p mux)) "full: kept out of the pool")
            (ok (null (http-backend-async::acquire-pooled-connection
                       pool "mem" :mem-loop :https t)))
            (drive-mux pair)
            (dolist (s *mem-ended*) (mem-respond s 200 "x"))
            (drive-mux pair)
            (ok (= 2 (length (car results))))
            (http-backend-async::h2-mux-stream-done mux s1)
            (ok (http-backend-async::h2-mux-pooled-p mux) "a finished stream re-pools it")
            (http-backend-async::h2-mux-stream-done mux s2)
            (ok (eq mux (http-backend-async::acquire-pooled-connection
                         pool "mem" :mem-loop :https t)))))
        (ok (null (http-backend-async::acquire-pooled-connection
                   pool "mem" :other-loop :https t))
            "another event loop never gets it"))))

(deftest h2-mux-full-entry-is-not-discarded
  (if (null (find-symbol "GET-PEER-MAX-CONCURRENT-STREAMS" :http2/core))
      (skip "http2 < 2.1.2")
      (let* ((pool (make-lru-connection-pool :max-size 4))
             (pair (make-mem-pair :max-streams 1 :pool pool))
             (mux (mem-pair-mux pair)))
        (warm-up pair)
        (pool-release pool "mem|h2" mux)
        (mem-open pair "/only" (list nil))
        (ok (null (http-backend-async::acquire-pooled-connection pool "mem" :mem-loop :https t)))
        (ok (eq :open (http-backend-async::h2-mux-state mux)) "busy, not closed"))))

;;; Stream wait (#48): a full connection queues requests for its next stream.

(defmacro with-full-mux ((pair mux pool) &body body)
  "PAIR's mux at a one-stream peer limit, pooled in POOL, carrying one stream."
  `(if (null (find-symbol "GET-PEER-MAX-CONCURRENT-STREAMS" :http2/core))
       (skip "http2 < 2.1.2 does not report SETTINGS_MAX_CONCURRENT_STREAMS")
       (let* ((*mem-ended* nil)
              (,pool (make-lru-connection-pool :max-size 4))
              (,pair (make-mem-pair :max-streams 1 :pool ,pool))
              (,mux (mem-pair-mux ,pair)))
         (declare (ignorable ,pool))
         (warm-up ,pair)
         ,@body)))

(deftest h2-mux-full-connection-queues-requests-in-order
  (with-full-mux (pair mux pool)
    (let ((first-stream (mem-open pair "/1" (list nil)))
          (got '())
          (streams '()))
      (http-backend-async::h2-mux-repool mux)
      (ok (eq mux (http-backend-async::find-full-h2-mux pool "mem|h2" :mem-loop))
          "a full mux is found for the origin")
      (ok (null (http-backend-async::find-full-h2-mux pool "mem|h2" :other-loop))
          "never for another event loop")
      (ok (null (http-backend-async::acquire-pooled-connection pool "mem" :mem-loop :https t))
          "the pool has nothing with a free stream")
      (flet ((waiter (name)
               (lambda (m)
                 (push (cons name m) got)
                 (when m (push (mem-open pair (format nil "/~(~A~)" name) (list nil))
                               streams)))))
        (ok (http-backend-async::h2-mux-wait-for-stream mux (waiter :a)) "queued")
        (ok (http-backend-async::h2-mux-wait-for-stream mux (waiter :b)) "queued behind")
        (http-backend-async::h2-mux-stream-done mux first-stream :reset t)
        (ok (null got) "the stream goes to the waiter on the next tick")
        (ok (not (http-backend-async::h2-mux-pooled-p mux)) "promised, so not pooled")
        (ok (not (http-backend-async::h2-mux-has-capacity-p mux)) "the promise holds the slot")
        (run-ticks mux)
        (ok (equal (list (cons :a mux)) got) "the oldest waiter got the stream")
        (ok (= 1 (h2-mux-active-count mux)))
        (http-backend-async::h2-mux-stream-done mux (pop streams) :reset t)
        (run-ticks mux)
        (ok (equal (list (cons :b mux) (cons :a mux)) got) "then the next")
        (ok (= 1 (h2-mux-peak-streams mux)) "never above the peer's limit")
        (http-backend-async::h2-mux-stream-done mux (pop streams) :reset t)
        (run-ticks mux)
        (ok (http-backend-async::h2-mux-pooled-p mux) "no waiters left: back in the pool")
        (ok (null (http-backend-async::find-full-h2-mux pool "mem|h2" :mem-loop)))))))

(deftest h2-mux-stream-wait-times-out-and-is-bounded
  (with-full-mux (pair mux pool)
    (mem-open pair "/1" (list nil))
    (let ((got '()))
      (ok (not (http-backend-async::h2-mux-wait-for-stream mux (lambda (m) m) :timeout nil))
          "no timeout: do not wait")
      (let ((*h2-max-stream-waiters* 1))
        (ok (http-backend-async::h2-mux-wait-for-stream mux (lambda (m) (push m got))))
        (ok (not (http-backend-async::h2-mux-wait-for-stream mux (lambda (m) m)))
            "the queue is full: the request dials"))
      (fire-timers mux)
      (ok (equal '(nil) got) "a timed-out waiter is told to dial")
      (ok (null (http-backend-async::h2-mux-waiters mux)) "and leaves the queue"))))

(deftest h2-mux-dying-connection-sends-waiters-to-dial
  (with-full-mux (pair mux pool)
    (mem-open pair "/1" (list nil))
    (http-backend-async::h2-mux-repool mux)
    (let ((got '()))
      (http-backend-async::h2-mux-wait-for-stream mux (lambda (m) (push (list :w m) got)))
      (http-backend-async::h2-mux-close mux)
      (run-ticks mux)
      (ok (equal '((:w nil)) got))
      (ok (null (http-backend-async::find-full-h2-mux pool "mem|h2" :mem-loop))
          "a closed mux is forgotten")
      (fire-timers mux)
      (ok (= 1 (length got)) "a waiter runs once"))))

(deftest h2-mux-canceled-waiter-passes-its-stream-on
  (with-full-mux (pair mux pool)
    (let ((first-stream (mem-open pair "/1" (list nil)))
          (got '()))
      (http-backend-async::h2-mux-repool mux)
      ;; :GONE's request was canceled while it waited: it opens nothing
      (http-backend-async::h2-mux-wait-for-stream mux (lambda (m) (push (cons :gone m) got)))
      (http-backend-async::h2-mux-wait-for-stream
       mux (lambda (m)
             (push (cons :next m) got)
             (when m (mem-open pair "/next" (list nil)))))
      (http-backend-async::h2-mux-stream-done mux first-stream :reset t)
      (run-ticks mux)
      (ok (equal (list (cons :next mux) (cons :gone mux)) got))
      (ok (= 1 (h2-mux-active-count mux)))
      (ok (zerop (http-backend-async::h2-mux-reserved mux))))))

(deftest h2-mux-peer-reset-fails-one-stream
  (let* ((*mem-ended* nil)
         (*h2-max-streams-per-connection* 10)
         (http-backend-async::*h2-unknown-peer-max-streams* 10)
         (pair (make-mem-pair))
         (mux (mem-pair-mux pair))
         (results (list nil))
         (errors (list nil)))
    (warm-up pair)
    (mem-open pair "/ok" results :errors errors)
    (mem-open pair "/reset" results :errors errors)
    (drive-mux pair)
    (ok (= 2 (length *mem-ended*)))
    (dolist (s *mem-ended*)
      (if (equal "/reset" (%server-path pair s))
          (funcall (%h2c "WRITE-RST-STREAM-FRAME") s
                   (symbol-value (%h2c "+INTERNAL-ERROR+")))
          (mem-respond s 200 "fine")))
    (drive-mux pair)
    (ok (equal '(("/ok" . "fine")) (car results)))
    (ok (equal '("/reset") (mapcar #'car (car errors))))
    (ok (typep (cdr (first (car errors))) 'http-connection-error))
    (ok (= 1 (h2-mux-active-count mux)) "the reset stream left the mux")
    (ok (eq :open (http-backend-async::h2-mux-state mux)))))

(deftest h2-mux-cancel-resets-stream-and-keeps-connection
  (let* ((*mem-ended* nil)
         (http-backend-async::*h2-unknown-peer-max-streams* 10)
         (pool (make-lru-connection-pool :max-size 4))
         (pair (make-mem-pair :pool pool))
         (mux (mem-pair-mux pair))
         (results (list nil)))
    (warm-up pair)
    (let ((gone (mem-open pair "/slow" results)))
      (mem-open pair "/fast" results)
      (drive-mux pair)
      (http-backend-async::h2-mux-stream-done mux gone :reset t)
      (drive-mux pair)
      (ok (eq :open (http-backend-async::h2-mux-state mux)))
      (dolist (s *mem-ended*)
        (when (equal "/fast" (%server-path pair s))
          (mem-respond s 200 "done")))
      (drive-mux pair)
      (ok (equal '(("/fast" . "done")) (car results))))))

(deftest h2-mux-unpooled-closes-after-last-stream
  (let* ((*mem-ended* nil)
         (pair (make-mem-pair))
         (mux (mem-pair-mux pair))
         (results (list nil)))
    (warm-up pair)
    (let ((s (mem-open pair "/x" results)))
      (drive-mux pair)
      (mem-respond (first *mem-ended*) 200 "y")
      (drive-mux pair)
      (http-backend-async::h2-mux-stream-done mux s)
      (drive-mux pair)
      (ok (eq :dead (http-backend-async::h2-mux-state mux)))
      (ok (mem-mux-closed mux)))))

(deftest h2-mux-discard-drains-busy-connection
  (let* ((*mem-ended* nil)
         (pool (make-lru-connection-pool :max-size 4))
         (pair (make-mem-pair :pool pool))
         (mux (mem-pair-mux pair))
         (results (list nil)))
    (warm-up pair)
    (let ((s (mem-open pair "/x" results)))
      (pool-discard pool mux)
      (ok (eq :draining (http-backend-async::h2-mux-state mux)))
      (ok (not (http-backend-async::h2-mux-has-capacity-p mux)))
      (drive-mux pair)
      (mem-respond (first *mem-ended*) 200 "still delivered")
      (drive-mux pair)
      (ok (equal '(("/x" . "still delivered")) (car results)))
      (http-backend-async::h2-mux-stream-done mux s)
      (drive-mux pair)
      (ok (eq :dead (http-backend-async::h2-mux-state mux))))))

(deftest h2-mux-connection-error-fails-every-stream
  (let* ((*mem-ended* nil)
         (http-backend-async::*h2-unknown-peer-max-streams* 10)
         (pair (make-mem-pair))
         (mux (mem-pair-mux pair))
         (errors (list nil)))
    (warm-up pair)
    (mem-open pair "/1" (list nil) :errors errors)
    (mem-open pair "/2" (list nil) :errors errors)
    (drive-mux pair)
    (loop for b across #(0 0 0 0 0 0 0 0 0) ; zero-length DATA on stream 0: PROTOCOL_ERROR
          do (vector-push-extend b (mem-mux-to-client mux)))
    (http-backend-async::h2-mux-on-io mux :ok)
    (ok (eq :dead (http-backend-async::h2-mux-state mux)))
    (ok (equal '("/1" "/2") (sort (mapcar #'car (car errors)) #'string<)))))

;;; TLS-like transport: OpenSSL decrypts whole records and keeps what SSL_read
;;; did not return, so the socket stops signalling while bytes are still
;;; readable. READ returns at most 2048 octets; readiness is edge-triggered on
;;; arrival of new octets (DRIVE-MUX-EDGE), and the leftover is "pending".

(defclass pending-mem-mux (mem-mux)
  ((fresh :initform nil :accessor pending-mem-mux-fresh)))

(defmethod http-backend-async::h2-mux-read ((mux pending-mem-mux) buffer)
  (call-next-method mux (make-array (min 2048 (length buffer)) :element-type '(unsigned-byte 8)
                                                                 :displaced-to buffer)))

(defmethod http-backend-async::h2-mux-read-pending-p ((mux pending-mem-mux))
  (plusp (length (mem-mux-to-client mux))))

(defun make-pending-mem-pair ()
  (%ensure-mem-server-classes)
  (let* ((pump (make-instance 'async-h2-pump-stream))
         (session (make-async-h2-session
                   pump :stream-class 'http-backend-async::async-h2-streaming-client-stream))
         (mux (make-instance 'pending-mem-mux :socket nil :https t :session session :pump pump
                                              :event-backend nil :event-loop :mem-loop
                                              :key "mem|h2")))
    (http-backend-async::h2-mux-kick mux)
    (%make-mem-pair :mux mux :server (make-instance 'mem-server))))

(defun drive-mux-edge (pair &key (rounds 400))
  "Like DRIVE-MUX, but a read wakeup happens only when new octets arrive."
  (let ((mux (mem-pair-mux pair))
        (server (mem-pair-server pair)))
    (loop repeat rounds
          for progress = nil
          do (when (eq (mem-mux-armed mux) :write)
               (http-backend-async::h2-mux-on-io mux :ok)
               (setf progress t))
             (let ((sent (mem-mux-to-server mux)))
               (when (plusp (length sent))
                 (let ((octets (coerce sent '(simple-array (unsigned-byte 8) (*)))))
                   (setf (fill-pointer sent) 0)
                   (unless (mem-pair-preface-p pair)
                     (let ((n (length (symbol-value (%h2c "+CLIENT-PREFACE-START+")))))
                       (multiple-value-bind (fn need)
                           (funcall (%h2c "PARSE-CLIENT-PREFACE") server (subseq octets 0 n))
                         (setf (mem-pair-parse-fn pair) fn
                               (mem-pair-parse-need pair) need))
                       (setf octets (subseq octets n)
                             (mem-pair-preface-p pair) t)))
                   (%server-feed pair octets)
                   (setf progress t))))
             (let ((reply (%server-take server)))
               (when (plusp (length reply))
                 (loop for b across reply
                       do (vector-push-extend b (mem-mux-to-client mux)))
                 (setf (pending-mem-mux-fresh mux) t
                       progress t)))
             (when (and (pending-mem-mux-fresh mux)
                        (member (mem-mux-armed mux) '(:read :write)))
               (setf (pending-mem-mux-fresh mux) nil)
               (http-backend-async::h2-mux-on-io mux :ok)
               (setf progress t))
          while progress)))

(deftest h2-mux-reads-what-tls-holds-after-a-write
  "A large body needs WINDOW_UPDATEs mid-stream; after each write the mux must
   keep reading bytes TLS already holds, which the socket will not signal."
  (let* ((pair (make-pending-mem-pair))
         (results (list nil))
         (*mem-ended* nil)
         (body (make-string 200000 :initial-element #\x)))
    (drive-mux-edge pair)
    (mem-open pair "/big" results)
    (drive-mux-edge pair)
    (let ((server-stream (first *mem-ended*)))
      (ok server-stream "the server saw the request")
      (funcall (%h2c "SEND-HEADERS") server-stream '((:status "200")) :end-stream nil)
      ;; the server's window only allows the first 64 KiB until we credit more
      (loop for start from 0 below (length body) by 16000
            do (funcall (%h2c "WRITE-DATA-FRAME") server-stream
                        (babel:string-to-octets (subseq body start (min (length body) (+ start 16000))))
                        :end-stream nil))
      (funcall (%h2c "WRITE-DATA-FRAME") server-stream (babel:string-to-octets "") :end-stream t)
      (drive-mux-edge pair))
    (let ((got (cdr (assoc "/big" (car results) :test #'string=))))
      (ok got "the stream ended")
      (ok (eql (length got) 200000) "the whole body arrived"))))

(deftest h2-mux-idle-read-drops-interest
  "#79: a read that finds no more data on a mux with no streams leaves it
   disarmed; re-arming :READ kept an idle pooled connection on the loop, so
   RUN (:STOP-WHEN-IDLE) waited for the server to close it."
  (let* ((pair (make-mem-pair :pool (make-lru-connection-pool :max-size 4)))
         (mux (mem-pair-mux pair)))
    (warm-up pair)
    (ok (null (http-backend-async::h2-mux-users mux)))
    (setf (mem-mux-armed mux) :read)
    (http-backend-async::h2-mux-on-io mux :ok)
    (ok (null (mem-mux-armed mux)) (format nil "armed: ~S" (mem-mux-armed mux)))
    (ok (not (mem-mux-closed mux)) "still open for reuse")))
