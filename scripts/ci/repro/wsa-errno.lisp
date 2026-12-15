;;; Scratch repro for http-backend-async#141: does WSAGetLastError, read in a
;;; second foreign call, come back 0 after a failed nonblocking connect / recv?
(require :sb-bsd-sockets)

(defpackage #:wsa-repro (:use #:cl))
(in-package #:wsa-repro)

(format t "~&features: safepoint=~A thread=~A version=~A~%"
        (and (member :sb-safepoint *features*) t)
        (and (member :sb-thread *features*) t)
        (lisp-implementation-version))

(defvar *lock* (sb-thread:make-mutex))
(defvar *tally* (make-hash-table))
(defvar *stop* nil)

(defun note (key)
  (sb-thread:with-mutex (*lock*) (incf (gethash key *tally* 0))))

(defun report (label)
  (format t "~&~A:~{ ~A~}~%" label
          (let (l)
            (maphash (lambda (k v) (push (format nil "~A=~D" k v) l)) *tally*)
            (sort l #'string<)))
  (finish-output)
  (clrhash *tally*))

(defun make-listener ()
  (let ((s (make-instance 'sb-bsd-sockets:inet-socket :type :stream :protocol :tcp)))
    (setf (sb-bsd-sockets:sockopt-reuse-address s) t)
    (sb-bsd-sockets:socket-bind s #(127 0 0 1) 0)
    (sb-bsd-sockets:socket-listen s 1024)
    s))

(defun port-of (s) (nth-value 1 (sb-bsd-sockets:socket-name s)))

(defun garbage-thread ()
  (sb-thread:make-thread
   (lambda ()
     (loop until *stop*
           do (let ((l nil)) (dotimes (i 20000) (push (make-array 8) l)) (length l))))
   :name "garbage"))

(defun run-threads (n fn)
  (mapc #'sb-thread:join-thread
        (loop repeat n collect (sb-thread:make-thread fn))))

(defmacro wrapped ((wrap) &body body)
  `(flet ((body () ,@body))
     (ecase ,wrap
       (:none (body))
       (:without-gcing (sb-sys:without-gcing (body)))
       (:without-interrupts (sb-sys:without-interrupts (body))))))

;;; Phase 1: nonblocking connect through sb-bsd-sockets (what tcp-connect-nb does)
(defun connect-phase (label port garbage &optional (wrap :none))
  (setf *stop* nil)
  (let ((g (and garbage (garbage-thread))))
    (run-threads 8 (lambda ()
                     (dotimes (i 300)
                       (let ((s (make-instance 'sb-bsd-sockets:inet-socket
                                               :type :stream :protocol :tcp)))
                         (setf (sb-bsd-sockets:non-blocking-mode s) t)
                         (note (wrapped (wrap)
                                        (handler-case (progn (sb-bsd-sockets:socket-connect s #(127 0 0 1) port)
                                                        :connected)
                                          (sb-bsd-sockets:socket-error (e)
                                            (sb-bsd-sockets::socket-error-errno e)))))
                         (sleep 0.001)
                         (sb-bsd-sockets:socket-close s)))))
    (setf *stop* t)
    (when g (sb-thread:join-thread g)))
  (report (format nil "~A [~(~A~)]" label wrap)))

;;; Phase 2: recv on a connected, idle nonblocking socket, WSAGetLastError in
;;; a second call (what %wsa-io does)
(defun recv-phase (label lsock garbage &optional (wrap :none))
  (setf *stop* nil)
  (let ((g (and garbage (garbage-thread)))
        (port (port-of lsock)))
    (run-threads 8 (lambda ()
                     (let ((c (make-instance 'sb-bsd-sockets:inet-socket
                                             :type :stream :protocol :tcp))
                           (buf (make-array 16 :element-type '(unsigned-byte 8))))
                       (sb-bsd-sockets:socket-connect c #(127 0 0 1) port)
                       (setf (sb-bsd-sockets:non-blocking-mode c) t)
                       (let ((h (sb-bsd-sockets:socket-file-descriptor c)))
                         (dotimes (i 3000)
                           (note
                            (wrapped (wrap)
                                     (let ((n (sb-sys:with-pinned-objects (buf)
                                                (sb-alien:alien-funcall
                                                 (sb-alien:extern-alien "recv" (function sb-alien:int sb-alien:unsigned-long
                                                                                         sb-sys:system-area-pointer
                                                                                         sb-alien:int sb-alien:int))
                                                 h (sb-sys:vector-sap buf) 16 0))))
                                       (if (minusp n)
                                           (sb-alien:alien-funcall
                                            (sb-alien:extern-alien "WSAGetLastError" (function sb-alien:int)))
                                           :data))))
                           (when (zerop (mod i 4)) (sleep 0.001))))
                       (sb-bsd-sockets:socket-close c))))
    (setf *stop* t)
    (when g (sb-thread:join-thread g)))
  (report (format nil "~A [~(~A~)]" label wrap)))

(let* ((l1 (make-listener))
       (accepted nil)
       (acc (sb-thread:make-thread
             (lambda ()
               (loop (let ((a (ignore-errors (sb-bsd-sockets:socket-accept l1))))
                       (if a (push a accepted) (return)))))
             :name "accept")))
  (declare (ignorable acc))
  (connect-phase "connect, no gc pressure" (port-of l1) nil)
  (dolist (wrap '(:none :without-interrupts :without-gcing :none))
    (connect-phase "connect, gc pressure" (port-of l1) t wrap))
  (recv-phase "recv, no gc pressure" l1 nil)
  (dolist (wrap '(:none :without-interrupts :without-gcing))
    (recv-phase "recv, gc pressure" l1 t wrap))
  (format t "~&done~%")
  (finish-output)
  (sb-ext:exit :code 0 :abort t))
