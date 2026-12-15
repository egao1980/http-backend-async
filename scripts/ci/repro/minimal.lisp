;;; sbcl --non-interactive --load repro.lisp   (Windows x86-64)
;;; Nonblocking connect to a listening loopback port: every connect should
;;; signal errno 10035 (WSAEWOULDBLOCK). With another thread consing, a few
;;; signal errno 0 instead.
(require :sb-bsd-sockets)

(defvar *stop* nil)
(defvar *lock* (sb-thread:make-mutex))
(defvar *counts* (make-hash-table))

(let ((listener (make-instance 'sb-bsd-sockets:inet-socket :type :stream :protocol :tcp)))
  (sb-bsd-sockets:socket-bind listener #(127 0 0 1) 0)
  (sb-bsd-sockets:socket-listen listener 1024)
  (let ((port (nth-value 1 (sb-bsd-sockets:socket-name listener)))
        (garbage (sb-thread:make-thread
                  (lambda ()
                    (loop until *stop*
                          do (let (l) (dotimes (i 20000) (push (make-array 8) l))))))))
    (mapc #'sb-thread:join-thread
          (loop repeat 8
                collect (sb-thread:make-thread
                         (lambda ()
                           (dotimes (i 300)
                             (let ((s (make-instance 'sb-bsd-sockets:inet-socket
                                                     :type :stream :protocol :tcp)))
                               (setf (sb-bsd-sockets:non-blocking-mode s) t)
                               (let ((errno (handler-case
                                                (progn (sb-bsd-sockets:socket-connect
                                                        s #(127 0 0 1) port)
                                                       :connected)
                                              (sb-bsd-sockets:socket-error (e)
                                                (sb-bsd-sockets::socket-error-errno e)))))
                                 (sb-thread:with-mutex (*lock*)
                                   (incf (gethash errno *counts* 0))))
                               (sleep 0.001)
                               (sb-bsd-sockets:socket-close s)))))))
    (setf *stop* t)
    (sb-thread:join-thread garbage)))

(format t "~A ~A~%" (lisp-implementation-type) (lisp-implementation-version))
(maphash (lambda (k v) (format t "connect result ~A: ~D~%" k v)) *counts*)
