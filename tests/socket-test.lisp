(in-package #:http-backend-async/tests)

;;; #60: the soft lookups must answer NIL for a package this Lisp lacks
;;; (SB-BSD-SOCKETS on CCL), not signal PACKAGE-ERROR before the next
;;; implementation's fallback is tried.

(defparameter +absent-package+ "HTTP-BACKEND-ASYNC-NO-SUCH-PACKAGE-60")

(deftest test-soft-lookups-absent-package
  (ok (null (find-package +absent-package+)))
  (ok (null (http-backend-async::%soft +absent-package+ "SOCKET-FILE-DESCRIPTOR")))
  (ok (null (http-backend-async::%soft-class +absent-package+ "INTERRUPTED-ERROR")))
  (ok (null (http-backend-async::%soft-setf +absent-package+ "NON-BLOCKING-MODE"))))

;;; (SETF CAR) is a setf expander on CCL, not a function, so probe a SETF
;;; function defined here.
(defun (setf soft-setf-probe) (value) value)

(deftest test-soft-lookups-present-package
  (ok (eq 'car (http-backend-async::%soft :cl "CAR")))
  (ok (eq 'error (http-backend-async::%soft-class :cl "ERROR")))
  (ok (equal '(setf soft-setf-probe)
             (http-backend-async::%soft-setf :http-backend-async/tests
                                             "SOFT-SETF-PROBE")))
  (ok (null (http-backend-async::%soft :cl "NO-SUCH-SYMBOL-60"))))

;;; #141: SBCL on Windows can lose the Winsock error code of a failed
;;; nonblocking connect or recv when the thread stops for GC between the call
;;; and WSAGetLastError, which then reads 0. A lost code means "not done
;;; yet"; the poll and SO_ERROR give the outcome.

(deftest test-wsa-lost-code-is-pending
  (ok (http-backend-async::%wsa-pending-code-p 0))
  (ok (http-backend-async::%wsa-pending-code-p 10035))
  (ok (http-backend-async::%wsa-pending-code-p 10036))
  (ok (not (http-backend-async::%wsa-pending-code-p 10061)))
  (ok (not (http-backend-async::%wsa-pending-code-p 10054))))

(defun %connect-and-finish (port)
  "Nonblocking connect to 127.0.0.1:PORT, then TCP-CONNECT-FINISH until it
answers T. → NIL when connected, else the condition."
  (handler-case
      (multiple-value-bind (usock status)
          (http-backend-async::tcp-connect-nb "127.0.0.1" port)
        (unwind-protect
             (progn
               (when (eq status :pending)
                 (unless (loop repeat 2500
                                 thereis (http-backend-async::tcp-connect-finish usock)
                               do (sleep 0.002))
                   (error "connect still pending")))
               nil)
          (ignore-errors (http-backend-async::close-socket usock))))
    (error (e) e)))

;;; #198: F_SETFL's flags are a variadic argument; passed as a fixed one, Apple
;;; arm64 set the mode from an unrelated value.
#-(or windows win32)
(deftest test-nonblocking-mode-reads-back
  (if (socket-fd-supported-p)
      (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :element-type '(unsigned-byte 8)))
             (usock (http-backend-async::tcp-connect
                     "127.0.0.1" (usocket:get-local-port listener))))
        (unwind-protect
             (flet ((flags ()
                      ;; 3: F_GETFL
                      (cffi:foreign-funcall "fcntl" :int (http-backend-async::socket-fd usock)
                                                    :int 3 :int)))
               (let ((o-nonblock #+linux #x800 #-linux 4)
                     (before (flags)))
                 (http-backend-async::set-socket-nonblocking usock t)
                 (ok (= (logior before o-nonblock) (flags)) "on, the other flags kept")
                 (http-backend-async::set-socket-nonblocking usock nil)
                 (ok (= (logandc2 before o-nonblock) (flags)) "off again")))
          (http-backend-async::close-socket usock)
          (http-backend-async::close-socket listener)))
      (skip "no socket descriptor in this Lisp")))

(deftest test-nb-connect-under-gc-load
  ;; 8 threads x 200 nonblocking connects while another thread conses: on
  ;; Windows some connects failed with "Socket error in connect: 0" (#141).
  (let* ((server (usocket:socket-listen "127.0.0.1" 0 :backlog 1024
                                                      :reuse-address t
                                                      :element-type '(unsigned-byte 8)))
         (port (usocket:get-local-port server))
         (stop nil)
         (lock (stack-concurrency:make-lock))
         (failures '())
         (connected 0)
         (accepted 0)
         (acceptor (stack-concurrency:make-thread
                    (lambda ()
                      (loop until stop
                            do (when (usocket:wait-for-input server :timeout 0.05
                                                                    :ready-only t)
                                 (let ((s (ignore-errors (usocket:socket-accept server))))
                                   ;; closed at once: no unread data, so the client sees a FIN, not a reset
                                   (when s (usocket:socket-close s))
                                   (stack-concurrency:with-lock (lock)
                                     (incf accepted))))))
                    :name "141 acceptor"))
         (garbage (stack-concurrency:make-thread
                   (lambda ()
                     (loop until stop
                           do (let ((l '()))
                                (dotimes (i 20000) (push (make-array 8) l))
                                (length l))))
                   :name "141 garbage")))
    (unwind-protect
         (mapc #'stack-concurrency:join-thread
               (loop repeat 8
                     collect (stack-concurrency:make-thread
                              (lambda ()
                                (dotimes (i 200)
                                  (let ((e (%connect-and-finish port)))
                                    (stack-concurrency:with-lock (lock)
                                      (if e
                                          (push (princ-to-string e) failures)
                                          (incf connected))))
                                  ;; macOS queues 128 connections whatever the backlog says
                                  ;; and resets the next: let the acceptor catch up (5 s at most)
                                  (loop repeat 2500
                                        while (stack-concurrency:with-lock (lock)
                                                (> (- connected accepted) 64))
                                        do (sleep 0.002)))))))
      (setf stop t)
      (stack-concurrency:join-thread acceptor)
      (stack-concurrency:join-thread garbage)
      (usocket:socket-close server))
    (ok (null failures)
        (format nil "~D of 1600 connects failed~@[, first: ~A~]"
                (length failures) (first failures)))))

(deftest close-socket-ends-a-pending-connect
  "#212: a connect given up while it is pending (timeout, cancel) closes its
   descriptor at once: the peer that accepted it reads the end."
  (let ((server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t
                                                     :element-type '(unsigned-byte 8)))
        (peer nil))
    (unwind-protect
         ;; accepted first: a listener may never see a connection closed at once
         (let ((client (http-backend-async::tcp-connect-nb
                        "127.0.0.1" (usocket:get-local-port server))))
           (setf peer (usocket:socket-accept server :element-type '(unsigned-byte 8)))
           (http-backend-async::close-socket client)
           ;; a blocking read on its own thread: WAIT-FOR-INPUT does not
           ;; report the end of a connection on Windows
           (let ((reader (stack-concurrency:make-thread
                          (lambda ()
                            (handler-case (read-byte (usocket:socket-stream peer) nil :end)
                              (error () :end)))
                          :name "pending-connect peer")))
             (ok (eq :end (%join reader 3)) "the peer sees the close")))
      (when peer (usocket:socket-close peer))
      (usocket:socket-close server))))
