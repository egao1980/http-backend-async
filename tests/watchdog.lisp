(in-package #:http-backend-async/tests)

;;; #78: a CI job hung until its 15-minute cancel and left no log of which
;;; test it was in. The watchdog only reports: once a test runs longer than
;;; *WATCHDOG-LIMIT* s it prints that test's name and (SBCL) every thread's
;;; backtrace. It never stops or unwinds a test (cl-stack#464).

(defvar *watchdog-limit*
  (let ((v (uiop:getenv "HTTP_ASYNC_TEST_WATCHDOG")))
    (or (and v (parse-integer v :junk-allowed t)) 180))
  "Seconds one test may run before the watchdog reports it.")

(defvar *watchdog-output* *error-output*)
(defvar *watchdog-test-start* nil)
(defvar *watchdog-reported* nil)
(defvar *watchdog-stats* nil)
(defvar *watchdog-stop* nil)
(defvar *watchdog-thread* nil)

(defun %watchdog-test-name ()
  "Labels of the running test, read from rove's stats object."
  (let ((fn (find-symbol "STATS-CONTEXT-LABELS" :rove/core/stats)))
    (or (and fn *watchdog-stats*
             (ignore-errors (funcall fn *watchdog-stats*)))
        "(unknown test)")))

(defun %watchdog-report (seconds)
  (let ((out *watchdog-output*))
    (format out "~&;; WATCHDOG: test ~S still running after ~D s~%"
            (%watchdog-test-name) seconds)
    (dolist (th (bt:all-threads))
      (format out "~&;; thread ~S~%" (bt:thread-name th))
      #+sbcl
      (unless (eq th (bt:current-thread))
        ;; prints and returns: no unwind in the target thread
        (ignore-errors
          (sb-thread:interrupt-thread
           th (lambda ()
                (ignore-errors (sb-debug:print-backtrace :count 25 :stream out))))))
      (sleep 0.2))
    (finish-output out)))

(defun %watchdog-main ()
  (loop until *watchdog-stop*
        do (sleep 1)
           (let ((start *watchdog-test-start*))
             (when (and start (not (eql start *watchdog-reported*)))
               (let ((secs (floor (- (get-internal-real-time) start)
                                  internal-time-units-per-second)))
                 (when (> secs *watchdog-limit*)
                   (setf *watchdog-reported* start)
                   (ignore-errors (%watchdog-report secs))))))))

(defhook watchdog-mark :before
  (setf *watchdog-test-start* (get-internal-real-time)
        *watchdog-stats* (let ((s (find-symbol "*STATS*" :rove/core/stats)))
                           (and s (boundp s) (symbol-value s))))
  (unless (and *watchdog-thread* (bt:thread-alive-p *watchdog-thread*))
    (setf *watchdog-stop* nil
          *watchdog-thread* (bt:make-thread #'%watchdog-main
                                            :name "http-backend-async test watchdog"))))

(teardown
  (setf *watchdog-stop* t)
  (when *watchdog-thread*
    (ignore-errors (bt:join-thread *watchdog-thread*))
    (setf *watchdog-thread* nil)))
