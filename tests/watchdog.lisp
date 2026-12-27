(in-package #:http-backend-async/tests)

;;; #78: a CI job hung until its 15-minute cancel and left no log of which
;;; test it was in. The watchdog gives each test a deadline of
;;; *WATCHDOG-LIMIT* s (HTTP_ASYNC_TEST_DEADLINE, default 60; the slowest
;;; test takes ~30 s in CI). A known slow test raises its own with
;;; WATCHDOG-ALLOW. Past it, the watchdog prints the test's name and (SBCL)
;;; every thread's backtrace. In CI (CI=true, or
;;; HTTP_ASYNC_TEST_DEADLINE_EXIT=1) it then exits the process with status 3,
;;; so a hang ends the job in a minute with a report. It never unwinds a test
;;; thread: exit is an abort that runs no other thread's code (cl-stack#464).
;;; When the report hangs too, a child kills the process 30 s later (#218).

(defun %env-seconds (name default)
  (let ((v (process-protocol:environment-variable name)))
    (or (and v (parse-integer v :junk-allowed t)) default)))

(defvar *watchdog-limit*
  (%env-seconds "HTTP_ASYNC_TEST_DEADLINE"
                ;; old name, from #117
                (%env-seconds "HTTP_ASYNC_TEST_WATCHDOG" 60))
  "Seconds one test may run before the watchdog reports it.")

(defvar *watchdog-exit*
  (flet ((on (name) (member (process-protocol:environment-variable name) '("1" "true") :test #'equal)))
    (and (or (on "HTTP_ASYNC_TEST_DEADLINE_EXIT") (on "CI")) t))
  "True: after the report, exit the process with status 3.")

(defvar *watchdog-test-limit* nil
  "The running test's own deadline (WATCHDOG-ALLOW), or NIL.")

(defvar *watchdog-output* *error-output*)
(defvar *watchdog-test-start* nil)
(defvar *watchdog-reported* nil)
(defvar *watchdog-stats* nil)
(defvar *watchdog-stop* nil)
(defvar *watchdog-thread* nil)

(defun %watchdog-test-name ()
  "Labels of the running test, read from rove's stats object."
  (or (and *watchdog-stats*
           (ignore-errors (rove/core/stats:stats-context-labels *watchdog-stats*)))
      "(unknown test)"))

(defun %kill-if-hung (seconds)
  "Start a child that kills this process unless it ended within SECONDS: the
report can hang with the rest of the image (#218). POSIX only."
  (when (uiop:os-unix-p)
    (ignore-errors
      (uiop:launch-program
       (list "/bin/sh" "-c"
             (format nil "i=0; while [ $i -lt ~D ]; do sleep 1; kill -0 $PPID 2>/dev/null || exit 0; i=$((i+1)); done; kill -9 $PPID"
                     seconds))))))

(defun %watchdog-report (seconds)
  (let ((out *watchdog-output*))
    (format out "~&;; WATCHDOG: test ~S still running after ~D s~%"
            (%watchdog-test-name) seconds)
    (finish-output out)
    (dolist (th (stack-concurrency:all-threads))
      (format out "~&;; thread ~S~%" (stack-concurrency:thread-name th))
      #+sbcl
      (unless (eq th (stack-concurrency:current-thread))
        ;; prints and returns: no unwind in the target thread
        (ignore-errors
          (stack-concurrency:interrupt-thread
           th (lambda ()
                (ignore-errors (sb-debug:print-backtrace :count 40 :stream out :from :interrupted-frame))))))
      (sleep 0.2))
    (finish-output out)))

(defun %watchdog-main ()
  (loop until *watchdog-stop*
        do (sleep 1)
           (let ((start *watchdog-test-start*)
                 (limit (or *watchdog-test-limit* *watchdog-limit*)))
             (when (and start (not (eql start *watchdog-reported*)))
               (let ((secs (floor (- (get-internal-real-time) start)
                                  internal-time-units-per-second)))
                 (when (> secs limit)
                   (setf *watchdog-reported* start)
                   (when *watchdog-exit*
                     (%kill-if-hung 30))
                   (ignore-errors (%watchdog-report secs))
                   (when *watchdog-exit*
                     (format *watchdog-output*
                             "~&;; WATCHDOG: test deadline (~D s) passed: exiting~%"
                             limit)
                     (finish-output *watchdog-output*)
                     ;; abort: no unwind, no exit hooks, no thread joins
                     (uiop:quit 3 nil))))))))

(defun %watchdog-start ()
  "Mark the running test's start; start the watchdog thread if needed."
  (setf *watchdog-test-start* (get-internal-real-time)
        *watchdog-test-limit* nil
        *watchdog-stats* rove/core/stats:*stats*)
  (unless (and *watchdog-thread* (stack-concurrency:thread-alive-p *watchdog-thread*))
    (setf *watchdog-stop* nil
          *watchdog-thread* (stack-concurrency:make-thread #'%watchdog-main
                                                           :name "http-backend-async test watchdog"))))

(defun watchdog-allow (seconds)
  "Let the running test take up to SECONDS (a known slow case: say why)."
  (setf *watchdog-test-limit* seconds))

(defhook watchdog-mark :before
  (%watchdog-start))

(teardown
  (setf *watchdog-stop* t)
  (when *watchdog-thread*
    (ignore-errors (bt:join-thread *watchdog-thread*))
    (setf *watchdog-thread* nil)))

(deftest watchdog-reports-a-test-past-its-deadline
  ;; report only here: never exit from the suite's own check
  (let ((out (make-string-output-stream))
        (saved (list *watchdog-exit* *watchdog-output*)))
    (unwind-protect
         (progn
           (setf *watchdog-exit* nil *watchdog-output* out)
           ;; also run alone (RUN-TEST runs no hooks)
           (%watchdog-start)
           (watchdog-allow 1)
           (sleep 3.5))
      (setf *watchdog-test-limit* nil)
      (destructuring-bind (exit output) saved
        (setf *watchdog-exit* exit *watchdog-output* output)))
    (let ((text (get-output-stream-string out)))
      (ok (search "WATCHDOG: test" text) "report printed")
      (ok (search "watchdog-reports-a-test-past-its-deadline" text :test #'char-equal)
          "names the test")
      (ok (search "test watchdog" text) "lists the threads")
      (ng (search "exiting" text) "no exit when *WATCHDOG-EXIT* is false"))))
