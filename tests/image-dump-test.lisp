(in-package #:http-backend-async/tests)

;;; #114: a Lisp that made a blocking request (the shared I/O group's thread
;;; runs) saves its image, and the saved image makes requests again. Both
;;; steps run in child Lisps: tests/fixtures/image-dump-save.lisp and
;;; image-dump-restore.lisp.

(defun %bare-readable-p (form)
  "True when a bare child Lisp can READ FORM back: conses of CL and keyword
   symbols, strings, numbers and pathnames only (#188)."
  (typecase form
    (cons (and (%bare-readable-p (car form)) (%bare-readable-p (cdr form))))
    (symbol (member (symbol-package form)
                    (list (find-package :keyword) (find-package :common-lisp))))
    ((or string number pathname) t)
    (t nil)))

(defun %child-asdf-config ()
  "This image's ASDF configuration for a child Lisp: what it initialized its
   source registry and output translations with (NIL: the defaults, which
   the child reads from the same environment). A part the child cannot read,
   such as cl-repo's (:FUNCTION CL-REPO-FASL-KEY:TRANSLATE-OUTPUT), goes as
   NIL (#188)."
  (mapcar (lambda (p) (and (%bare-readable-p p) p))
          (list asdf:*source-registry-parameter* asdf:*output-translations-parameter*)))

(defun %child-lisp-command (script &optional image)
  "Command loading SCRIPT in a batch child: this Lisp, or the saved executable
   IMAGE. NIL on a Lisp the test does not drive."
  (declare (ignorable script image))
  #+sbcl (append (if image
                     (list (namestring image))
                     (list (namestring sb-ext:*runtime-pathname*)
                           "--core" (namestring sb-ext:*core-pathname*)))
                 (list "--noinform" "--non-interactive" "--no-sysinit" "--no-userinit"
                       "--load" (namestring script)))
  #+ccl (append (if image
                    (list (namestring image))
                    (list (first ccl:*command-line-argument-list*)
                          "--image-name" (namestring ccl:*heap-image-name*)))
                (list "--no-init" "--batch" "--load" (namestring script)
                      "--eval" "(ccl:quit 0)"))
  #-(or sbcl ccl) nil)

(defun %run-child (command env)
  "→ exit code, stdout, stderr of COMMAND."
  (stack-process:run command :env env :output :string :error-output :string
                             :timeout 120))

(defun %child-ok (what code out err)
  "T when the child exited 0; else print its output's tail for the log."
  (or (eql 0 code)
      (progn (format t "~&~A exit ~A~%stdout: ~A~%stderr: ~A~%" what code
                     (subseq out (max 0 (- (length out) 1500)))
                     (subseq err (max 0 (- (length err) 3000))))
        nil)))

(deftest image-saves-after-a-request
  "#114: save-lisp-and-die after a blocking request (no I/O thread left
   running), then the restored image starts a new shared group."
  ;; #203: saving alone can take a minute on Windows. Allow both
  ;; 120-second child deadlines plus time for setup and cleanup.
  (watchdog-allow 300)
  (let ((save (asdf:system-relative-pathname
               "http-backend-async" "tests/fixtures/image-dump-save.lisp"))
        (restore (asdf:system-relative-pathname
                  "http-backend-async" "tests/fixtures/image-dump-restore.lisp")))
    (if (null (%child-lisp-command save))
        (skip "saves images on SBCL and CCL only")
        (let ((*http-fixture-handler* nil)
              (*http-fixture-keep-alive* nil))
          (with-fixture (fixture http-fixture)
            (declare (ignore fixture))
            (uiop:with-temporary-file (:pathname image :type (if (uiop:os-windows-p) "exe" "image"))
              (let ((env (list (cons "HBA_IMAGE_ASDF"
                                     (with-standard-io-syntax
                                         (prin1-to-string (%child-asdf-config))))
                               (cons "HBA_IMAGE_URL" (fixture-url "/ok"))
                               (cons "HBA_IMAGE_PATH" (namestring image)))))
                (multiple-value-bind (code out err)
                    (%run-child (%child-lisp-command save) env)
                  (ok (%child-ok "save" code out err) "the Lisp that made a request saves")
                  (ok (search "first: 200" out) "first request"))
                (multiple-value-bind (code out err)
                    (%run-child (%child-lisp-command restore image) env)
                  (ok (%child-ok "restore" code out err) "the saved image runs")
                  (ok (search "second: 200" out) "request from the saved image")))))))))
