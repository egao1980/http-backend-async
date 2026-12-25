(in-package #:http-backend-async/tests)

;;; #101: CCL 1.14's arm64 compiler cannot compile a closure over 30 or more
;;; values ("vinsn immediate 260 (shift 0) out of range for operand class
;;; :SIMM9"). SEND-ASYNC's LABELS close over every variable bound around
;;; them, so the request's mutable state lives in one SEND-STATE, reached
;;; through SYMBOL-MACROLET. These tests read SEND-ASYNC's source and keep the
;;; variables its closures can capture under that limit on every Lisp, not
;;; only on the one whose compiler fails.

(defparameter +closure-value-limit+ 30
  "CCL 1.14 arm64 compiles closures over at most 29 values.")

(defun %send-async-form ()
  "SEND-ASYNC's DEFMETHOD form, read from src/backend.lisp."
  (let ((*package* (find-package '#:http-backend-async))
        (*read-eval* nil))
    (with-open-file (in (asdf:system-relative-pathname "http-backend-async"
                                                       "src/backend.lisp"))
      (loop for form = (read in nil in)
            until (eq form in)
            when (and (consp form)
                      (eq (first form) 'defmethod)
                      (eq (second form) 'http-protocol:send-async))
              return form))))

(defun %lambda-list-variables (lambda-list)
  (loop for item in lambda-list
        unless (member item lambda-list-keywords)
          collect (let ((head (if (consp item) (first item) item)))
                    (if (consp head) (second head) head))))

(defun %binding-names (bindings)
  (mapcar (lambda (b) (if (consp b) (first b) b)) bindings))

(defun %variables-around-labels (form)
  "Variables bound between SEND-ASYNC's lambda list and its SYMBOL-MACROLET,
   and the SYMBOL-MACROLET form."
  (let ((vars (%lambda-list-variables (third form)))
        (body (last (cdddr form))))
    (loop
      (let ((f (first body)))
        (case (and (consp f) (first f))
          ((let let*)
           (setf vars (append vars (%binding-names (second f)))
                 body (last (cddr f))))
          (multiple-value-bind
           (setf vars (append vars (second f))
                 body (last (cdddr f))))
          (symbol-macrolet (return (values vars f)))
          ;; #180: the slots' SYMBOL-MACROLET comes from WITH-SEND-STATE
          (http-backend-async::with-send-state
              (return (values vars (macroexpand-1 f))))
          (t (return (values vars nil))))))))

(deftest send-async-closure-budget
  (let ((form (%send-async-form)))
    (ok form "SEND-ASYNC is in src/backend.lisp")
    (multiple-value-bind (vars macrolet) (%variables-around-labels form)
      (ok macrolet "the request state is reached through SYMBOL-MACROLET")
      (ok (< (length (remove-duplicates vars)) (- +closure-value-limit+ 5))
          (format nil "~D variables around SEND-ASYNC's closures (limit ~D, with room): ~S"
                  (length vars) +closure-value-limit+ vars))
      (testing "each state name is a SEND-STATE slot"
        (dolist (m (second macrolet))
          (destructuring-bind (name (accessor object)) m
            (ok (and (fboundp accessor)
                     (string= (format nil "%SS-~A" (symbol-name name))
                              (symbol-name accessor))
                     (member object vars))
                (format nil "~S → ~S" name accessor))))))))

(deftest closure-limit-compiles-here
  ;; The shape the limit is about: one closure over 40 values. Fails on CCL
  ;; 1.14 arm64 (fixed after 1.14, Clozure/ccl 873d392); documents the Lisp
  ;; this suite runs on.
  (let* ((names (loop for i below 40 collect (make-symbol (format nil "V~D" i))))
         (ok (ignore-errors
              (compile nil `(lambda ,names (lambda () (list ,@names)))))))
    #+(and ccl arm64)
    (if ok
        (pass "this CCL compiles a closure over 40 values")
        (skip "this CCL cannot compile a closure over 30+ values (CCL 1.14 arm64)"))
    #-(and ccl arm64)
    (ok ok "a closure over 40 values compiles")))
