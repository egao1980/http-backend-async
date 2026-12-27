(in-package #:http-backend-async/tests)

;;; #204: CCL (1.14 and older) links the closures of a LABELS without telling
;;; its ephemeral GC. When a collection (another thread's allocation is enough)
;;; runs while they are made, a closure can keep the old address of a sibling
;;; defined AFTER it: a BOGUS object, a memory fault or a wrong function later.
;;; References to siblings defined before it are safe. The request and WebSocket
;;; state machines are top-level functions for that reason; this test keeps it so
;;; on every Lisp, by reading the source.

(defun %function-reference-p (form name)
  "T when FORM calls the function NAME or takes #'NAME."
  (and (consp form)
       (or (eq (car form) name)
           (and (eq (car form) 'function) (consp (cdr form)) (eq (cadr form) name))
           (loop for rest = form then (cdr rest)
                 while (consp rest)
                   thereis (%function-reference-p (car rest) name)))))

(defun %forward-references (form)
  "((FROM . TO) …): each local function in a LABELS of FORM that refers to one
   defined after it."
  (when (consp form)
    (append
     (when (and (eq (car form) 'labels) (consp (cdr form)) (listp (cadr form))
                (every #'consp (cadr form)))
       (loop for ((from . definition) . later) on (cadr form)
             append (loop for (to) in later
                          when (%function-reference-p definition to)
                            collect (cons from to))))
     (loop for rest = form then (cdr rest)
           while (consp rest)
           append (%forward-references (car rest))))))

(defun %source-forms (file)
  (let ((*package* (find-package '#:http-backend-async)))
    (with-open-file (in file :external-format :utf-8)
      (loop for form = (read in nil in)
            until (eq form in)
            when (and (consp form) (eq (first form) 'in-package))
              do (setf *package* (find-package (second form)))
            collect form))))

(deftest forward-reference-scan
  (ok (equal '((a . b))
             (%forward-references '(defun f () (labels ((a () (b)) (b () 1)) (a)))))
      "a call of a later sibling")
  (ok (equal '((a . b))
             (%forward-references '(labels ((a () (list #'b)) (b () (a))) (a))))
      "#' of a later sibling")
  (ok (null (%forward-references '(labels ((a () (a)) (b () (a) #'a)) (b))))
      "itself and earlier siblings"))

(deftest no-labels-closures-that-refer-forward
  (let ((files (uiop:directory-files
                (asdf:system-relative-pathname "http-backend-async" "src/") "*.lisp")))
    (ok (find "websocket" files :key #'pathname-name :test #'equal)
        "the source files are there")
    (dolist (file files)
      (let ((found (%forward-references (%source-forms file))))
        (ok (null found) (format nil "~A~@[: ~S~]" (pathname-name file) found))))))
