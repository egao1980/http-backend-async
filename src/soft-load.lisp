(in-package #:http-backend-async)

;;; Optional systems loaded on first use (http2/client, fast-websocket; the
;;; content codings are plain dependencies since #120). ASDF is not
;;; thread-safe, and the first requests may come from several threads at
;;; once (#107): every such load runs under one recursive lock,
;;; http-protocol's *CODING-PROBE-LOCK* when it has one (0.5.2,
;;; http-protocol#69), so its content-coding probe and these never run ASDF
;;; together.

(defvar *soft-load-lock*
  (let ((s (find-symbol "*CODING-PROBE-LOCK*" :http-protocol)))
    (if (and s (boundp s))
        (symbol-value s)
        (bt:make-recursive-lock "http-backend-async soft loads")))
  "Recursive lock around every ASDF call this backend makes at run time.")

(defmacro with-soft-load-lock (() &body body)
  `(bt:with-recursive-lock-held (*soft-load-lock*)
     ,@body))

(defun soft-load-system (name)
  "Load the system NAME when it is installed. → T when it is loaded, NIL when
   it is absent or fails to load. Under *SOFT-LOAD-LOCK*."
  (with-soft-load-lock ()
    (or (asdf:component-loaded-p name)
        (handler-case
            (and (asdf:find-system name nil)
                 (asdf:load-system name)
                 t)
          (error () nil)))))
