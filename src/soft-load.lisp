(in-package #:http-backend-async)

;;; Serialize publication of optional HTTP/2 and WebSocket classes (#107).
;;; HTTP-PROTOCOL:TRY-LOAD-HTTP-SYSTEM coordinates actual ASDF operations
;;; with content-coding probes across HTTP backends.

(defvar *soft-load-guard*
  (stack-concurrency:make-recursive-lock :name "http-backend-async optional classes")
  "Protects this backend's lazy class definitions and availability flags.")

(defmacro with-soft-load-lock (() &body body)
  `(stack-concurrency:with-lock (*soft-load-guard*)
     ,@body))

(defun soft-load-system (name)
  "Load an optional HTTP dependency under the shared HTTP protocol lock."
  (http-protocol:try-load-http-system name))
