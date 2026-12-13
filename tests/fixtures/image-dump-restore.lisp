;;;; Loaded by the image image-dump-save.lisp saved (#114): one more blocking
;;;; request, on a shared I/O group the restored image starts again.

(format t "~&second: ~D~%"
        (http-protocol:response-status
         (http:request :get (uiop:getenv "HBA_IMAGE_URL") :timeout 10)))
(finish-output)
(uiop:quit 0)
