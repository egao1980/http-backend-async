;;;; Child Lisp of image-dump-test (#114): load the backend, make one
;;;; blocking request on the shared I/O group, save the image.
;;;; HBA_IMAGE_ASDF: (source-registry output-translations) of the parent.
;;;; HBA_IMAGE_URL: a URL answering 200. HBA_IMAGE_PATH: where to save.

(require "asdf")

(destructuring-bind (registry translations)
    (let ((*read-eval* nil))
      (read-from-string (uiop:getenv "HBA_IMAGE_ASDF")))
  (asdf:initialize-source-registry registry)
  (asdf:initialize-output-translations translations))

(defvar cl-user::*event-backend*
  (if (equal (uiop:getenv "HTTP_ASYNC_EVENT_BACKEND") "libev") "libev" "libuv"))

(asdf:load-system (format nil "event-backend-~A" cl-user::*event-backend*))
(asdf:load-system "http-backend-async")

(setf http-backend-async:*event-backend-maker*
      (uiop:find-symbol* (format nil "MAKE-~:@(~A~)-BACKEND" cl-user::*event-backend*)
                         (format nil "EVENT-BACKEND-~:@(~A~)" cl-user::*event-backend*))
      http-protocol:*http-backend* (http-backend-async:make-async-backend))

(format t "~&first: ~D~%"
        (http-protocol:response-status
         (http:request :get (uiop:getenv "HBA_IMAGE_URL") :timeout 10)))
(finish-output)

(uiop:dump-image (uiop:getenv "HBA_IMAGE_PATH"))
