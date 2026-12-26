(in-package #:http-backend-async)

;;; The code that calls the http2 library (#184). A system of its own,
;;; http-backend-async/http2: ENSURE-HTTP2 loads it, so HTTP/2 stays optional and
;;; every name below is read as a public symbol of http2.

(defclass async-h2-client-connection (http2/client:vanilla-client-connection)
  ((enable-connect-protocol-p :initform nil :accessor h2-enable-connect-protocol-p)
   ;; http2 raises GO-AWAY from the frame reader and leaves no flag to query.
   ;; DO-GOAWAY records it here so the pool can refuse the session.
   (goaway-p :initform nil :accessor h2-connection-goaway-p))
  (:documentation "Client connection that records SETTINGS_ENABLE_CONNECT_PROTOCOL (RFC
8441) and whether the peer has sent GOAWAY."))

(defclass async-h2-client-stream (http2/client:client-stream
                                  http2/core:header-collecting-mixin
                                  http2/core:body-collecting-mixin)
  ()
  (:documentation "Header and body collectors; no utf8 / gzip mixins (content codings
are ours)."))

(defclass async-h2-streaming-client-stream (http2/client:client-stream
                                            http2/core:header-collecting-mixin
                                            async-h2-stream-hooks)
  ())

(defmethod http2/core:set-peer-setting ((connection async-h2-client-connection)
                                        (name (eql :enable-connect-protocol))
                                        value)
  (setf (h2-enable-connect-protocol-p connection) (plusp value)))

(defmethod http2/core:do-goaway ((connection async-h2-client-connection)
                                 error-code last-stream-id debug-data)
  (declare (ignore error-code last-stream-id debug-data))
  (setf (h2-connection-goaway-p connection) t)
  (call-next-method))

(defmethod http2/core:peer-ends-http-stream ((stream async-h2-client-stream))
  (signal 'h2-stream-finished :stream stream))

(defmethod http2/core:apply-data-frame ((stream async-h2-streaming-client-stream)
                                        data start end)
  (%h2-streaming-apply-data stream data start end))

(defmethod http2/core:process-end-headers :after
    (connection (stream async-h2-streaming-client-stream))
  (declare (ignore connection))
  (%h2-streaming-end-headers stream))

(defmethod http2/core:peer-ends-http-stream ((stream async-h2-streaming-client-stream))
  (%h2-streaming-peer-ends stream))

;;; Connection

(defmethod h2-frame-header-parser ((connection http2/core:http2-connection))
  #'http2/core:parse-frame-header)

(defmethod %h2-connection-streams ((connection http2/core:http2-connection))
  (http2/core:get-streams connection))

(defmethod h2-connection-max-streams ((connection http2/core:http2-connection))
  (http2/core:get-peer-max-concurrent-streams connection))

(defmethod h2-open-stream ((connection http2/core:http2-connection) fields end-stream)
  (http2/core:open-http2-stream connection fields
                                :end-stream end-stream :end-headers t))

;;; Stream

(defmethod h2-send-data-frame ((stream http2/core:http2-stream-minimal) octets end-stream)
  (http2/core:write-data-frame stream octets :end-stream end-stream))

(defmethod h2-cancel-stream ((stream http2/core:http2-stream-minimal))
  (ignore-errors (http2/core:write-rst-stream-frame stream http2/core:+cancel+))
  (ignore-errors (http2/core:close-http2-stream stream 'cancelled)))

(defmethod %h2-write-window-update ((stream http2/core:http2-stream-minimal) nbytes)
  (when (plusp nbytes)
    (http2/core:write-window-update-frame (http2/core:get-connection stream) nbytes)
    (http2/core:write-window-update-frame stream nbytes)))

(defmethod %h2-stream-window ((stream http2/core:http2-stream-minimal))
  (max 0 (http2/core:available-window-size stream)))

(defmethod h2-stream-status ((stream http2/client:client-stream))
  (http2/client:get-status stream))

(defmethod h2-stream-fields ((stream http2/core:header-collecting-mixin))
  (http2/core:get-headers stream))

;;; Conditions

(defmethod h2-error-stream ((condition http2/core:http-stream-error))
  (http2/core:get-stream condition))

(defmethod %h2-condition-message ((condition http2/core:http2-condition))
  "Named, not printed: some report functions of http2 read unbound slots (memory
   fault under safety 0)."
  (format nil "HTTP/2 ~(~A~)" (type-of condition)))

(defmethod %h2-condition-message ((condition http2/core:decompression-failed))
  "With the error that broke inside the header block."
  (let ((inner (ignore-errors (http2/core:get-internal-error condition))))
    (if (and (typep inner 'condition) (not (eq inner condition)))
        (format nil "~A: ~A" (call-next-method) (%h2-condition-message inner))
        (call-next-method))))

(setf *http2-loaded* t)
