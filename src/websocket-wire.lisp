(in-package #:http-backend-async)

;;; The code that calls fast-websocket, and the HTTP/2 stream a WebSocket runs on
;;; (#184). A system of its own, http-backend-async/ws: ENSURE-FAST-WEBSOCKET
;;; loads it.

(defclass async-h2-ws-stream (http2/client:client-stream
                              http2/core:header-collecting-mixin
                              async-h2-ws-payload-mixin)
  ()
  (:documentation "Queues DATA for RFC 6455 parsing."))

(defmethod http2/core:apply-data-frame ((stream async-h2-ws-stream) data start end)
  (loop for i from start below end
        do (vector-push-extend (aref data i) (h2-ws-payload stream)))
  ;; Credit the octets back at once (#152): without WINDOW_UPDATE the peer
  ;; stopped after 64 KiB. The payload is bounded by *WS-MAX-MESSAGE-OCTETS*
  ;; instead.
  (%h2-write-window-update stream (- end start)))

(defmethod http2/core:process-end-headers :after (connection (stream async-h2-ws-stream))
  (declare (ignore connection))
  (setf (h2-ws-got-headers-p stream) t))

(defmethod http2/core:peer-ends-http-stream :after ((stream async-h2-ws-stream))
  (setf (h2-ws-peer-ended-p stream) t))

(defun %compose-ws-frame (data type code)
  (fast-websocket:compose-frame data :type type :code code :masking t))

(defun %make-ws-frame-parser (&rest options)
  (apply #'fast-websocket:make-parser (fast-websocket:make-ws)
         :require-masking nil options))
