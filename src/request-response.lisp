(in-package #:http-backend-async)

;;; One request in flight, continued: from response headers to the caller. The
;;; HTTP/1.1 parser's hooks, the response object, redirects, the end of a body.

(define-request-step %req-decode-body (raw headers*)
  "(values BODY HEADERS) of RAW, the octets or body stream that came with HEADERS*,
   after its content codings (unless the request keeps them)."
  (apply-response-content-encoding raw headers*
                                   :decompress (http-request-decompress request)
                                   :limits limits))

(define-request-step %req-make-response (status headers* body* set-cookies
                                         &key history-for-final trailers)
  (let ((res (make-instance 'http-response
                            :status status
                            :headers headers*
                            :body body*
                            :url (quri:render-uri uri)
                            :cookies set-cookies
                            :history history-for-final
                            :http-version negotiated-version
                            :request request)))
    (when trailers
      (setf (response-trailers res) trailers))
    res))

(define-request-step %req-merge-cookies (headers*)
  (merge-response-cookies cookie-jar (quri:render-uri uri) headers*))

(define-request-step %req-will-redirect-p (status headers*)
  (and (gethash "location" headers*)
       (redirect-status-p status)
       (< redirect-hops max-redirects)))

(define-request-step %req-http1-keeps-alive-p (headers*)
  "HTTP/1.x: the response lets its connection carry another request. A
   close-delimited one never does: its body ended with the connection (#89),
   even an HTTP/1.1 answer without Connection: close."
  (and http
       (not (funcall close-delimited-fn))
       (response-keeps-alive-p headers* (fast-http:http-version http))))

;;; ---------------------------------------------------------------------------
;;; HTTP/1.1: the parser and its hooks

(define-request-step %req-reset-parser ()
  (multiple-value-bind (h hd b f p set-body headers-done-fn close-delimited)
      (make-response-accumulator
       :on-headers (lambda (http-obj headers*)
                     (declare (ignore http-obj))
                     (%req-on-response-headers st headers*))
       :no-body-p (string-equal (string method) "HEAD")
       :streamed-body-p want-stream-p
       :limits limits)
    (declare (ignore headers-done-fn))
    (setf http h hdrs hd body b finishedp f parse! p
          set-body-fn set-body
          close-delimited-fn close-delimited
          body-feed nil
          streaming-final-p nil
          read-paused-p nil
          reuse-ok-p nil)))

(define-request-step %req-on-response-headers (headers*)
  (let ((status (fast-http:http-status http)))
    (when (and want-stream-p
               (not streaming-final-p)
               (not (%req-will-redirect-p st status headers*)))
      (%req-begin-stream-body st status headers*))))

(define-request-step %req-begin-stream-body (status headers*)
  "Switch parser body sink to ASYNC-BODY-INPUT-STREAM and deliver."
  (let ((set-cookies (%req-merge-cookies st headers*)))
    (setf reuse-ok-p (and keep-alive-p (%req-http1-keeps-alive-p st headers*))
          body-feed (make-async-body-input-stream
                     :on-space (lambda () (%req-unpause-threadsafe st #'%req-unpause-read)))
          (async-request-body-feed handle) body-feed
          streaming-final-p t)
    (funcall set-body-fn
             (lambda (data start end)
               (async-body-feed body-feed data :start start :end end)
               (when (async-body-full-p body-feed)
                 (setf read-paused-p t)
                 (when-let ((io (async-request-io-handle handle)))
                   (ignore-errors (update-io event-backend io :none))
                   (setf io-dir :none)))))
    (multiple-value-bind (app-stream headers**) (%req-decode-body st body-feed headers*)
      (%req-deliver-stream
       st (%req-make-response st status headers** app-stream set-cookies
                              :history-for-final (reverse history))))))

(define-request-step %req-unpause-threadsafe (unpause)
  "ON-SPACE runs on the body reader's thread: call the step UNPAUSE on the loop."
  (unless (async-request-canceled-p handle)
    (%req-call-on-loop st (lambda () (funcall unpause st)))))

(define-request-step %req-unpause-read ()
  (when read-paused-p
    (%req-touch st)
    (setf read-paused-p nil)
    (%req-next-tick st (lambda ()
                         (unless (or (async-request-canceled-p handle)
                                     (eq phase :reconnect))
                           (%req-arm-io st :read)
                           (%req-do-read st))))))

;;; ---------------------------------------------------------------------------
;;; A response read whole: redirect or deliver

(define-request-step %req-end-stream-body ()
  "The streamed body is in whole. The connection goes back to the pool before
   the reader sees the end: its next request finds it there (#211)."
  (unwind-protect (%req-complete st)
    (when body-feed
      (async-body-eof body-feed))))

(define-request-step %req-finish-response ()
  (cond
    (streaming-final-p (%req-end-stream-body st))
    (t
     (let ((set-cookies (%req-merge-cookies st hdrs)))
       (multiple-value-bind (body* headers*)
           (%req-decode-body st (coerce body '(simple-array (unsigned-byte 8) (*))) hdrs)
         (%req-follow-redirect st (fast-http:http-status http) headers* body*
                               set-cookies))))))

(define-request-step %req-follow-redirect (status headers* body* set-cookies &key trailers)
  "Send the next hop when the response redirects, else deliver it."
  (let* ((location (gethash "location" headers*))
         (redirect-p (and location (redirect-status-p status) (plusp max-redirects))))
    (cond
      ((and redirect-p (>= redirect-hops max-redirects))
       (%req-fail st (make-condition
                      'http-redirect-error
                      :message (format nil "exceeded max-redirects (~D)" max-redirects))))
      (t
       (setf reuse-ok-p (and keep-alive-p
                             (or (eq negotiated-version :http/2)
                                 (%req-http1-keeps-alive-p st headers*))))
       (cond
         (redirect-p
          (push (%req-make-response st status headers* body* set-cookies) history)
          (incf redirect-hops)
          (failing-as ((%req-fail st) http-redirect-error http-error)
            (%req-next-hop st status location)))
         (t
          (%req-succeed st (%req-make-response st status headers* body* set-cookies
                                               :history-for-final (reverse history)
                                               :trailers trailers))))))))

(define-request-step %req-next-hop (status location)
  "Point the state at LOCATION, then release this hop's connection and connect."
  (let ((next (resolve-redirect-uri uri location))
        (hop-reuse reuse-ok-p)
        (hop-https https)
        (hop-idle-timeout (keep-alive-timeout hdrs)))
    (when (and stream-body-p
               (redirect-keeps-body-p status method))
      (error 'http-protocol-error
             :message
             "cannot replay streamed request body on redirect"))
    (multiple-value-bind (m u h b ho po https?)
        (prepare-redirect-hop status uri next method body-octets
                              headers cookie-jar ae)
      ;; the socket being released belongs to the old origin
      (setf previous-pool-key pool-key*)
      (setf method m
            uri u
            body-octets b
            body-stream-src nil
            stream-body-p nil
            chunked-p nil
            chunk-frame nil
            host ho
            port po
            https https?
            scheme (if https? "https" "http")
            wpos 0
            phase :reconnect)
      ;; This hop's own route (#82): its proxy, asked again for
      ;; the new URL, what to dial, absolute-form or CONNECT,
      ;; its pool key. Then its request: Proxy-Authorization
      ;; only on an absolute-form hop to the proxy, never
      ;; inside a tunnel to the origin.
      (setf route (hop-route (resolve-proxy proxy-cfg uri) uri)
            pool-key* (%req-pool-key st)
            headers (add-proxy-authorization h route)
            req-octets (build-request-octets
                        method uri headers body-octets
                        :absolute-p (route-absolute-form-p route)
                        :keep-alive keep-alive-p))
      (%req-reset-parser st)
      (%req-next-tick
       st (lambda ()
            (unless (async-request-canceled-p handle)
              ;; Prefer pool release over hard close when
              ;; the redirect hop can reuse the socket.
              (%req-release-or-close st :key previous-pool-key
                                        :reuse hop-reuse
                                        :conn-https hop-https
                                        :idle-timeout hop-idle-timeout)
              (setf (async-request-canceled-p handle) nil)
              (%req-do-connect st)))))))

(define-request-step %req-pool-key ()
  "The pool key of ROUTE for this client's TLS options and loop."
  (loop-pool-key (concatenate 'string (route-pool-key route) (first tls-opts))
                 event-loop))

;;; ---------------------------------------------------------------------------
;;; Strict TLS EOF (#94)

(define-request-step %req-ragged-close-delimited-p ()
  "This HTTPS body was close-delimited and its connection ended without a
   close_notify."
  (and strict-tls-eof-p https tls
       (funcall close-delimited-fn)
       (tls-session-ragged-eof-p tls)))

(define-request-step %req-fail-ragged-eof ()
  "Fail with TLS-RAGGED-EOF-ERROR. A body read whole goes with it as the
   response it would have been, for the CONTINUE restart; a streamed one is
   already the caller's."
  (%req-fail
   st (make-condition
       'tls-ragged-eof-error
       :octets response-octets-seen
       :response
       (unless streaming-final-p
         (let ((set-cookies (%req-merge-cookies st hdrs)))
           (multiple-value-bind (body* headers*)
               (%req-decode-body st (coerce body '(simple-array (unsigned-byte 8) (*))) hdrs)
             (%req-make-response st (fast-http:http-status http) headers* body*
                                 set-cookies
                                 :history-for-final (reverse history))))))))
