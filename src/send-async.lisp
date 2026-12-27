(in-package #:http-backend-async)

;;; SEND-ASYNC: build a request's state, then its header block and body, and start
;;; it on the event loop.

(defun %make-request-state (client request event-backend event-loop on-response on-error)
  (let* ((uri (quri:uri (http-request-url request)))
         (proxy-cfg (effective-proxy-config request client))
         ;; Usocket path (dexador-usocket): URL or NIL (direct).
         ;; SYSTEM-AUTOMATIC-P / PAC/WPAD is WinHTTP-only — ignored here.
         (proxy-url (resolve-proxy proxy-cfg uri))
         (pool (effective-connection-pool client))
         ;; CARRIED: the caller's cl+ssl global context when a blocking SEND
         ;; brought it to the I/O thread (#123). It keeps its connections
         ;; in a pool of their own.
         (carried (%carried-tls-context)))
    (multiple-value-bind (host port scheme) (%uri-host-port uri)
      (multiple-value-bind (connect-limit read-limit) (%phase-timeouts request client)
        (%make-send-state
         :client client
         :request request
         :event-backend event-backend
         :event-loop event-loop
         :on-response on-response
         :on-error on-error
         :want-stream-p (http-request-want-stream request)
         :uri uri
         :method (http-request-method request)
         :host host
         :port port
         :scheme scheme
         :max-redirects (or (http-request-max-redirects request)
                            (http-client-max-redirects client)
                            5)
         :proxy-cfg proxy-cfg
         :pool pool
         :strict-tls-eof-p (client-strict-tls-eof-p client)
         :tls-opts (list (concatenate 'string (client-pool-tag client)
                                      (%objects-pool-tag (and carried (list carried))))
                         (or (client-tls-option client :tls-context) carried)
                         (client-tls-option client :tls-peer-check)
                         carried)
         :limits (loop for key in '(:max-response-header-octets :max-interim-responses
                                    :max-response-body-octets :max-content-codings)
                       append (list key (client-response-limit client key)))
         :https (string-equal scheme "https")
         :verify (http-client-verify client)
         :handle (make-instance 'async-request-handle
                                :event-backend event-backend
                                :event-loop event-loop)
         :cookie-jar (resolve-cookie-jar client request :url (http-request-url request))
         :ae (accept-encoding-header-value (http-request-accept-encoding request))
         :route (hop-route proxy-url uri)
         :keep-alive-p (not (null pool))
         :retry-any-method-p (client-retry-stale-non-idempotent-p client)
         :version-pref (effective-http-version client request)
         :connect-limit connect-limit
         :read-limit read-limit)))))

(defun %set-header (name value headers)
  "HEADERS with NAME as VALUE, in place of any it had."
  (acons name value (remove name headers :key #'car :test #'string-equal)))

(define-request-step %req-build-headers ()
  "The first hop's HEADERS, all but those its body adds."
  (setf headers (inject-auth-range-headers
                 (merge-headers
                  (protect-headers (http-client-headers client))
                  (protect-headers (http-request-headers request)))
                 :auth (effective-auth client request)
                 :range (http-request-range request)))
  (when ae
    (setf headers (%set-header "accept-encoding" ae headers)))
  (unless (assoc "host" headers :test #'string-equal)
    (setf headers (acons "host" (host-header-value host port scheme) headers)))
  ;; Cleartext HTTP via proxy: Proxy-Authorization (dexador).
  (setf headers (add-proxy-authorization headers route))
  (setf headers (inject-cookie-header headers cookie-jar (quri:render-uri uri)))
  ;; Credentials travel as SECRETs: frames and conditions below
  ;; print them redacted; the wire step REVEALs them (#54).
  (setf headers (protect-headers headers)))

(define-request-step %req-build-body ()
  "The first hop's body, the headers it adds, and REQ-OCTETS."
  (multiple-value-bind (content extra-headers content-length)
      (%prepare-body request)
    (loop for (name . value) in extra-headers
          do (setf headers (%set-header name value headers)))
    (cond
      ((streamp content)
       (setf body-stream-src content
             stream-body-p t
             chunked-p (null content-length))
       (setf headers (remove "content-length" headers :key #'car :test #'string-equal))
       (cond
         (content-length
          (setf headers (acons "content-length" (princ-to-string content-length) headers)))
         ((not (assoc "transfer-encoding" headers :test #'string-equal))
          (setf headers (acons "transfer-encoding" "chunked" headers))))
       (setf req-octets (build-request-header-octets
                         method uri headers
                         :chunked-p chunked-p
                         :content-length content-length
                         :absolute-p (route-absolute-form-p route)
                         :keep-alive keep-alive-p)))
      (t
       (setf body-octets (or content #())
             req-octets (build-request-octets
                         method uri headers body-octets
                         :absolute-p (route-absolute-form-p route)
                         :keep-alive keep-alive-p))))))

(define-request-step %req-arm-total-timeout ()
  (let ((total (%timeout-seconds request client)))
    (when total
      (setf (async-request-timer-handle handle)
            (sleep* event-backend event-loop total
                    :callback
                    (lambda ()
                      (%req-fail st (make-condition
                                     'http-timeout-error
                                     :message
                                     (format nil "request timed out after ~,1F s (~A)"
                                             total (quri:uri-host uri))))))))))

(define-request-step %req-start ()
  "Dial, unless the token was canceled before this turn (#191)."
  (let ((token (http-request-token request)))
    (if (and token (event-protocol:cancel-token-canceled-p token))
        (%req-fail st (event-protocol:cancel-token-reason token))
        (%req-do-connect st))))

(defmethod send-async ((backend async-backend) client request
                       &key callback error-callback)
  (multiple-value-bind (event-backend event-loop) (%ensure-event-context)
    (let* ((st (%make-request-state client request event-backend event-loop
                                    (or callback (constantly nil))
                                    (or error-callback #'error)))
           (handle (%ss-handle st)))
      (setf (%ss-pool-key* st) (%req-pool-key st))
      (%req-build-headers st)
      (%req-build-body st)
      (%req-reset-parser st)
      (with-event-backend (event-backend)
        (with-event-loop-var (event-loop)
          (%req-arm-total-timeout st)
          (when (%req-watchdog-tick st)
            (%req-touch st)
            (%req-arm-idle-watchdog st (%req-watchdog-tick st)))
          (when-let ((token (http-request-token request)))
            (%watch-token handle token (lambda (reason) (%req-abort-from-token st reason))))
          (defer event-backend event-loop (lambda () (%req-start st)))))
      handle)))
