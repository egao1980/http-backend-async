(in-package #:http-backend-async)

;;; One request in flight, continued: its stream on an H2-MUX (h2-mux.lisp).

(define-request-step %req-hand-socket-to-mux (mux)
  "MUX now owns the socket. The armed IO handle goes with it
   (re-registering a live fd in the same tick upsets libev)."
  (when (and io-cell (async-request-io-handle handle))
    (setf (car io-cell)
          (h2-mux-adopt-io mux (async-request-io-handle handle) io-dir)))
  (setf io-cell nil
        io-dir nil
        (async-request-io-handle handle) nil
        (async-request-socket handle) nil
        (async-request-tls-stream handle) nil
        sock nil
        tls nil
        fd nil))

(define-request-step %req-make-mux (received)
  "A new H2-MUX for the connection that just negotiated h2 (its session writes the
   client preface + SETTINGS, RFC 9113 §3.4). It takes over the socket."
  (let* ((pump (make-instance 'async-h2-pump-stream))
         (session (make-async-h2-session
                   pump
                   :stream-class 'async-h2-streaming-client-stream)))
    (when received
      ;; what the origin sent in the same packet as the proxy's reply
      (h2-pump-feed-in pump received))
    (let ((mux (make-h2-mux sock :tls tls
                                 :session session :pump pump
                                 :event-backend event-backend
                                 :event-loop event-loop
                                 :pool pool
                                 :key (h2-pool-key pool-key*))))
      (%req-hand-socket-to-mux st mux)
      mux)))

(define-request-step %req-begin-h2 (&key mux received)
  "Open this request's stream on MUX, or on a new H2-MUX for this connection.
   HEADERS go out at once; the mux drives the socket from here on. A pooled MUX
   that fails the open is dropped and the request dials."
  (unless (ensure-http2)
    (return-from %req-begin-h2
      (%req-fail st (make-condition 'http-version-not-available
                                    :requested version-pref
                                    :negotiated nil
                                    :message "http2 system not loadable"))))
  (let ((fresh (null mux)))
    (when fresh
      (setf mux (%req-make-mux st received)))
    (%req-touch st)
    (setf negotiated-version :http/2
          phase :h2
          h2-callback-finished-p nil
          h2-req-end-p nil
          streamed-response nil
          (fill-pointer h2-body-buf) 0
          response-octets-seen 0)
    (ensure-http-version-available version-pref negotiated-version
                                   :backend-name "async")
    ;; Stream uploads: HEADERS without END_STREAM, DATA as we read.
    (handler-case
        (setf h2-req-stream
              (h2-mux-open-stream mux
                                  (lambda (condition) (%req-on-h2-error st condition))
                                  (lambda () (%req-send-h2-body st))
                                  method uri headers
                                  :end-stream (not stream-body-p)
                                  :body (if stream-body-p nil body-octets))
              h2-mux mux)
      (serious-condition (e)
        (cond
          (fresh
           (h2-mux-close mux)
           (%req-fail st (make-condition 'http-connection-error
                                         :message (%h2-condition-message e))))
          (t
           (pool-discard pool mux)
           (%req-do-connect st)))
        (return-from %req-begin-h2 nil)))
    (when (typep h2-req-stream 'async-h2-stream-hooks)
      (setf (h2-stream-on-headers h2-req-stream)
            (lambda (stream) (%req-on-h2-headers st stream))
            (h2-stream-on-data h2-req-stream)
            (lambda (data start end) (%req-on-h2-data st data start end))
            (h2-stream-on-end h2-req-stream)
            (lambda (stream) (%req-on-h2-end st stream))))
    (setf (async-request-cancel-hook handle)
          (lambda ()
            (%req-call-on-loop
             st (lambda ()
                  (when h2-mux
                    (%req-release-h2-stream st t))))))
    (%req-install-pipe-wake st)
    (h2-mux-repool mux)
    (h2-mux-kick mux)))

(define-request-step %req-on-h2-error (condition)
  (if (%req-stale-pooled-p st)
      (%req-retry-on-fresh-connection st)
      (%req-fail st condition)))

;;; ---------------------------------------------------------------------------
;;; A streamed upload

(define-request-step %req-send-h2-body ()
  "Send one DATA chunk from the request stream/pipe. T if bytes queued."
  (when (or (not stream-body-p) h2-req-end-p (null h2-req-stream)
            (null h2-mux))
    (return-from %req-send-h2-body nil))
  (let* ((pipe-p (http-body-pipe-p body-stream-src))
         (n (cond
              ((not pipe-p) (read-sequence body-read-buf body-stream-src))
              ((http-body-pipe-listen body-stream-src)
               (http-body-pipe-read-available body-stream-src body-read-buf
                                              0 (length body-read-buf)))
              (t (return-from %req-send-h2-body nil)))))
    (cond
      ((plusp n)
       (h2-write-data nil h2-req-stream (subseq body-read-buf 0 n) :end-stream nil)
       t)
      ((or (not pipe-p) (http-body-pipe-eof-p body-stream-src))
       (h2-write-data nil h2-req-stream #() :end-stream t)
       (setf h2-req-end-p t
             stream-body-p nil)
       t))))

(define-request-step %req-install-pipe-wake ()
  (when (http-body-pipe-p body-stream-src)
    (setf (body-pipe-on-data body-stream-src)
          (lambda ()
            (%req-call-on-loop
             st (lambda ()
                  (unless (or (async-request-canceled-p handle) (null h2-mux))
                    (h2-mux-kick h2-mux))))))))

;;; ---------------------------------------------------------------------------
;;; The stream's hooks

(define-request-step %req-on-h2-headers (h2-stream)
  (%req-touch st)
  (setf response-octets-seen 1)
  (multiple-value-bind (status headers*) (h2-streaming-status-headers h2-stream)
    (let ((set-cookies (%req-merge-cookies st headers*)))
      (when (and want-stream-p
                 (not streaming-final-p)
                 (not (%req-will-redirect-p st status headers*)))
        (%req-begin-h2-stream-body st status headers* set-cookies)))))

(define-request-step %req-begin-h2-stream-body (status headers* set-cookies)
  "Deliver headers + Gray body; DATA frames feed the queue."
  (setf reuse-ok-p keep-alive-p
        body-feed (make-async-body-input-stream
                   :on-space (lambda () (%req-unpause-threadsafe st #'%req-unpause-h2)))
        (async-request-body-feed handle) body-feed
        streaming-final-p t)
  (multiple-value-bind (app-stream headers**) (%req-decode-body st body-feed headers*)
    (setf streamed-response
          (%req-make-response st status headers** app-stream set-cookies
                              :history-for-final (reverse history)))
    (%req-deliver-stream st streamed-response)))

(define-request-step %req-unpause-h2 ()
  "The body queue drained: send the held WINDOW_UPDATE credit."
  (%req-touch st)
  (setf read-paused-p nil)
  (when h2-req-stream
    (h2-stream-release-window h2-req-stream))
  (when h2-mux
    (h2-mux-kick h2-mux)))

(define-request-step %req-on-h2-data (data start end)
  (%req-touch st)
  (cond
    (streaming-final-p
     (async-body-feed body-feed data :start start :end end)
     ;; Backpressure is per stream: hold its WINDOW_UPDATE so the
     ;; peer stops; the shared socket keeps reading other streams.
     (when (and body-feed (async-body-full-p body-feed))
       (setf read-paused-p t)
       (when h2-req-stream
         (setf (h2-stream-hold-window-p h2-req-stream) t))))
    (t
     ;; A body read whole stops at its limit (#154): fail this
     ;; request; the mux and its other streams go on.
     (let ((max (getf limits :max-response-body-octets)))
       (cond
         ((async-request-canceled-p handle) nil)
         ((and max (> (+ (length h2-body-buf) (- end start)) max))
          (%req-fail st (make-condition 'http-response-too-large
                                        :limit-name :max-response-body-octets
                                        :limit max
                                        :detail "body over the limit"
                                        :message "body over the limit")))
         (t (h2-buf-append h2-body-buf data start end)))))))

(define-request-step %req-on-h2-end (h2-stream)
  (setf h2-callback-finished-p t)
  (let ((trailers (h2-streaming-trailers-table h2-stream)))
    (cond
      (streaming-final-p
       (when streamed-response
         (setf (response-trailers streamed-response) trailers))
       (when body-feed
         (async-body-eof body-feed))
       (%req-complete st))
      ((not (async-request-canceled-p handle))
       (handler-case
           (multiple-value-bind (status headers*) (h2-streaming-status-headers h2-stream)
             (let ((set-cookies (%req-merge-cookies st headers*)))
               (multiple-value-bind (body* headers*)
                   (%req-decode-body
                    st (coerce (copy-seq h2-body-buf) '(simple-array (unsigned-byte 8) (*)))
                    headers*)
                 (%req-follow-redirect st status headers* body* set-cookies
                                       :trailers trailers))))
         ;; over a limit (#154), an unknown coding: this request fails, the
         ;; mux's other streams go on
         (http-error (e) (%req-fail st e)))))))
