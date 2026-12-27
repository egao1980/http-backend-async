(in-package #:http-backend-async)

;;; One request in flight, continued: the phases that move octets. Connect (or
;;; take a pooled connection), proxy and TLS handshakes, write, read; %REQ-ON-IO
;;; runs the current one.

;;; ---------------------------------------------------------------------------
;;; A connection: pooled, a stream on a busy one, or dialed

(define-request-step %req-do-connect ()
  (multiple-value-bind (conn kind)
      (acquire-pooled-connection pool pool-key* event-loop
                                 :https https
                                 :version-pref version-pref)
    (case kind
      (:h2 (%req-adopt-pooled-h2 st conn))
      (:http/1.1 (%req-adopt-pooled st conn))
      (t
       (unless (%req-wait-for-h2-stream st)
         (%req-dial-origin st))))))

(define-request-step %req-adopt-pooled (conn)
  "Reuse CONN for the next HTTP/1.1 request (skip TCP/TLS/proxy)."
  (setf sock (async-conn-socket conn)
        tls (async-conn-tls conn)
        https (async-conn-https-p conn)
        (async-request-socket handle) sock
        (async-request-tls-stream handle) tls
        fd (socket-fd sock)
        from-pool-p t
        phase :write
        io-dir nil)
  (%req-arm-io st :write)
  (%req-kick st))

(define-request-step %req-adopt-pooled-h2 (conn)
  "Open this request's stream on a pooled H2-MUX (no preface).
   A mux that cannot take it is dropped from the pool; dial."
  (cond
    ((not (typep conn 'h2-mux))
     (pool-discard pool conn)
     (%req-do-connect st))
    ((h2-mux-ready-for-stream-p conn)
     (setf from-pool-p t)
     (%req-begin-h2 st :mux conn))
    (t
     (unless (or (eq (h2-mux-state conn) :dead)
                 (h2-mux-usable-p conn))
       (pool-discard pool conn))
     (%req-do-connect st))))

(define-request-step %req-wait-for-h2-stream ()
  "Every pooled HTTP/2 connection to this origin is full: queue for a stream on
   one of them (FIFO, bounded) instead of dialing. T when queued; the slot or the
   timeout resumes us. A request waits at most once, then dials."
  (let ((full (and pool (not h2-waited-p)
                   (request-may-use-h2-pool-p https version-pref)
                   (find-full-h2-mux pool (h2-pool-key pool-key*) event-loop))))
    (when (and full
               (h2-mux-wait-for-stream
                full
                (lambda (mux)
                  (unless (async-request-canceled-p handle)
                    (if mux
                        (%req-adopt-pooled-h2 st mux)
                        (%req-do-connect st))))))
      (setf h2-waited-p t))))

(define-request-step %req-dial-origin (&optional addresses)
  "Connect to the route's host, or to ADDRESSES of it: the ones a refused connect
   left untried."
  (failing-as ((%req-fail st) http-connection-error http-error)
    (when (and (route-absolute-form-p route)
               (http2-prior-knowledge-p version-pref scheme))
      (error 'http-version-not-available
             :requested :http/2
             :negotiated nil
             :message "no cleartext HTTP/2 through an HTTP proxy"))
    (multiple-value-bind (usock status untried)
        (tcp-connect-nb (route-host route) (route-port route)
                        :addresses (or addresses
                                       (and (eq (route-form route) :direct)
                                            (client-connect-addresses client (route-host route))))
                        :timeout connect-limit
                        :on-async (lambda (usock condition)
                                    (%req-on-async-connect st usock condition)))
      (setf phase :connecting
            untried-addresses untried)
      (unless (eq status :async)
        (%req-adopt-dialed-socket st usock status)))))

(define-request-step %req-on-async-connect (usock condition)
  "TCP-CONNECT-NB's worker thread (Lisps without a nonblocking connect,
   #139): hop onto the loop; a request that already failed (its connect
   timeout) closes the late socket."
  (%req-call-on-loop
   st (lambda ()
        (cond
          ((or (async-request-canceled-p handle)
               (not (eq phase :connecting)))
           (close-socket usock))
          (condition
           (%req-fail st (if (typep condition 'http-error)
                             condition
                             (make-condition 'http-connection-error
                                             :message (princ-to-string condition)))))
          (t
           (failing-as ((%req-fail st) http-connection-error http-error)
             (%req-adopt-dialed-socket st usock :connected)))))))

(define-request-step %req-adopt-dialed-socket (usock status)
  (setf sock usock
        (async-request-socket handle) sock
        fd (socket-fd sock)
        from-pool-p nil
        phase :connecting
        tunnel nil)
  (ecase status
    (:connected (%req-on-connected st))
    (:pending (%req-arm-io st :write))))

(define-request-step %req-connect-failed (condition)
  "The pending connect ended with CONDITION: dial the host's next address, if one
   is left (#223). The request timer keeps running."
  (cond
    ((null untried-addresses) (%req-fail st condition))
    (t
     (when-let ((io (async-request-io-handle handle)))
       (ignore-errors (cancel event-backend io))
       (setf (async-request-io-handle handle) nil))
     (ignore-errors (close-socket sock))
     (setf io-dir nil
           io-cell nil
           sock nil
           (async-request-socket handle) nil
           fd nil
           phase :reconnect)
     (%req-next-tick st (lambda ()
                          (unless (async-request-canceled-p handle)
                            (%req-dial-origin st untried-addresses)))))))

(define-request-step %req-on-connected ()
  (set-socket-nonblocking sock t)
  (cond
    ((eq (route-form route) :socks5)
     (%req-begin-handshake
      st (make-socks5-handshake host port
                                :remote-dns (route-remote-dns-p route)
                                :user (route-user route)
                                :password (route-password route))))
    ((and (route-tls-p route) (null tls))
     ;; https:// proxy: TLS to it before any octet of CONNECT or the request,
     ;; verified against the proxy's host name (curl, urllib3; #53). The
     ;; handshake comes back here with TLS set.
     (setf tls (make-tls-session fd (route-host route)
                                 :verify verify
                                 :alpn-protocols '("http/1.1")
                                 :context (fourth tls-opts))
           (async-request-tls-stream handle) tls
           phase :proxy-tls-hs)
     (%req-arm-io st :write)
     (%req-kick st))
    ((eq (route-form route) :connect)
     (%req-begin-handshake
      st (make-connect-handshake
          host port
          :proxy-authorization (make-secret
                                (proxy-authorization-value
                                 (route-user route) (route-password route)))
          :max-reply-octets (getf limits :max-response-header-octets))))
    (t (%req-begin-origin-io st))))

;;; ---------------------------------------------------------------------------
;;; Proxy and TLS handshakes

(define-request-step %req-begin-handshake (handshake)
  (setf tunnel handshake
        phase :handshake)
  (%req-arm-io st :write)
  (%req-kick st))

(define-request-step %req-do-handshake ()
  "Drive TUNNEL, the proxy's handshake; then start on the origin. Inside the
   TLS session of an https:// proxy when there is one (#53)."
  (failing-as ((%req-fail st) http-connection-error http-error)
    (loop
      (let ((out (handshake-output tunnel)))
        (if out
            (multiple-value-bind (pos done want)
                (%req-write-octets st out (handshake-sent tunnel) (length out))
              (setf (handshake-sent tunnel) pos)
              (cond
                (want (%req-arm-tls-want st want) (return))
                ((not done) (%req-arm-io st :write) (return))
                (t (setf (handshake-output tunnel) nil)
                   (%req-arm-io st :read))))
            (multiple-value-bind (n want)
                (transport-read-octets tls sock recv-buf)
              (cond
                (want (%req-arm-tls-want st want) (return))
                ((null n) (%req-arm-io st :read) (return))
                ((eq :done (handshake-feed tunnel recv-buf n))
                 (return (%req-begin-origin-io st))))))))))

(define-request-step %req-begin-origin-io ()
  "After TCP (and optional SOCKS), start TLS or HTTP write."
  (cond
    ((http2-prior-knowledge-p version-pref scheme)
     ;; h2c (RFC 9113 §3.3): the preface goes out at once. The mux takes over
     ;; the armed IO handle, so arm it first (a connect may be instant).
     (%req-arm-io st :write)
     (%req-begin-h2 st :received (and tunnel (handshake-input tunnel))))
    (https
     (setf tls (if (and (route-tls-p route) tls)
                   ;; TLS to the origin inside the proxy's TLS tunnel (#53)
                   (make-tunneled-tls-session
                    tls host
                    :verify verify
                    :alpn-protocols (alpn-offer version-pref)
                    ;; the client's TLS options, as for a direct origin (#127)
                    :context (second tls-opts)
                    :peer-check (third tls-opts))
                   (make-tls-session
                    fd host
                    :verify verify
                    :alpn-protocols (alpn-offer version-pref)
                    :context (second tls-opts)
                    :peer-check (third tls-opts)))
           (async-request-tls-stream handle) tls
           phase :tls-hs)
     (%req-arm-io st :write)
     (%req-kick st))
    (t
     (setf negotiated-version :http/1.1
           phase :write)
     (%req-arm-io st :write)
     (%req-kick st))))

(define-request-step %req-do-tls-hs ()
  (ecase (tls-handshake-step tls)
    (:want-read (%req-arm-io st :read))
    (:want-write (%req-arm-io st :write))
    (:done
     (if (eq phase :proxy-tls-hs)
         ;; TLS to the https:// proxy is up, its certificate checked against
         ;; its host name: CONNECT or the request go inside it (#53)
         (%req-on-connected st)
         (%req-on-origin-tls st)))))

(define-request-step %req-on-origin-tls ()
  "TLS to the origin is up: go on with the protocol ALPN chose."
  (setf negotiated-version (or (http-version-from-alpn (tls-selected-alpn tls)) :http/1.1))
  (handler-case
      (ensure-http-version-available version-pref negotiated-version :backend-name "async")
    (http-version-not-available (e)
      (return-from %req-on-origin-tls (%req-fail st e))))
  (cond
    ((eq negotiated-version :http/2)
     (%req-begin-h2 st))
    (t
     (setf phase :write)
     (%req-arm-io st :write)
     (%req-do-write st))))

;;; ---------------------------------------------------------------------------
;;; HTTP/1.1: write the request, read the response

(define-request-step %req-write-octets (octets from to)
  "Write OCTETS[FROM:TO]. Returns (values new-pos done-p want)."
  (when (and (route-tls-p route) (null tls))
    ;; Never: an https:// proxy only ever sees octets inside TLS (#53).
    (error 'http-tls-error
           :message "refusing a cleartext write to an https:// proxy"))
  (multiple-value-bind (n want)
      (transport-write-octets tls sock octets from to)
    (cond
      ((null n) (values from nil want))
      ((zerop n) (values from nil nil))
      (t
       (let ((pos (+ from n)))
         (values pos (>= pos to) nil))))))

(define-request-step %req-load-next-chunk ()
  "Fill CHUNK-FRAME from BODY-STREAM-SRC; at its end the terminator (chunked) or NIL."
  (let ((n (read-sequence body-read-buf body-stream-src)))
    (setf wpos 0
          chunk-frame (cond
                        ((plusp n)
                         (if chunked-p
                             (make-chunk-frame body-read-buf :end n)
                             (subseq body-read-buf 0 n)))
                        (chunked-p +chunked-terminator+)
                        (t nil)))))

(define-request-step %req-begin-read ()
  "The request is written whole: wait for the response."
  (setf phase :read)
  (%req-arm-io st :read))

(define-request-step %req-do-write ()
  "Write headers (+ optional body vector), or streamed body."
  (loop
    (cond
      ;; 1) headers / full materialized request
      ((and req-octets (< wpos (length req-octets)))
       (multiple-value-bind (pos done want)
           (%req-write-octets st req-octets wpos (length req-octets))
         (setf wpos pos)
         (cond
           (want (return (%req-arm-tls-want st want)))
           ((not done) (return))
           ((not stream-body-p)
            (setf replay-octets req-octets
                  req-octets nil)
            (return (%req-begin-read st)))
           (t
            (setf req-octets nil)))))
      ((not stream-body-p)
       (return (%req-begin-read st)))
      ;; 2) stream body (chunked frames or raw length-delimited)
      ((not (or chunk-frame (%req-load-next-chunk st)))
       (return (%req-begin-read st)))
      (t
       (multiple-value-bind (pos done want)
           (%req-write-octets st chunk-frame wpos (length chunk-frame))
         (setf wpos pos)
         (cond
           (want (return (%req-arm-tls-want st want)))
           ((not done) (return))
           (t
            (let ((last-p (eq chunk-frame +chunked-terminator+)))
              (setf chunk-frame nil)
              (when last-p
                (return (%req-begin-read st)))))))))))

(define-request-step %req-do-read ()
  (loop
    (when read-paused-p
      (return))
    (multiple-value-bind (n want)
        (transport-read-octets tls sock recv-buf)
      (cond
        ((null n)
         (when want (%req-arm-tls-want st want))
         (return))
        ((and (zerop n) (%req-stale-pooled-p st))
         (return (%req-retry-on-fresh-connection st)))
        ((zerop n)
         (return (%req-on-eof st)))
        (t
         (incf response-octets-seen n)
         (when (%req-parse st n)
           (return (%req-finish-response st))))))))

(define-request-step %req-on-eof ()
  ;; an empty octet vector (fast-http rejects a T vector #())
  (funcall parse! (make-array 0 :element-type '(unsigned-byte 8)))
  (cond
    ((not (funcall finishedp))
     ;; Typed (#64): HTTP-RETRY resends an idempotent
     ;; request whose response was cut off.
     (%req-fail st (make-condition 'http-incomplete-response
                                   :octets response-octets-seen)))
    ((%req-ragged-close-delimited-p st)
     (%req-fail-ragged-eof st))
    (t (%req-finish-response st))))

(define-request-step %req-parse (n)
  "Feed RECV-BUF[0:N] to the parser. True once the response is whole."
  (handler-case
      (funcall parse! recv-buf :end n)
    (fast-http:fast-http-error (e)
      ;; Only the parser's own errors are a parse failure; a body
      ;; sink's or a header hook's error (and an HTTP-ERROR such as a
      ;; refused transfer coding) is signalled as it is.
      ;; Keep raw bytes: reuse bugs (pooled sockets)
      ;; show up as mid-stream parses.
      (error 'http-protocol-error
             :message
             (format nil "response parse failed (pooled=~A n=~D): ~A; bytes: ~S"
                     from-pool-p n e
                     (encoding-protocol:decode-utf-8-lenient recv-buf :end (min n 160)))))))

;;; ---------------------------------------------------------------------------
;;; The IO callback

(define-request-step %req-on-io (status &optional code)
  ;; (STATUS &optional CODE), like every IO callback: libuv calls
  ;; (:ERROR code) on a failed poll. A one-argument callback made
  ;; that call itself fail, libuv only warned, and the request
  ;; never completed (#62).
  (when (or (async-request-canceled-p handle)
            (eq phase :reconnect))
    (return-from %req-on-io nil))
  (%req-touch st)
  (when (eq status :error)
    ;; The poll itself failed (libuv: the peer reset the socket).
    ;; On a stale pooled socket that is the same as EOF before
    ;; the response.
    (return-from %req-on-io
      (if (and (member phase '(:write :read)) (%req-stale-pooled-p st))
          (%req-retry-on-fresh-connection st)
          (let ((condition (make-condition
                            (if (member phase '(:tls-hs :proxy-tls-hs))
                                'http-tls-error
                                'http-connection-error)
                            :message (poll-error-message code))))
            (if (eq phase :connecting)
                (%req-connect-failed st condition)
                (%req-fail st condition))))))
  (handler-case
      (ecase phase
        (:connecting
         (when (handler-case (tcp-connect-finish sock)
                 (http-connection-error (e)
                   (%req-connect-failed st e)
                   nil))
           (%req-on-connected st)))
        (:handshake (%req-do-handshake st))
        ((:proxy-tls-hs :tls-hs) (%req-do-tls-hs st))
        (:h2 nil)
        (:write (%req-do-write st))
        (:read (%req-do-read st)))
    (http-error (e)
      (if (and (typep e 'http-connection-error)
               (member phase '(:write :read))
               (%req-stale-pooled-p st))
          (%req-retry-on-fresh-connection st)
          (%req-fail st e)))
    (serious-condition (e)
      ;; ECONNRESET / EPIPE on a pooled socket the server
      ;; already closed: same as EOF before the response.
      (if (and (member phase '(:write :read)) (%req-stale-pooled-p st))
          (%req-retry-on-fresh-connection st)
          (%req-fail st (make-condition
                         (if (or https tls) 'http-tls-error 'http-connection-error)
                         :message (princ-to-string e)))))))
