(in-package #:http-backend-async)

;;; Async TLS on cl-stack-ssl's client handshake surface (its OpenSSL; no
;;; cl+ssl internals, #131). Socket BIO on a nonblocking FD, or two memory
;;; BIOs inside an https proxy tunnel; SSL_connect / SSL_read / SSL_write
;;; driven by event-protocol:register-io (WANT_READ / WANT_WRITE).

(defun ensure-tls ()
  "TLS is ready: cl-stack-ssl, and through it cl+ssl, load with this system.
   Kept for callers (CI hooks) that call it before the first request."
  t)

(defun %verify-arg (verify)
  (cond ((null verify) nil)
        ((eq verify t) :required)
        (t verify)))

(defstruct (tls-session (:constructor %make-tls-session))
  handle    ; SSL* (cl-stack-ssl's client handshake surface)
  host
  verify
  (alpn nil) ; negotiated ALPN protocol string or NIL
  (peer-check nil) ; function (der host) run after verification, or NIL
  (handshake-done-p nil :type boolean)
  (io nil)  ; shareable octets SSL_read / SSL_write go through
  ;; Tunneled session (TLS inside TLS: an https origin through an https://
  ;; proxy, #53). The SSL* reads and writes two memory BIOs; TRANSPORT, the
  ;; TLS session to the proxy, carries their ciphertext. NIL: socket BIO.
  (transport nil)
  (rbio nil)          ; BIO* the SSL* reads ciphertext from (owned by the SSL*)
  (wbio nil)          ; BIO* the SSL* writes ciphertext to (owned by the SSL*)
  (out nil)           ; ciphertext drained from WBIO, not yet through TRANSPORT
  (out-pos 0 :type fixnum)
  (written nil)       ; SSL_write count whose ciphertext still waits in OUT
  (scratch nil)       ; shareable octets for BIO_read / BIO_write
  ;; T once a read met the end of the connection without a TLS close_notify
  ;; alert (a "ragged" EOF, #94): the peer, or anyone on the path, closed
  ;; TCP. A clean close_notify leaves it NIL.
  (ragged-eof-p nil :type boolean))

(defconstant +tls-buffer-size+ 16384
  "Octets of a session's SSL_read / SSL_write and BIO buffers: one TLS record.")

(defun %tls-buffer ()
  (cffi:make-shareable-byte-vector +tls-buffer-size+))

(defun %new-ssl (context host alpn-protocols)
  "A client SSL* on CONTEXT (default cl+ssl's global one) with SNI HOST and
   ALPN-PROTOCOLS offered. A retried SSL_write may pass a buffer the GC
   moved."
  (cl+ssl:ensure-initialized)
  (let ((handle (handler-case
                    (cl-stack-ssl:ssl-new (or context (cl-stack-ssl:current-global-context)))
                  (cl-stack-ssl:ssl-io-error (e)
                    (error 'http-tls-error :message (format nil "SSL_new failed: ~A" e))))))
    (handler-case
        (progn
          (when host
            (cl-stack-ssl:ssl-set-hostname handle host))
          (when alpn-protocols
            (cl-stack-ssl:ssl-set-alpn-protocols handle alpn-protocols))
          (cl-stack-ssl:ssl-set-mode handle cl-stack-ssl:+ssl-mode-accept-moving-write-buffer+)
          handle)
      (error (e)
        (ignore-errors (cl-stack-ssl:ssl-free handle))
        (error 'http-tls-error
               :message (format nil "TLS setup failed for ~A: ~A" host e))))))

(defun tls-selected-alpn (session)
  "ALPN protocol selected after handshake, or NIL."
  (or (tls-session-alpn session)
      (when (and session (tls-session-handle session))
        (ignore-errors
          (cl-stack-ssl:ssl-selected-alpn-protocol (tls-session-handle session))))))

;;; #123: a blocking SEND runs on the client's I/O thread, which does not see
;;; the caller's dynamic binding of cl+ssl's global context
;;; (CL+SSL:WITH-GLOBAL-CONTEXT). The caller's value travels with the request.

(defvar *carried-tls-context* nil
  "The caller's cl+ssl global context (SSL_CTX), bound on the I/O thread
   around the start of a blocking request (%CAPTURE-SPECIALS), or NIL.")

(defun %caller-tls-context ()
  "cl+ssl's global context as this thread sees it."
  (cl-stack-ssl:current-global-context))

(defun %carried-tls-context ()
  "The context a request started now carries: the caller's
   *CARRIED-TLS-CONTEXT* when it is not this thread's own global context,
   else NIL (use the global one, read when the session is made)."
  (let ((ctx *carried-tls-context*))
    (and ctx (not (eq ctx (%caller-tls-context))) ctx)))

(defun make-tls-session (fd host &key (verify t) (alpn-protocols '("h2" "http/1.1"))
                                   context peer-check)
  "Create SSL* + socket BIO on nonblocking FD. Does not run handshake.

   ALPN-PROTOCOLS — list of protocol names offered (RFC 7301), default prefer h2.
   CONTEXT — SSL_CTX to make the session from (its trust store, client
   certificate), default cl+ssl's global one. PEER-CHECK — function of the
   server certificate's DER octets and HOST, called after verification."
  (ensure-tls)
  (let ((handle (%new-ssl context host alpn-protocols)))
    (handler-case
        (progn
          (cl-stack-ssl:ssl-set-fd handle fd)
          (cl-stack-ssl:ssl-set-connect-state handle)
          (%make-tls-session :handle handle
                             :host host
                             :verify (%verify-arg verify)
                             :peer-check peer-check
                             :io (%tls-buffer)))
      (error (e)
        (ignore-errors (cl-stack-ssl:ssl-free handle))
        (error 'http-tls-error
               :message (format nil "TLS setup failed for ~A: ~A" host e))))))

(defun tls-peer-certificate-der (session)
  "DER octets of the certificate the peer of SESSION sent, or NIL."
  (values (cl-stack-ssl:ssl-peer-certificate (tls-session-handle session))))

(defun %new-memory-bio ()
  "A fresh memory BIO (BIO_s_mem). Empty, a read returns -1 with the retry
   flag set: the SSL* sees WANT_READ, not EOF."
  (handler-case (cl-stack-ssl:make-memory-bio)
    (cl-stack-ssl:ssl-io-error (e)
      (error 'http-tls-error :message (format nil "BIO_new(BIO_s_mem) failed: ~A" e)))))

(defun make-tunneled-tls-session (transport host &key (verify t) (alpn-protocols '("h2" "http/1.1")) context peer-check)
  "TLS to HOST inside TRANSPORT, an established TLS-SESSION: an https origin
   through the CONNECT tunnel of an https:// proxy (TLS inside TLS, #53), as
   urllib3 does. The SSL* reads and writes two memory BIOs and TRANSPORT
   carries their ciphertext, so the proxy relays octets it cannot read.
   VERIFY, ALPN-PROTOCOLS, CONTEXT and PEER-CHECK as for MAKE-TLS-SESSION:
   the certificate is checked against HOST, the origin. Does not run the
   handshake.

   The session's :WANT-READ / :WANT-WRITE are those of TRANSPORT's socket;
   TLS-CLOSE closes TRANSPORT too."
  (check-type transport tls-session)
  (let ((handle (%new-ssl context host alpn-protocols)))
    (handler-case
        (let ((rbio (%new-memory-bio))
              (wbio (%new-memory-bio)))
          ;; The SSL* owns both BIOs from here: SSL_free frees them.
          (cl-stack-ssl:ssl-set-bio handle rbio wbio)
          (cl-stack-ssl:ssl-set-connect-state handle)
          (%make-tls-session :handle handle
                             :host host
                             :verify (%verify-arg verify)
                             :peer-check peer-check
                             :io (%tls-buffer)
                             :transport transport
                             :rbio rbio
                             :wbio wbio
                             :out (make-array 0 :element-type '(unsigned-byte 8)
                                                :adjustable t :fill-pointer 0)
                             :scratch (%tls-buffer)))
      (error (e)
        (ignore-errors (cl-stack-ssl:ssl-free handle))
        (error 'http-tls-error
               :message (format nil "TLS setup failed for ~A (tunnel): ~A" host e))))))

(defun %tunnel-drain (session)
  "Move the ciphertext SESSION's SSL* wrote to its write BIO onto OUT."
  (let ((scratch (tls-session-scratch session))
        (out (tls-session-out session))
        (wbio (tls-session-wbio session)))
    (loop
      (let ((n (cl-stack-ssl:bio-read wbio scratch)))
        (unless (plusp n)
          (return))
        (let* ((start (fill-pointer out))
               (end (+ start n)))
          (when (> end (array-dimension out 0))
            (adjust-array out (max end (* 2 (array-dimension out 0)))))
          (setf (fill-pointer out) end)
          (replace out scratch :start1 start :end2 n))))))

(defun %tunnel-flush (session)
  "Write SESSION's pending ciphertext through its transport session.
   → NIL when all of it went out, else the transport's :WANT-READ or
   :WANT-WRITE. OUT is refilled only once it is empty, so a transport write
   that blocked is retried with the same octets, as SSL_write requires."
  (let ((out (tls-session-out session))
        (transport (tls-session-transport session)))
    (loop
      (when (>= (tls-session-out-pos session) (fill-pointer out))
        (setf (fill-pointer out) 0
              (tls-session-out-pos session) 0)
        (%tunnel-drain session)
        (when (zerop (fill-pointer out))
          (return nil)))
      (multiple-value-bind (n want)
          (tls-write-octets transport out (tls-session-out-pos session)
                            (fill-pointer out))
        (cond
         ((null n) (return want))
         ((zerop n) (return :want-write))
         (t (incf (tls-session-out-pos session) n)))))))

(defun %tunnel-fill (session)
  "Move ciphertext from the transport session into SESSION's read BIO.
   → :OK, :EOF (the transport ended), or the transport's :WANT-READ or
   :WANT-WRITE."
  (let ((scratch (tls-session-scratch session)))
    (multiple-value-bind (n want)
        (tls-read-octets (tls-session-transport session) scratch)
      (cond
       ((null n) (or want :want-read))
       ((zerop n) :eof)
       (t
        (let ((written (cl-stack-ssl:bio-write (tls-session-rbio session) scratch :end n)))
          (unless (eql written n)
            (error 'http-tls-error
                   :message (format nil "BIO_write took ~A of ~A octets" written n))))
        :ok)))))

(defun %ragged-eof (session)
  "A read on SESSION met a TCP close without close_notify: note it on the
   session (TLS-SESSION-RAGGED-EOF-P) and return EOF, (values :eof 0)."
  (setf (tls-session-ragged-eof-p session) t)
  (values :eof 0))

(defun %ssl-call (handle op buffer n)
  "The SSL_* call OP (:CONNECT, :READ or :WRITE N octets of BUFFER) on HANDLE.
   cl-stack-ssl clears the thread's error queue first, as SSL_get_error
   needs."
  (ecase op
    (:connect (cl-stack-ssl:ssl-connect handle))
    (:read (cl-stack-ssl:ssl-read handle buffer :end n))
    (:write (cl-stack-ssl:ssl-write handle buffer :end n))))

(defun %ssl-fail (handle op err ret &optional (where ""))
  "Signal HTTP-TLS-ERROR for a failed OP: the OpenSSL error queue in words."
  (handler-case
      (cl-stack-ssl:signal-ssl-io-error
       handle ret :code err
       :operation (ecase op (:connect "SSL_connect") (:read "SSL_read") (:write "SSL_write")))
    (cl-stack-ssl:ssl-io-error (e)
      (error 'http-tls-error :message (format nil "TLS error~A: ~A" where e)))))

(defun %tunnel-step (session op buffer n)
  "%SSL-STEP for a tunneled SESSION. Ciphertext the SSL* writes goes out
   through the transport; ciphertext it waits for comes in from it.
   → (:ok n) | (:want-read n) | (:want-write n) | (:eof 0), the wants being
   the transport socket's."
  (let ((handle (tls-session-handle session)))
    ;; Earlier output first: the peer may be waiting for it.
    (let ((want (%tunnel-flush session)))
      (when want
        (return-from %tunnel-step (values want -1))))
    (loop
      (let ((ret (%ssl-call handle op buffer n)))
        (when (plusp ret)
          ;; Best effort: what stays in OUT goes before the next call.
          (%tunnel-flush session)
          (return (values :ok ret)))
        (let ((err (cl-stack-ssl:ssl-get-error handle ret)))
          (cond
            ((or (eql err cl-stack-ssl:+ssl-error-want-read+)
                 (eql err cl-stack-ssl:+ssl-error-want-write+))
             ;; Our flight (ClientHello, Finished) must reach the peer before
             ;; it can answer.
             (let ((want (%tunnel-flush session)))
               (when want
                 (return (values want ret))))
             (when (eql err cl-stack-ssl:+ssl-error-want-read+)
               (let ((status (%tunnel-fill session)))
                 (case status
                   (:ok nil)
                   ;; the transport ended under us: no close_notify came
                   (:eof (return (%ragged-eof session)))
                   (t (return (values status ret)))))))
            ((eql err cl-stack-ssl:+ssl-error-zero-return+)
             (return (values :eof 0)))
            ((and (eql err cl-stack-ssl:+ssl-error-syscall+) (zerop ret))
             (return (%ragged-eof session)))
            ((eql err cl-stack-ssl:+ssl-error-syscall+)
             (error 'tls-connection-error
                    :message (format nil "SSL syscall error ret=~A (tunnel)" ret)))
            (t (%ssl-fail handle op err ret " (tunnel)"))))))))

(define-condition tls-connection-error (http-tls-error http-connection-error) ()
  (:documentation "SSL_ERROR_SYSCALL with ret -1: the socket under the TLS session
   failed (the peer reset it). Both a TLS error and a connection error, so a
   stale pooled HTTPS socket is retried like a cleartext one (#57)."))

(defconstant +err-lib-ssl+ 20)
(defconstant +ssl-r-unexpected-eof-while-reading+ 294)

(defun %ssl-unexpected-eof-p ()
  "T when the first queued OpenSSL error is SSL_R_UNEXPECTED_EOF_WHILE_READING
   (OpenSSL 3: the peer closed TCP without close_notify). The queue is then
   cleared: the error was handled as EOF."
  (let* ((code (cffi:foreign-funcall "ERR_peek_error" :unsigned-long))
         (lib (ldb (byte 8 23) code))
         (reason (ldb (byte 23 0) code)))
    (when (and (= lib +err-lib-ssl+)
               (= reason +ssl-r-unexpected-eof-while-reading+))
      (cffi:foreign-funcall "ERR_clear_error" :void)
      t)))

(defun %ssl-step (session op &optional buffer n)
  "One nonblocking SSL_* call, OP as for %SSL-CALL
   → (:ok n) | (:want-read n) | (:want-write n) | (:eof 0).

   An SSL_read that meets a TCP close without close_notify (OpenSSL 3:
   SSL_R_UNEXPECTED_EOF_WHILE_READING; 1.1: SSL_ERROR_SYSCALL, ret 0) is EOF,
   as Python's ssl (suppress_ragged_eofs) and so requests / urllib3 take it.
   A truncation stays visible where framing exists: a Content-Length or
   chunked body cut short fails as HTTP-INCOMPLETE-RESPONSE. Only a
   close-delimited body (#89) has no other end to check: the session keeps
   TLS-SESSION-RAGGED-EOF-P, and a client made with :STRICT-TLS-EOF T fails
   such a body with TLS-RAGGED-EOF-ERROR (#94). SSL_ERROR_ZERO_RETURN, a
   clean close_notify, leaves the flag NIL."
  (when (tls-session-transport session)
    (return-from %ssl-step (%tunnel-step session op buffer n)))
  (let* ((handle (tls-session-handle session))
         (ret (%ssl-call handle op buffer n)))
    (cond
      ((plusp ret) (values :ok ret))
      (t
       (let ((err (cl-stack-ssl:ssl-get-error handle ret)))
         (case err
           (#.cl-stack-ssl:+ssl-error-want-read+ (values :want-read ret))
           (#.cl-stack-ssl:+ssl-error-want-write+ (values :want-write ret))
           (#.cl-stack-ssl:+ssl-error-zero-return+ (values :eof 0))
           (#.cl-stack-ssl:+ssl-error-syscall+
            (if (zerop ret)
                (%ragged-eof session)
                (error 'tls-connection-error
                       :message (format nil "SSL syscall error ret=~A" ret))))
           (t
            (if (and (eql err cl-stack-ssl:+ssl-error-ssl+)
                     (eq op :read)
                     (%ssl-unexpected-eof-p))
                (%ragged-eof session)
                (%ssl-fail handle op err ret)))))))))

(defun %signal-if-verify-failed (session condition)
  "CONDITION, an HTTP-TLS-ERROR from SSL_connect: when the SSL* refused the
   peer's certificate (a context with SSL_VERIFY_PEER fails the handshake
   itself), signal TLS-VERIFY-ERROR instead, as a verify after the handshake
   does. Direct and tunneled sessions alike (#130)."
  (unless (or (typep condition 'tls-verify-error)
              (typep condition 'tls-connection-error))
    (let ((code (cl-stack-ssl:ssl-verify-result (tls-session-handle session))))
      (unless (zerop code)
        (error 'tls-verify-error
               :host (tls-session-host session)
               :message (format nil "TLS verify failed for ~A: ~A (X509 error ~D)"
                                (tls-session-host session)
                                (cl-stack-ssl:verify-error-string code)
                                code))))))

(defun tls-handshake-step (session)
  "Advance SSL_connect. Returns :done | :want-read | :want-write."
  (when (tls-session-handshake-done-p session)
    (return-from tls-handshake-step :done))
  (multiple-value-bind (status ret)
      (handler-bind ((http-tls-error
                       (lambda (e) (%signal-if-verify-failed session e))))
        (%ssl-step session :connect))
    (declare (ignore ret))
    (ecase status
      (:ok
       (handler-case
           (cl-stack-ssl:ssl-verify-peer (tls-session-handle session)
                                         (tls-session-host session)
                                         :mode (tls-session-verify session))
         (error (e)
           (error 'tls-verify-error
                  :host (tls-session-host session)
                  :message (format nil "TLS verify failed for ~A: ~A"
                                   (tls-session-host session) e))))
       (let ((check (tls-session-peer-check session)))
         (when check
           (handler-case (funcall check (tls-peer-certificate-der session)
                                  (tls-session-host session))
             (error (e)
               (error 'tls-peer-check-error :host (tls-session-host session)
                                            :cause e)))))
       (setf (tls-session-handshake-done-p session) t
             (tls-session-alpn session)
             (ignore-errors
               (cl-stack-ssl:ssl-selected-alpn-protocol (tls-session-handle session))))
       :done)
      ((:want-read :want-write) status)
      (:eof
       (error 'http-tls-error :message "TLS handshake EOF")))))

(defun tls-write-octets (session octets start end)
  "SSL_write. Returns bytes written, or (values NIL :want-read|:want-write).

   On a tunneled session a count means the octets' ciphertext went through
   the transport, as on a direct one it means the socket took it: a caller
   that goes on to read never leaves its request behind in the tunnel. While
   the transport blocks, the count of the SSL_write already done waits for
   the retry, which comes with the same arguments as any SSL_write retry."
  (let ((len (- end start))
        (tunnel (tls-session-transport session)))
    (when (zerop len) (return-from tls-write-octets 0))
    (when (and tunnel (tls-session-written session))
      (let ((want (%tunnel-flush session)))
        (when want
          (return-from tls-write-octets (values nil want))))
      (return-from tls-write-octets (shiftf (tls-session-written session) nil)))
    (let* ((io (tls-session-io session))
           (n (min len (length io))))
      (replace io octets :start2 start :end2 (+ start n))
      (multiple-value-bind (status ret)
          (%ssl-step session :write io n)
        (ecase status
          (:ok
           (let ((want (and tunnel (%tunnel-flush session))))
             (cond
               (want
                (setf (tls-session-written session) ret)
                (values nil want))
               (t ret))))
          ((:want-read :want-write) (values nil status))
          (:eof
           (error 'http-tls-error :message "TLS write EOF")))))))

(defun tls-read-octets (session buffer)
  "SSL_read into BUFFER. Returns count, 0 on EOF, or (values NIL :want-*)."
  (let* ((io (tls-session-io session))
         (n (min (length buffer) (length io))))
    (multiple-value-bind (status ret)
        (%ssl-step session :read io n)
      (ecase status
        (:ok
         (replace buffer io :end1 ret)
         ret)
        ((:want-read :want-write) (values nil status))
        (:eof 0)))))

;;; One connection's octets, with or without TLS (#185): what SEND-ASYNC, the
;;; proxy handshakes and H2-MUX read and write through.
(defun transport-read-octets (tls socket buffer)
  "Read into BUFFER from the session TLS, or from SOCKET when TLS is NIL. → count,
   0 on EOF, or (values NIL want): WANT is NIL when SOCKET would block."
  (if tls
      (tls-read-octets tls buffer)
      (values (socket-recv-octets socket buffer) nil)))

(defun transport-write-octets (tls socket octets start end)
  "Write OCTETS[START,END) as TRANSPORT-READ-OCTETS reads. → count, or
   (values NIL want)."
  (if tls
      (tls-write-octets tls octets start end)
      (values (socket-send-octets socket octets start end) nil)))

(defun want-direction (want)
  "The one direction to poll for TLS's WANT (never :READ-WRITE)."
  (ecase want
    (:want-read :read)
    (:want-write :write)))

(defun tls-pending-p (session)
  "True when OpenSSL holds decrypted bytes SSL_read has not returned yet. The
   socket will not signal them: the record is already off the wire.

   A tunneled session also counts what sits between it and the socket:
   ciphertext in its BIOs or in OUT, and what its transport holds. A read
   moves it on (OUT goes out first)."
  (let ((handle (and session (tls-session-handle session))))
    (and handle
         (or (plusp (cl-stack-ssl:ssl-pending handle))
             (let ((transport (tls-session-transport session)))
               (and transport
                    (or (< (tls-session-out-pos session)
                           (fill-pointer (tls-session-out session)))
                        (plusp (cl-stack-ssl:bio-pending (tls-session-rbio session)))
                        (plusp (cl-stack-ssl:bio-pending (tls-session-wbio session)))
                        (tls-pending-p transport)))))
         t)))

(defun tls-close (session)
  "Free SSL* without closing the underlying FD (owned by usocket). A tunneled
   session frees its memory BIOs (the SSL* owns them) and closes its
   transport session too."
  (when session
    (let ((handle (tls-session-handle session)))
      (when handle
        ;; abort: skip SSL_shutdown (would block / need WANT_* pumping)
        (setf (tls-session-handle session) nil
              (tls-session-rbio session) nil
              (tls-session-wbio session) nil)
        (ignore-errors (cl-stack-ssl:ssl-free handle))))
    (let ((transport (tls-session-transport session)))
      (when transport
        (setf (tls-session-transport session) nil)
        (tls-close transport)))))

;;; Legacy sync helpers (unused by async path; kept for ad-hoc REPL)

(defun make-tls-stream (usock host &key (verify t))
  "Blocking TLS client stream (run-to-completion). Prefer MAKE-TLS-SESSION."
  (ensure-tls)
  (set-socket-nonblocking usock nil)
  (let ((base (socket-byte-stream usock)))
    (handler-case
        (cl+ssl:make-ssl-client-stream
         base
         :hostname host
         :verify (%verify-arg verify)
         :unwrap-stream-p t)
      (error (e)
        (error 'http-tls-error
               :message (format nil "TLS handshake failed for ~A: ~A" host e))))))
