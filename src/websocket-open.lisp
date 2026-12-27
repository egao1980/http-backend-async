(in-package #:http-backend-async)

;;; CONNECT-ASYNC: the opening handshake of an RFC 8441 WebSocket (TCP, TLS, HTTP/2
;;; SETTINGS, Extended CONNECT), one step per function of its state (#204: no LABELS
;;; closures; request.lisp says why). websocket.lisp has the open connection.

(defstruct (ws-opening (:conc-name %wo-) (:copier nil) (:predicate nil))
  "One CONNECT-ASYNC until its WebSocket is open. Socket, TLS session, HTTP/2
   session, phase and output are CONN's slots."
  conn client uri host port tls-context headers protocols
  on-open on-error
  (untried-addresses '())
  (timer nil)
  (finished-p nil))

(defmacro define-ws-opening-step (name (&rest args) &body body)
  "Define the function NAME of a WS-OPENING, bound to WO, and ARGS. BODY sees
   WO's connection, that connection's handshake slots and the loop under short names."
  (multiple-value-bind (forms declarations docstring)
      (alexandria:parse-body body :documentation t)
    `(defun ,name (wo ,@args)
       ,@(when docstring (list docstring))
       ,@declarations
       (symbol-macrolet ((conn (%wo-conn wo))
                         (timer (%wo-timer wo))
                         (finished-p (%wo-finished-p wo))
                         (event-backend (async-ws-event-backend (%wo-conn wo)))
                         (event-loop (async-ws-event-loop (%wo-conn wo)))
                         (sock (async-ws-socket (%wo-conn wo)))
                         (fd (async-ws-fd (%wo-conn wo)))
                         (tls (async-ws-tls (%wo-conn wo)))
                         (h2-pump (async-ws-h2-pump (%wo-conn wo)))
                         (h2-session (async-ws-h2-session (%wo-conn wo)))
                         (h2-stream (async-ws-h2-stream (%wo-conn wo)))
                         (phase (async-ws-phase (%wo-conn wo)))
                         (out (async-ws-out (%wo-conn wo)))
                         (out-pos (async-ws-out-pos (%wo-conn wo))))
         ,@forms))))

;;; ---------------------------------------------------------------------------
;;; The event loop, and failing

(define-ws-opening-step %wo-next-tick (fn)
  (sleep* event-backend event-loop 0 :callback fn))

(define-ws-opening-step %wo-kick ()
  (%wo-next-tick wo (lambda () (%wo-on-io wo :ok))))

(define-ws-opening-step %wo-arm-io (direction)
  (unless finished-p
    (%async-ws-arm-io conn direction
                      (lambda (status &optional code) (%wo-on-io wo status code)))))

(define-ws-opening-step %wo-arm-tls-want (want)
  (%wo-arm-io wo (want-direction want)))

(define-ws-opening-step %wo-cancel-timer ()
  (when timer
    (ignore-errors (cancel event-backend timer))
    (setf timer nil)))

(define-ws-opening-step %wo-fail (condition)
  (unless finished-p
    (setf finished-p t)
    (%async-ws-stop-io conn)
    (%wo-cancel-timer wo)
    (ignore-errors (tls-close tls))
    (ignore-errors (close-socket sock))
    (handler-case (funcall (%wo-on-error wo) condition)
      (error (e) (warn "ws error-callback failed: ~A" e)))))

(define-ws-opening-step %wo-flush-out ()
  "T once all is written; NIL while the socket or TLS holds it up."
  (let ((state (%async-ws-flush-out conn)))
    (case state
      (:drained t)
      (:blocked nil)
      (t (%wo-arm-tls-want wo state) nil))))

;;; ---------------------------------------------------------------------------
;;; TCP and TLS

(define-ws-opening-step %wo-start (&optional addresses)
  "Connect to the host, or to ADDRESSES of it: the ones a refused connect left
   untried."
  (failing-as ((%wo-fail wo) ws-protocol:ws-connection-error)
    (multiple-value-bind (usock status untried)
        (tcp-connect-nb (%wo-host wo) (%wo-port wo)
                        :addresses addresses
                        :timeout 30.0
                        :on-async (lambda (usock condition)
                                    (%wo-on-async-connect wo usock condition)))
      (setf phase :connecting
            (%wo-untried-addresses wo) untried)
      (unless (eq status :async)
        (%wo-adopt-socket wo usock status)))))

(define-ws-opening-step %wo-on-async-connect (usock condition)
  "Worker thread (no nonblocking connect on this Lisp, #139): hop onto the loop."
  (%async-ws-schedule
   conn (lambda ()
          (cond
            (finished-p (close-socket usock))
            (condition
             (%wo-fail wo (make-condition 'ws-protocol:ws-connection-error
                                          :message (princ-to-string condition))))
            (t (%wo-adopt-socket wo usock :connected))))))

(define-ws-opening-step %wo-adopt-socket (usock status)
  (failing-as ((%wo-fail wo) ws-protocol:ws-connection-error)
    (setf sock usock
          fd (socket-fd sock)
          phase :connecting)
    (ecase status
      (:connected (%wo-on-connected wo))
      (:pending (%wo-arm-io wo :write)))))

(define-ws-opening-step %wo-connect-failed (message)
  "The pending connect failed: dial the host's next address, if one is left (#223)."
  (let ((untried (%wo-untried-addresses wo)))
    (cond
      ((null untried)
       (%wo-fail wo (make-condition 'ws-protocol:ws-connection-error :message message)))
      (t
       (%async-ws-stop-io conn)
       (ignore-errors (close-socket sock))
       (setf sock nil
             fd nil
             phase :reconnect)
       (%wo-next-tick wo (lambda () (unless finished-p (%wo-start wo untried))))))))

(define-ws-opening-step %wo-on-connected ()
  (set-socket-nonblocking sock t)
  (setf tls (make-tls-session fd (%wo-host wo)
                              :verify (ws-client-verify (%wo-client wo))
                              :alpn-protocols '("h2")
                              :context (%wo-tls-context wo))
        phase :tls-hs)
  (%wo-arm-io wo :write)
  (%wo-kick wo))

(define-ws-opening-step %wo-do-tls-hs ()
  (ecase (tls-handshake-step tls)
    (:want-read (%wo-arm-io wo :read))
    (:want-write (%wo-arm-io wo :write))
    (:done
     (let ((alpn (tls-selected-alpn tls)))
       (if (equal alpn "h2")
           (%wo-begin-h2 wo)
           (%wo-fail wo (make-condition
                         'ws-transport-not-available
                         :requested :http/2
                         :message (format nil "ALPN ~S (want h2)" alpn))))))))

;;; ---------------------------------------------------------------------------
;;; HTTP/2: SETTINGS, then Extended CONNECT

(define-ws-opening-step %wo-begin-h2 ()
  (setf h2-pump (make-instance 'async-h2-pump-stream)
        h2-session (make-async-h2-session
                    h2-pump :stream-class 'async-h2-ws-stream)
        out (h2-pump-take-out h2-pump)
        out-pos 0
        phase :h2-settings)
  (%wo-arm-io wo :write)
  (%wo-kick wo))

(define-ws-opening-step %wo-receive (error-type eof-message)
  "Read once into the HTTP/2 session. True when it took octets; NIL when there are
   none yet (the fd is armed) or the handshake failed with an ERROR-TYPE: the end
   of file (EOF-MESSAGE), or an error of the session."
  (multiple-value-bind (n want)
      (tls-read-octets tls (async-ws-recv-buf conn))
    (cond
      (want (%wo-arm-tls-want wo want) nil)
      ((null n) (%wo-arm-io wo :read) nil)
      ((zerop n) (%wo-fail wo (make-condition error-type :message eof-message)) nil)
      (t
       (h2-pump-feed-in h2-pump (async-ws-recv-buf conn) n)
       (handler-case (progn (h2-process-pending h2-session) t)
         (error (e)
           (%wo-fail wo (make-condition error-type :message (princ-to-string e)))
           nil))))))

(define-ws-opening-step %wo-take-out (next-phase)
  "When the session has octets to write: make them OUT, enter NEXT-PHASE, arm the
   fd and return T. NIL when it has none."
  (when (h2-pump-pending-out-p h2-pump)
    (setf out (h2-pump-take-out h2-pump)
          out-pos 0
          phase next-phase)
    (%wo-arm-io wo :write)
    t))

(define-ws-opening-step %wo-do-h2-settings ()
  "Flush preface/SETTINGS; wait for ENABLE_CONNECT_PROTOCOL=1."
  (when (%wo-flush-out wo)
    (cond
      ((h2-session-enable-connect-protocol-p h2-session)
       (%wo-open-connect wo))
      ((%wo-receive wo 'ws-protocol:ws-connection-error "EOF waiting for ENABLE_CONNECT")
       (cond
         ((%wo-take-out wo :h2-settings) (%wo-do-h2-settings wo))
         ((h2-session-enable-connect-protocol-p h2-session) (%wo-open-connect wo))
         (t (%wo-arm-io wo :read)))))))

(define-ws-opening-step %wo-open-connect ()
  (setf h2-stream
        (h2-open-stream (async-h2-session-connection h2-session)
                        (%http2-headers-for-lib
                         (make-extended-connect-ws-headers
                          (%wo-uri wo)
                          :headers (%wo-headers wo)
                          :protocols (%wo-protocols wo)))
                        nil)
        out (or (and (h2-pump-pending-out-p h2-pump)
                     (h2-pump-take-out h2-pump))
                out)
        out-pos 0
        phase :h2-connect-write)
  (%wo-arm-io wo :write)
  (%wo-kick wo))

(define-ws-opening-step %wo-do-h2-connect-write ()
  (when (%wo-flush-out wo)
    (setf phase :h2-connect-read)
    (%wo-arm-io wo :read)
    (%wo-do-h2-connect-read wo)))

(define-ws-opening-step %wo-do-h2-connect-read ()
  (cond
    ((and h2-stream (h2-ws-got-headers-p h2-stream))
     (%wo-check-status wo))
    ((%wo-receive wo 'ws-protocol:ws-handshake-error "EOF during Extended CONNECT")
     (cond
       ((%wo-take-out wo :h2-connect-write) (%wo-do-h2-connect-write wo))
       ((and h2-stream (h2-ws-got-headers-p h2-stream)) (%wo-check-status wo))
       (t (%wo-arm-io wo :read))))))

(define-ws-opening-step %wo-check-status ()
  "The response headers are in: open on 2xx, else fail."
  (let* ((status-s (h2-stream-status h2-stream))
         (status (ignore-errors (parse-integer (princ-to-string status-s)))))
    (if (and status (<= 200 status 299))
        (%wo-deliver-open wo)
        (%wo-fail wo (make-condition
                      'ws-protocol:ws-handshake-error
                      :message (format nil "Extended CONNECT status ~A (want 2xx)"
                                       status-s))))))

(define-ws-opening-step %wo-deliver-open ()
  (unless finished-p
    (setf finished-p t)
    (%wo-cancel-timer wo)
    (setf (ws-protocol:ready-state conn) :open)
    (setf phase :ws-open)
    (%async-ws-install-parser conn)
    ;; Re-arm with connection steady-state callback.
    (%async-ws-stop-io conn)
    (%async-ws-arm-io conn :read (%async-ws-io-callback conn))
    (%async-ws-fire conn :open)
    ;; DATA that came with the 200, and frames queued since: read and
    ;; write them now, not on the next socket event.
    (%wo-next-tick wo (lambda () (%async-ws-on-io conn :ok)))
    (handler-case (funcall (%wo-on-open wo) conn)
      (error (e) (warn "ws callback failed: ~A" e)))))

(define-ws-opening-step %wo-on-io (status &optional code)
  "The IO callback of the handshake."
  (when (or finished-p (eq phase :reconnect)) (return-from %wo-on-io nil))
  (when (eq status :error)
    (return-from %wo-on-io
      (if (eq phase :connecting)
          (%wo-connect-failed wo (poll-error-message code))
          (%wo-fail wo (make-condition 'ws-protocol:ws-connection-error
                                       :message (poll-error-message code))))))
  (failing-as ((%wo-fail wo) ws-protocol:ws-connection-error ws-protocol:ws-error http-error)
    (ecase phase
      (:connecting
       (when (handler-case (tcp-connect-finish sock)
               (http-connection-error (e)
                 (%wo-connect-failed wo (princ-to-string e))
                 nil))
         (%wo-on-connected wo)))
      (:tls-hs (%wo-do-tls-hs wo))
      (:h2-settings (%wo-do-h2-settings wo))
      (:h2-connect-write (%wo-do-h2-connect-write wo))
      (:h2-connect-read (%wo-do-h2-connect-read wo)))))

;;; ---------------------------------------------------------------------------
;;; CONNECT-ASYNC

(defun %ws-handshake-headers (client)
  "CLIENT's headers for the handshake, names in lower case, with its auth."
  (inject-auth-headers
   (loop for pair in (ws-client-headers client)
         for name = (string-downcase (string (if (consp pair) (car pair) pair)))
         for value = (if (consp pair) (cdr pair) nil)
         when value
           collect (cons name (if (stringp value) value (princ-to-string value))))
   :auth (ws-client-auth client)))

(defmethod connect-async ((backend async-backend) client url
                          &key transport callback error-callback)
  (let ((resolved (resolve-ws-transport backend client :transport transport)))
    (unless (eq resolved :http/2)
      (return-from connect-async
        (%refuse-connect error-callback 'ws-transport-not-available
                         :requested (or transport (ws-client-transport client))
                         :negotiated resolved
                         :message "async-backend only speaks RFC 8441 Extended CONNECT (:http/2)"))))
  (unless (and (ensure-http2) (ensure-fast-websocket))
    (return-from connect-async
      (%refuse-connect error-callback 'ws-transport-not-available
                       :requested :http/2
                       :message "http2/client or fast-websocket not loadable")))
  (when (ws-client-proxy client)
    (return-from connect-async
      (%refuse-connect error-callback 'http-protocol:unsupported-operation
                       :operation :proxy
                       :message "async Extended CONNECT proxy is P2")))
  (multiple-value-bind (host port uri) (%ws-url-parts url)
    (multiple-value-bind (event-backend event-loop) (%ensure-event-context)
      (let* ((conn (make-instance 'async-ws-connection
                                  :url url
                                  :ready-state :connecting
                                  :event-backend event-backend
                                  :event-loop event-loop
                                  :socket nil :tls nil :fd nil
                                  :h2-pump nil :h2-session nil :h2-stream nil
                                  :phase :connecting
                                  ;; NIL in the client: the backend default, read here on the caller's thread (#157)
                                  :close-timeout (or (ws-protocol:ws-client-close-timeout client)
                                                     *ws-close-timeout*)
                                  :max-message-octets (or (ws-protocol:ws-client-max-message-octets client)
                                                          *ws-max-message-octets*)))
             (headers (%ws-handshake-headers client))
             (protocols (ws-client-protocols client))
             (wo (make-ws-opening
                  :conn conn :client client :uri uri :host host :port port
                  :tls-context (%carried-tls-context) ; the caller's, from a blocking CONNECT (#123)
                  :headers headers
                  :protocols protocols
                  :on-open (or callback (constantly nil))
                  :on-error (or error-callback
                                (lambda (c) (warn "ws connect-async error: ~A" c))))))
        ;; CR/LF in a handshake header or subprotocol (#151): refused before dialling.
        (handler-case
            (check-request-head :connect (%request-target uri)
                                (append headers
                                        (mapcar (lambda (p) (cons "sec-websocket-protocol" p))
                                                protocols))
                                :pseudo-headers-p t)
          (http-protocol-error (e)
            (if error-callback (funcall error-callback e) (error e))
            (return-from connect-async nil)))
        (with-event-backend (event-backend)
          (with-event-loop-var (event-loop)
            (setf (%wo-timer wo)
                  (sleep* event-backend event-loop 30.0
                          :callback
                          (lambda ()
                            (%wo-fail wo (make-condition
                                          'ws-protocol:ws-handshake-error
                                          :message "Extended CONNECT timed out")))))
            (defer event-backend event-loop (lambda () (%wo-start wo)))))
        t))))
