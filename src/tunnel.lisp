(in-package #:http-backend-async)

;;; Proxy handshakes without I/O (#182): SOCKS5 (RFC 1928, 1929) and HTTP
;;; CONNECT. A driver writes HANDSHAKE-OUTPUT, reads, calls HANDSHAKE-FEED with
;;; what arrived, and repeats until :DONE.

(defstruct (handshake (:constructor nil))
  "OUTPUT: octets to write now, or NIL (read). SENT: how many of them are
   written. INPUT: octets of the reply being read; after :DONE, what the peer
   sent past it."
  (output nil)
  (sent 0 :type fixnum)
  (input (make-array 0 :element-type '(unsigned-byte 8) :adjustable t :fill-pointer 0)))

(defgeneric handshake-parse (handshake)
  (:documentation
   "Read one reply off HANDSHAKE's INPUT. :DONE, :SEND (the next OUTPUT is set)
or :NEED-MORE. A refusal signals HTTP-CONNECTION-ERROR."))

(defgeneric handshake-eof-message (handshake)
  (:documentation "What to report when the proxy closes in mid-handshake."))

(defun handshake-feed (handshake octets end)
  "Take OCTETS[0:END] from the proxy (END 0 is EOF, an HTTP-CONNECTION-ERROR)
   and answer as HANDSHAKE-PARSE."
  (when (zerop end)
    (error 'http-connection-error :message (handshake-eof-message handshake)))
  (h2-buf-append (handshake-input handshake) octets 0 end)
  (handshake-parse handshake))

(defun %handshake-send (handshake octets)
  (setf (handshake-output handshake) octets
        (handshake-sent handshake) 0
        (fill-pointer (handshake-input handshake)) 0)
  :send)

(defun %handshake-done (handshake reply-end)
  "The tunnel is open; INPUT keeps what follows REPLY-END."
  (let* ((input (handshake-input handshake))
         (rest (subseq input reply-end)))
    (replace input rest)
    (setf (fill-pointer input) (length rest))
    :done))

;;; SOCKS5

(defstruct (socks5-handshake (:include handshake)
                             (:constructor %make-socks5-handshake))
  (step :greet)                         ; :GREET, :AUTH or :CONNECT
  host port remote-dns user password)

(defun make-socks5-handshake (host port &key remote-dns user password)
  "The SOCKS5 handshake that opens a tunnel to HOST:PORT."
  (%make-socks5-handshake :output (socks5-greeting :username user)
                          :host host :port port :remote-dns remote-dns
                          :user user :password password))

(defmethod handshake-eof-message ((h socks5-handshake))
  (format nil "SOCKS5 EOF on ~(~A~)" (socks5-handshake-step h)))

(defmethod handshake-parse ((h socks5-handshake))
  (let ((in (handshake-input h)))
    (flet ((next (step octets)
             (setf (socks5-handshake-step h) step)
             (%handshake-send h octets))
           (connect-request ()
             (socks5-connect-request (socks5-handshake-host h) (socks5-handshake-port h)
                                     :remote-dns (socks5-handshake-remote-dns h))))
      (cond
        ((< (length in) 2) :need-more)
        (t
         (ecase (socks5-handshake-step h)
           (:greet
            (unless (= (aref in 0) #x05)
              (%socks-fail "not SOCKS5"))
            (case (aref in 1)
              (#x00 (next :connect (connect-request)))
              (#x02
               (unless (socks5-handshake-user h)
                 (%socks-fail "SOCKS5 auth required"))
               (next :auth (socks5-userpass-request (socks5-handshake-user h)
                                                    (socks5-handshake-password h))))
              (t (%socks-fail (format nil "SOCKS5 method ~D rejected" (aref in 1))))))
           (:auth
            (unless (zerop (aref in 1))
              (%socks-fail "SOCKS5 auth failed"))
            (next :connect (connect-request)))
           (:connect
            (let ((end (socks5-reply-length in)))
              (cond
                ((null end) :need-more)
                ((socks5-reply-ok-p in) (%handshake-done h end))
                (t (%socks-fail (format nil "SOCKS5 CONNECT failed status=~D"
                                        (aref in 1)))))))))))))

;;; HTTP CONNECT

(defstruct (connect-handshake (:include handshake)
                              (:constructor %make-connect-handshake))
  (max-reply-octets nil))

(defun make-connect-handshake (host port &key proxy-authorization max-reply-octets)
  "The HTTP CONNECT exchange that opens a tunnel to HOST:PORT. A reply head over
   MAX-REPLY-OCTETS signals HTTP-RESPONSE-TOO-LARGE."
  (%make-connect-handshake
   :output (build-connect-request-octets host port :proxy-authorization proxy-authorization)
   :max-reply-octets max-reply-octets))

(defmethod handshake-eof-message ((h connect-handshake))
  "proxy CONNECT EOF")

(defmethod handshake-parse ((h connect-handshake))
  (let* ((in (handshake-input h))
         (max (connect-handshake-max-reply-octets h))
         (end (%header-block-end in)))
    (cond
      ((and (null end) max (> (length in) max))
       (error 'http-response-too-large
              :limit-name :max-response-header-octets :limit max
              :detail "proxy CONNECT reply header block over the limit"
              :message "proxy CONNECT reply header block over the limit"))
      ((null end) :need-more)
      ((connect-response-ok-p in) (%handshake-done h end))
      (t (error 'http-connection-error
                :message (format nil "proxy CONNECT failed: ~A"
                                 (encoding-protocol:decode-utf-8-lenient
                                  in :end (min end 120))))))))
