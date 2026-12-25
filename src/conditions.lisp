(in-package #:http-backend-async)

;;; Ragged TLS EOF on a close-delimited body (#94).

(defvar *strict-tls-eof* nil
  "Default for a client made without :STRICT-TLS-EOF. NIL (the default, as
   Python's ssl suppress_ragged_eofs, requests and urllib3): a TCP close
   without TLS close_notify ends a close-delimited response body like a clean
   close. T: it fails the response with TLS-RAGGED-EOF-ERROR.")

(defvar *retry-stale-non-idempotent* nil
  "Default for a client made without :RETRY-STALE-NON-IDEMPOTENT (#77). NIL:
   only an idempotent request (GET, HEAD, OPTIONS, TRACE, PUT, DELETE) is sent
   again when a reused HTTP/1.1 socket reads EOF before any response octet.
   T: any method is, once, when it was written whole and its body can be
   sent again (not a stream).")

(define-condition tls-ragged-eof-error (http-tls-error http-incomplete-response)
  ((response :initarg :response :initform nil
             :reader tls-ragged-eof-error-response
             :documentation "The response as it would have been returned, its
body cut where the connection ended: for a body read whole. NIL for a
streamed (:want-stream) body, which the caller already holds."))
  (:default-initargs
   :message "TLS connection closed without close_notify before the end of a close-delimited body")
  (:documentation
   "A close-delimited HTTPS response body (no Content-Length, not chunked:
    RFC 9112 §6.3 rule 8) ended with a TCP close that no TLS close_notify
    alert preceded, on a client made with :STRICT-TLS-EOF T (or with
    *STRICT-TLS-EOF* true). Anyone on the path can cut such a body short; only
    close_notify proves the server ended it (RFC 8446 §6.1).

    An HTTP-TLS-ERROR, and an HTTP-INCOMPLETE-RESPONSE too: the request went
    out and its response was cut off, so HTTP-RETRY retries it on the READ
    budget, and HTTP-INCOMPLETE-RESPONSE-OCTETS counts what arrived.

    Restart CONTINUE (\"accept the body as complete\"), established where the
    condition reaches the caller: from a blocking SEND, CONTINUE returns
    TLS-RAGGED-EOF-ERROR-RESPONSE; from a :want-stream body, the read that
    meets the end returns EOF, as it would without :STRICT-TLS-EOF. Through
    SEND-ASYNC the error callback gets the condition, response included."))

;;; Lisps this backend cannot run on (#65).

(define-condition unsupported-implementation (unsupported-operation)
  ((implementation :initarg :implementation
                   :initform (lisp-implementation-type)
                   :reader unsupported-implementation-implementation))
  (:default-initargs :operation :register-io)
  (:report (lambda (c s)
             (format s "http-backend-async does not run on ~A: its sockets have no OS descriptor for event-protocol:register-io; use another HTTP backend"
                     (unsupported-implementation-implementation c))))
  (:documentation
   "This Lisp's sockets have no OS file descriptor (ABCL: Java objects), so
    the event loop cannot watch them. Signalled by MAKE-ASYNC-BACKEND, with a
    USE-VALUE restart (return another backend instead). See
    SOCKET-FD-SUPPORTED-P."))

(define-condition tls-verify-error (http-tls-error)
  ((host :initarg :host :initform nil :reader tls-verify-error-host))
  (:documentation
   "The server's certificate failed verification against the client's trust
    store (or its :TLS-CONTEXT): untrusted chain, wrong host name, expired."))

(define-condition tls-peer-check-error (http-tls-error)
  ((host :initarg :host :initform nil :reader tls-peer-check-error-host)
   (cause :initarg :cause :initform nil :reader tls-peer-check-error-cause
          :documentation "The condition the :TLS-PEER-CHECK function signalled."))
  (:report (lambda (c s)
             (format s "TLS peer check refused ~A: ~A"
                     (tls-peer-check-error-host c) (tls-peer-check-error-cause c))))
  (:documentation
   "The client's :TLS-PEER-CHECK function signalled after the handshake
    (a key pin did not match, say). Nothing of the request was sent."))

(defun %signal-ragged-eof (condition)
  "Signal CONDITION, a TLS-RAGGED-EOF-ERROR, with a CONTINUE restart: →
   T when a handler invoked CONTINUE (accept the body as it is)."
  (restart-case (error condition)
    (continue ()
      :report "Accept the body read so far as complete."
      t)))

;;; Shared I/O loop (#105).

(define-condition http-client-closed-error (http-connection-error)
  ()
  (:default-initargs :message "HTTP client closed")
  (:documentation
   "A request on an ASYNC-IO-GROUP that was closed (CLOSE-ASYNC-CLIENT,
    SHUTDOWN-IO-GROUPS or process exit): one still in flight, one waiting for
    an in-flight slot, or one sent after the close. SEND does not retry it."))

(define-condition io-loop-error (http-connection-error)
  ((cause :initarg :cause :initform nil :reader io-loop-error-cause
          :documentation "The condition that ended the I/O thread, or NIL."))
  (:default-initargs :message "the client's I/O thread ended")
  (:report (lambda (c s)
             (format s "~A~@[: ~A~]" (http-error-message c)
                     (io-loop-error-cause c))))
  (:documentation
   "The I/O thread of an ASYNC-IO-GROUP ended while this request ran on it.
    The next request starts a new thread."))
