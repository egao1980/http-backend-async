(in-package #:http-backend-async)

;;; Ragged TLS EOF on a close-delimited body (#94).

(defvar *strict-tls-eof* nil
  "Default for a client made without :STRICT-TLS-EOF. NIL (the default, as
   Python's ssl suppress_ragged_eofs, requests and urllib3): a TCP close
   without TLS close_notify ends a close-delimited response body like a clean
   close. T: it fails the response with TLS-RAGGED-EOF-ERROR.")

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

(defun %signal-ragged-eof (condition)
  "Signal CONDITION, a TLS-RAGGED-EOF-ERROR, with a CONTINUE restart: →
   T when a handler invoked CONTINUE (accept the body as it is)."
  (restart-case (error condition)
    (continue ()
      :report "Accept the body read so far as complete."
      t)))
