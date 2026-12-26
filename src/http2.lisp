(in-package #:http-backend-async)

;;; HTTP/2 wire (RFC 9113) — backend responsibility.
;;;
;;; Protocol (http-protocol) owns: :http-version preference, ALPN offer/map
;;; (RFC 7301), header-field policy (RFC 9113 §8.2–8.3 via
;;; MAKE-HTTP2-REQUEST-HEADERS).
;;;
;;; This file owns: TLS ALPN application, client preface/SETTINGS, HPACK/frames
;;; (via zellerin/http2), nonblocking pump over event-protocol I/O.
;;;
;;; Network I/O stays nonblocking: gray pump buffers http2 reads/writes;
;;; the event loop flushes OUT → TLS and feeds IN from TLS reads.
;;; BACKEND-HTTP-VERSIONS for ASYNC-BACKEND is specialized in backend.lisp.

(defvar *http2-loaded* nil
  "T once http-backend-async/http2 loaded (its file sets this), :UNAVAILABLE once
   it could not be (not retried).")
(defun ensure-http2 ()
  "T when HTTP/2 is available: http-backend-async/http2, the code that calls the
   http2 library, is loaded, now if need be. A failed load is not retried."
  (or (eq *http2-loaded* t)
      ;; One thread loads; the others wait (#107).
      (with-soft-load-lock ()
        (unless *http2-loaded*
          (soft-load-system "http-backend-async/http2")
          (unless *http2-loaded*
            (setf *http2-loaded* :unavailable)))
        (eq *http2-loaded* t))))

(declaim (notinline ensure-http2))

(defun alpn-offer (version-pref)
  "ALPN list for a TLS request preferring VERSION-PREF. :AUTO offers h2 only when
   http2 loads here: a server that picks h2 from the offer must get an h2 client,
   not HTTP-VERSION-NOT-AVAILABLE (GHCR picks h2). Forced :HTTP/2 still offers it
   and fails clearly."
  (alpn-protocols-for-version
   (if (and (eq (normalize-http-version version-pref) :auto) (not (ensure-http2)))
       :http/1.1
       version-pref)))

;;; What this backend asks of the http2 library, on its connections and
;;; streams. The methods are in http2-wire.lisp (http-backend-async/http2,
;;; #184), with the classes ASYNC-H2-CLIENT-CONNECTION, ASYNC-H2-CLIENT-STREAM
;;; and ASYNC-H2-STREAMING-CLIENT-STREAM; ENSURE-HTTP2 loads it.
(defgeneric h2-frame-header-parser (connection)
  (:documentation "The function that parses a frame header on CONNECTION."))

(defgeneric %h2-connection-streams (connection)
  (:documentation "The streams open on CONNECTION."))

(defgeneric h2-connection-max-streams (connection)
  (:documentation "The peer's SETTINGS_MAX_CONCURRENT_STREAMS; NIL: none announced."))

(defgeneric h2-open-stream (connection fields end-stream)
  (:documentation "Send FIELDS as the HEADERS of a new stream. → the stream."))

(defgeneric h2-send-data-frame (stream octets end-stream)
  (:documentation "Write one DATA frame."))

(defgeneric h2-cancel-stream (stream)
  (:documentation "RST_STREAM CANCEL and close STREAM."))

(defgeneric %h2-write-window-update (stream nbytes)
  (:documentation "Credit NBYTES on STREAM and its connection (RFC 9113 flow control)."))

(defgeneric %h2-stream-window (stream)
  (:documentation "Octets the peer lets us send on STREAM now: the smaller of the stream and
connection windows, at least 0."))

(defgeneric h2-stream-status (stream)
  (:documentation "The response's :status, a string."))

(defgeneric h2-stream-fields (stream)
  (:documentation "The header fields received on STREAM so far, an alist."))

(defgeneric h2-error-stream (condition)
  (:documentation "The stream CONDITION is confined to, or NIL: the whole connection.")
  (:method (condition)
    (declare (ignore condition))
    nil))

(defgeneric %h2-condition-message (condition)
  (:documentation "Text for CONDITION, met while HTTP/2 was in use.")
  (:method (condition)
    (or (ignore-errors (princ-to-string condition))
        (format nil "~(~A~)" (type-of condition)))))

(defclass async-h2-stream-hooks ()
  ((on-headers :initform nil :accessor h2-stream-on-headers)
   (on-data :initform nil :accessor h2-stream-on-data)
   (on-end :initform nil :accessor h2-stream-on-end)
   (headers-seen-p :initform nil :accessor h2-stream-headers-seen-p)
   (header-snapshot :initform nil :accessor h2-stream-header-snapshot)
   (trailers :initform nil :accessor h2-stream-trailers)
   (pending-window :initform 0 :accessor h2-stream-pending-window)
   (hold-window-p :initform nil :accessor h2-stream-hold-window-p)
   (ended-p :initform nil :accessor h2-stream-ended-p
            :documentation "Peer sent END_STREAM and ON-END ran."))
  (:documentation
   "Callbacks + trailer snapshot for H2 :want-stream (DATA as they arrive)."))

(defun %h2-streaming-apply-data (stream data start end)
  (let ((n (- end start)))
    (when-let ((fn (h2-stream-on-data stream)))
      (funcall fn data start end))
    (cond
      ((h2-stream-hold-window-p stream)
       (incf (h2-stream-pending-window stream) n))
      (t
       (%h2-write-window-update stream n)))))

(defun h2-stream-release-window (stream)
  "Send WINDOW_UPDATE credits deferred while the body queue was full."
  (let ((n (h2-stream-pending-window stream)))
    (setf (h2-stream-hold-window-p stream) nil
          (h2-stream-pending-window stream) 0)
    (when (plusp n)
      (%h2-write-window-update stream n))
    n))

(defun %h2-streaming-end-headers (stream)
  (cond
    ((h2-stream-headers-seen-p stream)
     (setf (h2-stream-trailers stream)
           (ldiff (h2-stream-fields stream)
                  (h2-stream-header-snapshot stream))))
    (t
     (setf (h2-stream-headers-seen-p stream) t
           (h2-stream-header-snapshot stream) (h2-stream-fields stream))
     (when-let ((fn (h2-stream-on-headers stream)))
       (funcall fn stream)))))

(define-condition h2-stream-finished ()
  ((stream :initarg :stream :reader h2-stream-finished-stream))
  (:documentation "Signaled to H2-PROCESS-PENDING: the peer ended STREAM."))

(defun %h2-streaming-peer-ends (stream)
  (unless (h2-stream-headers-seen-p stream)
    (%h2-streaming-end-headers stream))
  (setf (h2-stream-ended-p stream) t)
  (when-let ((fn (h2-stream-on-end stream)))
    (funcall fn stream))
  (signal 'h2-stream-finished :stream stream))

;;; ASYNC-H2-CLIENT-CONNECTION is made at run time (its superclass is http2's
;;; VANILLA-CLIENT-CONNECTION, known only once http2/client loads). Its readers
;;; are declared here, so code compiled before then calls a known function.
(defgeneric h2-enable-connect-protocol-p (connection)
  (:documentation "True once the peer sent SETTINGS_ENABLE_CONNECT_PROTOCOL=1
   (RFC 8441). Methods come from ASYNC-H2-CLIENT-CONNECTION."))

(defgeneric h2-connection-goaway-p (connection)
  (:documentation "True once the peer sent GOAWAY. Methods come from
   ASYNC-H2-CLIENT-CONNECTION."))

(defclass async-h2-pump-stream
    (trivial-gray-streams:fundamental-binary-input-stream
     trivial-gray-streams:fundamental-binary-output-stream)
  ((out :initform (make-array 4096 :element-type '(unsigned-byte 8)
                              :adjustable t :fill-pointer 0)
        :accessor h2-pump-out)
   (in :initform (make-array 4096 :element-type '(unsigned-byte 8)
                             :adjustable t :fill-pointer 0)
       :accessor h2-pump-in)
   (in-pos :initform 0 :accessor h2-pump-in-pos))
  (:documentation "Two buffers between http2 and the async TLS/socket pump."))

(defmethod stream-element-type ((s async-h2-pump-stream))
  '(unsigned-byte 8))

(defmethod close ((s async-h2-pump-stream) &key abort)
  (declare (ignore abort))
  t)

(defmethod trivial-gray-streams:stream-finish-output ((s async-h2-pump-stream))
  nil)

(defmethod trivial-gray-streams:stream-force-output ((s async-h2-pump-stream))
  nil)

(defmethod trivial-gray-streams:stream-listen ((s async-h2-pump-stream))
  (< (h2-pump-in-pos s) (fill-pointer (h2-pump-in s))))

(defmethod trivial-gray-streams:stream-read-byte ((s async-h2-pump-stream))
  (if (< (h2-pump-in-pos s) (fill-pointer (h2-pump-in s)))
      (prog1 (aref (h2-pump-in s) (h2-pump-in-pos s))
        (incf (h2-pump-in-pos s)))
      :eof))

(defmethod trivial-gray-streams:stream-read-sequence
    ((s async-h2-pump-stream) seq start end &key)
  (let* ((avail (- (fill-pointer (h2-pump-in s)) (h2-pump-in-pos s)))
         (n (min avail (- end start))))
    (when (plusp n)
      (replace seq (h2-pump-in s)
               :start1 start :end1 (+ start n)
               :start2 (h2-pump-in-pos s))
      (incf (h2-pump-in-pos s) n))
    (+ start n)))

(defmethod trivial-gray-streams:stream-write-byte ((s async-h2-pump-stream) byte)
  (vector-push-extend byte (h2-pump-out s))
  byte)

(defmethod trivial-gray-streams:stream-write-sequence
    ((s async-h2-pump-stream) seq start end &key)
  (let ((out (h2-pump-out s))
        (n (- end start)))
    (let ((old (fill-pointer out)))
      (adjust-array out (+ old n) :fill-pointer (+ old n))
      (replace out seq :start1 old :start2 start :end2 end)))
  seq)

(defun h2-pump-pending-out-p (pump)
  (plusp (fill-pointer (h2-pump-out pump))))

(defun h2-pump-take-out (pump)
  "Return OUT octets and clear the write buffer."
  (let* ((out (h2-pump-out pump))
         (octets (copy-seq out)))
    (setf (fill-pointer out) 0)
    octets))

(defun h2-pump-feed-in (pump octets &optional (n (length octets)))
  "Append N octets from OCTETS into the read buffer (compact first if needed)."
  (let ((in (h2-pump-in pump))
        (pos (h2-pump-in-pos pump)))
    (when (and (plusp pos) (>= pos (floor (length in) 2)))
      (replace in in :start2 pos)
      (decf (fill-pointer in) pos)
      (setf (h2-pump-in-pos pump) 0
            pos 0))
    (let ((old (fill-pointer in)))
      (adjust-array in (+ old n) :fill-pointer (+ old n))
      (replace in octets :start1 old :end2 n)))
  n)

(defun %h2-headers-alist (headers-ht-or-alist)
  "Normalize response header alist → lowercase string keys."
  (mapcar (lambda (pair)
            (cons (string-downcase (string (car pair)))
                  (princ-to-string (cdr pair))))
          headers-ht-or-alist))

(defun %h2-headers-table (alist)
  (let ((ht (make-hash-table :test #'equal)))
    (dolist (pair alist ht)
      (setf (gethash (car pair) ht) (cdr pair)))))

(defun %http2-pseudo-name (name)
  "Keyword pseudo-headers zellerin HPACK can index vs encode as :name string.

   :method/:scheme/:path/:authority/:status are in the static table.
   RFC 8441 :protocol is not — HPACK store-string needs a string, not a keyword."
  (cond
    ((not (keywordp name)) name)
    ((member name '(:method :scheme :path :authority :status) :test #'eq) name)
    (t (format nil ":~(~A~)" name))))

(defun %http2-headers-for-lib (header-fields)
  "Convert MAKE-HTTP2-REQUEST-HEADERS alist → http2 library ((name value)…)."
  (mapcar (lambda (pair)
            (list (%http2-pseudo-name (car pair)) (cdr pair)))
          header-fields))

(defstruct (async-h2-session (:constructor %make-async-h2-session))
  connection
  pump
  (parse-fn nil)
  (parse-need 9 :type (integer 0 *)))

(defun h2-session-enable-connect-protocol-p (session)
  "True if peer advertised SETTINGS_ENABLE_CONNECT_PROTOCOL=1 (RFC 8441)."
  (h2-enable-connect-protocol-p (async-h2-session-connection session)))

(defun make-async-h2-session (pump &key (stream-class 'async-h2-client-stream))
  "Create http2 client connection + incremental parse state over PUMP.

   ASYNC-H2-CLIENT-CONNECTION writes the client preface + SETTINGS (RFC 9113 §3.4)
   into PUMP immediately and tracks ENABLE_CONNECT_PROTOCOL for RFC 8441.
   STREAM-CLASS defaults to ASYNC-H2-CLIENT-STREAM; WS uses ASYNC-H2-WS-STREAM."
  (unless (ensure-http2)
    (error 'http-version-not-available
           :requested :http/2
           :negotiated nil
           :message "http2 system not loadable"))
  (let ((conn (make-instance 'async-h2-client-connection
                             :network-stream pump
                             :stream-class stream-class)))
    (%make-async-h2-session :connection conn
                            :pump pump
                            :parse-fn (h2-frame-header-parser conn)
                            :parse-need 9)))

(defun h2-connection-saw-goaway-p (connection)
  "T if CONNECTION recorded a peer GOAWAY during frame parse."
  (and connection (h2-connection-goaway-p connection)))

(defun h2-write-data (session stream octets &key (end-stream nil))
  "Write DATA frames on STREAM (split at 16KiB). END-STREAM T → last frame."
  (declare (ignore session))
  (let* ((payload (coerce (or octets #()) '(simple-array (unsigned-byte 8) (*))))
         (len (length payload))
         (max 16384))
    (if (zerop len)
        (h2-send-data-frame stream payload end-stream)
        (loop for i from 0 below len by max
              for last = (>= (+ i max) len)
              do (h2-send-data-frame stream (subseq payload i (min (+ i max) len))
                                     (and end-stream last))))
    stream))

(defun %h2-body-headers (headers body end-stream)
  "HEADERS plus content-length for a whole BODY sent at once (RFC 9113 §8.1.1
   allows it; some servers, Cloudflare's DoH among them, answer 400 without)."
  (if (and end-stream body (plusp (length body))
           (not (assoc "content-length" headers :test #'string-equal)))
      (append headers (list (cons "content-length" (princ-to-string (length body)))))
      headers))

(defun h2-open-request (session method uri headers &key (end-stream t) body)
  "Send HEADERS (+ optional BODY) using protocol MAKE-HTTP2-REQUEST-HEADERS.

   RFC 9113 §3.4 — may be called immediately after the client preface (no need
   to wait for peer SETTINGS). END-STREAM NIL keeps the stream open for later
   H2-WRITE-DATA (streaming / duplex uploads)."
  (check-request-head method (%request-target uri) headers :pseudo-headers-p t)
  (let* ((connection (async-h2-session-connection session))
         (fields (%http2-headers-for-lib
                  (make-http2-request-headers method uri
                                              (%h2-body-headers headers body end-stream))))
         (no-body (or (null body) (zerop (length body))))
         (stream (h2-open-stream connection fields (and end-stream no-body))))
    (when (not no-body)
      (h2-write-data session stream body :end-stream end-stream))
    stream))

(defun h2-process-pending (session)
  "Incrementally parse complete frames currently buffered on SESSION's pump.

   Unlike http2 PROCESS-PENDING-FRAMES, never reads past available octets
   (safe for nonblocking TLS fills)."
  (let ((done nil)
        (result nil)
        (conn (async-h2-session-connection session))
        (pump (async-h2-session-pump session)))
    (handler-bind ((h2-stream-finished
                     (lambda (c)
                       (setf done t
                             result (h2-stream-finished-stream c)))))
      (loop
        (let* ((need (or (async-h2-session-parse-need session) 0))
               (avail (- (fill-pointer (h2-pump-in pump))
                         (h2-pump-in-pos pump))))
          ;; Empty frames (e.g. SETTINGS length 0) must still invoke the handler.
          (unless (>= avail need)
            (return))
          (let ((buf (if (zerop need)
                         (make-array 0 :element-type '(unsigned-byte 8))
                         (let ((b (make-array need :element-type '(unsigned-byte 8))))
                           (replace b (h2-pump-in pump)
                                    :start2 (h2-pump-in-pos pump)
                                    :end2 (+ (h2-pump-in-pos pump) need))
                           (incf (h2-pump-in-pos pump) need)
                           b))))
            (multiple-value-bind (next size)
                (funcall (async-h2-session-parse-fn session) conn buf)
              (setf (async-h2-session-parse-fn session) next
                    (async-h2-session-parse-need session) (or size 0))
              (when done (return)))))))
    (values done result)))

(defun h2-session-idle-p (session)
  "T when SESSION has no outstanding streams and has not seen GOAWAY.

   Does not read the pump. Safe to call from inside H2-PROCESS-PENDING
   (a nested parse would clobber the outer frame cursor). Sequential
   reuse only: a stream still in GET-STREAMS means the next open would
   be concurrent multiplexing, which this pool does not do."
  (let ((conn (and session (async-h2-session-connection session))))
    (and conn
         (not (h2-connection-saw-goaway-p conn))
         (null (%h2-connection-streams conn)))))

(defun h2-session-reusable-p (session)
  "Drain frames already buffered on SESSION, then H2-SESSION-IDLE-P.

   Not safe to call from inside H2-PROCESS-PENDING. The http2 library
   does not expose a GOAWAY flag. The frame parser raises GO-AWAY /
   GO-AWAY-NO-ERROR after DO-GOAWAY. Those conditions are serious but
   not ERROR subclasses, so this catches SERIOUS-CONDITION and returns
   NIL. Bytes that arrive only later (still in the kernel buffer) fail
   the next read; that request is not pooled."
  (let ((conn (and session (async-h2-session-connection session))))
    (when (and conn (not (h2-connection-saw-goaway-p conn)))
      (handler-case
          (progn
            (h2-process-pending session)
            (h2-session-idle-p session))
        (serious-condition ()
          nil)))))

(defun h2-streaming-status-headers (h2-stream)
  "→ (values status headers-ht) from the first HEADERS block (not trailers)."
  (values (parse-integer (h2-stream-status h2-stream))
          (%h2-headers-table
           (%h2-headers-alist (or (h2-stream-header-snapshot h2-stream)
                                  (h2-stream-fields h2-stream))))))

(defun h2-streaming-trailers-table (h2-stream)
  "EQUAL hash-table of trailer fields, or NIL when none."
  (let ((pairs (h2-stream-trailers h2-stream)))
    (when pairs
      (%h2-headers-table (%h2-headers-alist pairs)))))

(defun h2-buf-append (buf data start end)
  "Append DATA[START:END] onto adjustable octet BUF. Returns BUF."
  (let* ((n (- end start))
         (old (fill-pointer buf)))
    (adjust-array buf (+ old n) :fill-pointer (+ old n))
    (replace buf data :start1 old :start2 start :end2 end)
    buf))
