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
  "T once http2/client loaded, :UNAVAILABLE once it could not be (not retried).")
(defvar *h2-classes-ready* nil)

(defun %http2-client-loaded-p (&optional (package :http2/client))
  "True when http2/client's code is loaded (its CLIENT-STREAM class exists)."
  (let* ((pkg (find-package package))
         (sym (and pkg (find-symbol "CLIENT-STREAM" pkg))))
    (and sym (find-class sym nil) t)))

(defun ensure-http2 ()
  "Load http2/client (soft) and define async stream classes. Returns T when available.

   Load ASDF http2/client (secondary), not the umbrella http2 system.
   CI :with is the registry package http2.

   The HTTP2/CLIENT package alone does not mean the client is loaded: http2's
   shared package file defines it, so http2/server (e.g. an H2 server in the
   same image) creates it with no CLIENT-STREAM class."
  (unless (and *http2-loaded*
               (or (not (eq *http2-loaded* t)) *h2-classes-ready*))
    ;; One thread loads and defines the classes; the others wait (#107).
    (with-soft-load-lock ()
      (unless *http2-loaded*
        (setf *http2-loaded*
              (if (or (%http2-client-loaded-p)
                      (soft-load-system "http2/client"))
                  t
                  ;; a failed load is not retried on every request
                  :unavailable)))
      (when (and (eq *http2-loaded* t) (not *h2-classes-ready*))
        (%ensure-h2-classes)
        (setf *h2-classes-ready* t))))
  (eq *http2-loaded* t))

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

(defun %h2-write-window-update (stream nbytes)
  "Credit NBYTES on STREAM and its connection (RFC 9113 flow control)."
  (when (plusp nbytes)
    (let ((pkg (find-package :http2/core)))
      (when pkg
        (let ((write (find-symbol "WRITE-WINDOW-UPDATE-FRAME" pkg))
              (conn-fn (find-symbol "GET-CONNECTION" pkg)))
          (when (and write conn-fn)
            (let ((conn (ignore-errors (funcall conn-fn stream))))
              (when conn
                (funcall write conn nbytes)
                (funcall write stream nbytes)))))))))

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
  (let ((get-headers (or (find-symbol "GET-HEADERS" :http2/core)
                         (find-symbol "GET-HEADERS" :http2/client))))
    (cond
      ((h2-stream-headers-seen-p stream)
       (when get-headers
         (setf (h2-stream-trailers stream)
               (ldiff (funcall get-headers stream)
                      (h2-stream-header-snapshot stream)))))
      (t
       (setf (h2-stream-headers-seen-p stream) t)
       (when get-headers
         (setf (h2-stream-header-snapshot stream) (funcall get-headers stream)))
       (when-let ((fn (h2-stream-on-headers stream)))
         (funcall fn stream))))))

(defun %h2-streaming-peer-ends (stream)
  (unless (h2-stream-headers-seen-p stream)
    (%h2-streaming-end-headers stream))
  (setf (h2-stream-ended-p stream) t)
  (when-let ((fn (h2-stream-on-end stream)))
    (funcall fn stream))
  (let ((client-done (find-symbol "CLIENT-DONE" :http2/client)))
    (when client-done
      (signal client-done :result stream))))

;;; ASYNC-H2-CLIENT-CONNECTION is made at run time (its superclass is http2's
;;; VANILLA-CLIENT-CONNECTION, known only once http2/client loads). Its readers
;;; are declared here, so code compiled before then calls a known function.
(defgeneric h2-enable-connect-protocol-p (connection)
  (:documentation "True once the peer sent SETTINGS_ENABLE_CONNECT_PROTOCOL=1
   (RFC 8441). Methods come from ASYNC-H2-CLIENT-CONNECTION."))

(defgeneric h2-connection-goaway-p (connection)
  (:documentation "True once the peer sent GOAWAY. Methods come from
   ASYNC-H2-CLIENT-CONNECTION."))

(defun %ensure-h2-classes ()
  "CLIENT-STREAM + header/body collectors — no utf8/gzip mixins (CE is ours).
   Also define ASYNC-H2-CLIENT-CONNECTION to track RFC 8441 SETTINGS."
  (let ((client-stream (find-symbol "CLIENT-STREAM" :http2/client))
        (header-m (find-symbol "HEADER-COLLECTING-MIXIN" :http2/core))
        (body-m (find-symbol "BODY-COLLECTING-MIXIN" :http2/core))
        (peer-ends (find-symbol "PEER-ENDS-HTTP-STREAM" :http2/core))
        (apply-data (find-symbol "APPLY-DATA-FRAME" :http2/core))
        (process-end (find-symbol "PROCESS-END-HEADERS" :http2/core))
        (client-done (find-symbol "CLIENT-DONE" :http2/client))
        (vanilla (find-symbol "VANILLA-CLIENT-CONNECTION" :http2/client))
        (set-peer (find-symbol "SET-PEER-SETTING" :http2/core))
        ;; http2 2.1.x still exports the symbol but dropped the class; mixing
        ;; in a forward-referenced class breaks the CPL at instantiation.
        ;; FIND-CLASS also returns a FORWARD-REFERENCED-CLASS once something
        ;; (e.g. a defsection docstring) has named it, so require a real one.
        (multi (let ((sym (find-symbol "MULTI-PART-DATA-STREAM" :http2/core)))
                 (and sym
                      (let ((class (find-class sym nil)))
                        (and class (typep class 'standard-class)))
                      sym))))
    (unless (and client-stream header-m body-m peer-ends client-done vanilla)
      (error 'http-version-not-available
             :requested :http/2
             :message "http2 missing CLIENT-STREAM / mixins"))
    (unless (find-class 'async-h2-client-stream nil)
      (eval `(defclass async-h2-client-stream
                 (,client-stream ,header-m ,body-m ,@(when multi `(,multi)))
               ())))
    (eval `(defmethod ,peer-ends ((stream async-h2-client-stream))
             (signal ',client-done :result stream)))
    (unless (find-class 'async-h2-streaming-client-stream nil)
      (eval `(defclass async-h2-streaming-client-stream
                 (,client-stream ,header-m async-h2-stream-hooks
                  ,@(when multi `(,multi)))
               ())))
    (when apply-data
      (eval `(defmethod ,apply-data ((stream async-h2-streaming-client-stream)
                                     data start end)
               (%h2-streaming-apply-data stream data start end))))
    (when process-end
      (eval `(defmethod ,process-end :after (connection (stream async-h2-streaming-client-stream))
               (declare (ignore connection))
               (%h2-streaming-end-headers stream))))
    (eval `(defmethod ,peer-ends ((stream async-h2-streaming-client-stream))
             (%h2-streaming-peer-ends stream)))
    (unless (find-class 'async-h2-client-connection nil)
      (eval `(defclass async-h2-client-connection (,vanilla)
               ((enable-connect-protocol-p
                 :initform nil
                 :accessor h2-enable-connect-protocol-p)
                ;; zellerin/http2 raises GO-AWAY from the frame reader and does
                ;; not leave a queryable flag. DO-GOAWAY records it here so the
                ;; pool can refuse the session.
                (goaway-p
                 :initform nil
                 :accessor h2-connection-goaway-p))
               (:documentation
                "Client connection that records SETTINGS_ENABLE_CONNECT_PROTOCOL
                 (RFC 8441) for future Extended CONNECT WebSocket, and whether
                 the peer has sent GOAWAY."))))
    (when set-peer
      (eval `(defmethod ,set-peer ((connection async-h2-client-connection)
                                   (name (eql :enable-connect-protocol))
                                   value)
               (setf (h2-enable-connect-protocol-p connection)
                     (plusp value)))))
    (let ((do-goaway (find-symbol "DO-GOAWAY" :http2/core)))
      (when do-goaway
        (eval `(defmethod ,do-goaway ((connection async-h2-client-connection)
                                       error-code last-stream-id debug-data)
                 (declare (ignore error-code last-stream-id debug-data))
                 (setf (h2-connection-goaway-p connection) t)
                 (call-next-method)))))))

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
  ;; The class exists only after %ENSURE-H2-CLASSES: look it up at run time,
  ;; not as a type name the compiler must know.
  (let ((conn (async-h2-session-connection session))
        (class (find-class 'async-h2-client-connection nil)))
    (and class
         (typep conn class)
         (h2-enable-connect-protocol-p conn))))

(defun %h2-parse-frame-header-fn ()
  "Function object for http2 PARSE-FRAME-HEADER (not the symbol)."
  (symbol-function (find-symbol "PARSE-FRAME-HEADER" :http2/core)))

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
                            :parse-fn (%h2-parse-frame-header-fn)
                            :parse-need 9)))

(defun make-async-h2-connection (pump)
  "Deprecated alias — returns the http2 connection object only."
  (async-h2-session-connection (make-async-h2-session pump)))

(defun h2-connection-saw-goaway-p (connection)
  "T if CONNECTION recorded a peer GOAWAY during frame parse."
  (and connection
       (slot-exists-p connection 'goaway-p)
       (slot-value connection 'goaway-p)))

(defun %h2-connection-streams (connection)
  "Streams still known to CONNECTION. Unknown layout → a non-empty placeholder
   so the caller refuses to pool."
  (let ((fn (or (find-symbol "GET-STREAMS" :http2/core)
                (find-symbol "GET-STREAMS" :http2/client))))
    (if (and fn (fboundp fn))
        (funcall fn connection)
        '(:unknown))))

(defun h2-write-data (session stream octets &key (end-stream nil))
  "Write DATA frames on STREAM (split at 16KiB). END-STREAM T → last frame."
  (declare (ignore session))
  (let* ((write (find-symbol "WRITE-DATA-FRAME" :http2/core))
         (payload (coerce (or octets #()) '(simple-array (unsigned-byte 8) (*))))
         (len (length payload))
         (max 16384))
    (unless write
      (error 'http-version-not-available
             :requested :http/2
             :message "http2 missing WRITE-DATA-FRAME"))
    (cond
      ((zerop len)
       (funcall write stream payload :end-stream end-stream))
      (t
       (loop for i from 0 below len by max
             for last = (>= (+ i max) len)
             do (funcall write stream (subseq payload i (min (+ i max) len))
                         :end-stream (and end-stream last)))))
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
  (%check-request-head method (%request-target uri) headers :pseudo-headers-p t)
  (let* ((connection (async-h2-session-connection session))
         (fields (%http2-headers-for-lib
                  (make-http2-request-headers method uri
                                              (%h2-body-headers headers body end-stream))))
         (open (find-symbol "OPEN-HTTP2-STREAM" :http2/core))
         (no-body (or (null body) (zerop (length body))))
         (stream (funcall open connection fields
                          :end-stream (and end-stream no-body)
                          :end-headers t)))
    (when (not no-body)
      (h2-write-data session stream body :end-stream end-stream))
    stream))

(defun h2-process-pending (session)
  "Incrementally parse complete frames currently buffered on SESSION's pump.

   Unlike http2 PROCESS-PENDING-FRAMES, never reads past available octets
   (safe for nonblocking TLS fills)."
  (let ((done nil)
        (result nil)
        (client-done (find-symbol "CLIENT-DONE" :http2/client))
        (get-result (or (find-symbol "GET-RESULT" :http2/client)
                        (find-symbol "GET-RESULT" :http2/core)))
        (result-slot (find-symbol "RESULT" :http2/client))
        (conn (async-h2-session-connection session))
        (pump (async-h2-session-pump session)))
    (handler-bind ((condition
                     (lambda (c)
                       (when (and client-done (typep c client-done))
                         (setf done t
                               result (cond
                                        (get-result (funcall get-result c))
                                        (result-slot (slot-value c result-slot))
                                        (t nil)))))))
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

(defun h2-stream-to-http-parts (h2-stream)
  "Return (values status headers-ht body-octets) from a finished h2 stream."
  (let* ((get-status (find-symbol "GET-STATUS" :http2/client))
         (get-headers (or (find-symbol "GET-HEADERS" :http2/core)
                          (find-symbol "GET-HEADERS" :http2/client)))
         (get-body (find-symbol "GET-BODY" :http2/core))
         (status (parse-integer (funcall get-status h2-stream)))
         (hdrs (%h2-headers-table
                (%h2-headers-alist (funcall get-headers h2-stream))))
         (body (or (funcall get-body h2-stream) (make-array 0 :element-type '(unsigned-byte 8)))))
    (values status hdrs
            (if (typep body '(vector (unsigned-byte 8)))
                body
                (encoding-protocol:encode-to-octets (princ-to-string body) :encoding :utf-8)))))

(defun h2-streaming-status-headers (h2-stream)
  "→ (values status headers-ht) from the first HEADERS block (not trailers)."
  (let* ((get-status (find-symbol "GET-STATUS" :http2/client))
         (pairs (or (h2-stream-header-snapshot h2-stream)
                    (let ((get-headers (or (find-symbol "GET-HEADERS" :http2/core)
                                           (find-symbol "GET-HEADERS" :http2/client))))
                      (when get-headers (funcall get-headers h2-stream))))))
    (values (parse-integer (funcall get-status h2-stream))
            (%h2-headers-table (%h2-headers-alist pairs)))))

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
