(in-package #:http-backend-async)

;;; Non-SBCL POSIX Lisps (CCL, ECL) read and write sockets through recv /
;;; send on the descriptor (%POSIX-IO, #101).
(eval-when (:compile-toplevel :load-toplevel :execute)
  #+(and (not sbcl) (not abcl) (not windows) (not win32) (not mswindows) (or darwin linux freebsd))
  (pushnew :http-backend-async-posix-io *features*)
  ;; Other Lisps on Windows (Miser, #163) read and write through Winsock on
  ;; the SOCKET handle, as SBCL does (%WSA-IO).
  #+(and (not sbcl) (not abcl) (or windows win32 mswindows))
  (pushnew :http-backend-async-wsa-io *features*))

#+http-backend-async-wsa-io
(cffi:load-foreign-library "ws2_32.dll")

;;; Portable TCP via usocket (not an ASDF dep on sb-bsd-sockets / iolib).
;;; iolib is Unix-only; usocket covers Windows + unix.
;;;
;;; Cleartext + TLS: nonblocking connect (SBCL) → OS FD for
;;; event-protocol:register-io → nonblocking send/recv / SSL_* on the FD.

(defun %soft-symbol (package name)
  "NAME in PACKAGE, or NIL when PACKAGE does not exist in this Lisp.
FIND-SYMBOL signals PACKAGE-ERROR on a missing package (SB-BSD-SOCKETS on
CCL), so look the package up first."
  (let ((p (find-package package)))
    (and p (values (find-symbol name p)))))

(defun %soft (package name)
  (let ((s (%soft-symbol package name)))
    (when (and s (fboundp s)) s)))

(defun %soft-class (package name)
  (let ((s (%soft-symbol package name)))
    (when (and s (find-class s nil)) s)))

(defun %soft-setf (package name)
  (let ((s (%soft-symbol package name)))
    (when (and s (fboundp `(setf ,s))) `(setf ,s))))

;;; A condition's report can itself fail: SBCL's NAME-SERVICE-ERROR report
;;; calls gai_strerror, an inline in ws2tcpip.h that ws2_32.dll does not
;;; export, so on Windows printing it signalled UNDEFINED-ALIEN-FUNCTION-ERROR
;;; and the message lost the host and the cause (#86).

(defun %condition-text (condition)
  "CONDITION's report, or its type and error code when the report fails."
  (handler-case (princ-to-string condition)
    (error ()
      (let ((errno (let ((fn (%soft :sb-bsd-sockets "NAME-SERVICE-ERROR-ERRNO")))
                     (and fn (ignore-errors (funcall fn condition))))))
        (format nil "~(~A~)~@[ (code ~A)~]" (type-of condition) errno)))))

(defun tcp-connect (host port &key timeout)
  "Blocking TCP connect → STREAM-USOCKET. Fallback when NB connect unavailable."
  #+miser
  (handler-case
      (miser-socket:tcp-connect host port
                                :element-type nil
                                :timeout timeout)
    (miser-socket:name-resolution-error (e)
      (error 'http-connection-error
             :message (format nil "DNS failed for ~A: ~A" host (%condition-text e))))
    (miser-socket:socket-timeout-error (e)
      (error 'http-timeout-error
             :message (format nil "connect timed out: ~A" (%condition-text e))))
    (miser-socket:socket-error (e)
      (error 'http-connection-error
             :message (format nil "connect ~A:~A failed: ~A" host port (%condition-text e)))))
  #-miser
  (handler-case
      (apply #'usocket:socket-connect
             host port
             :element-type '(unsigned-byte 8)
             (when timeout (list :timeout timeout)))
    (usocket:ns-error (e)
      (error 'http-connection-error
             :message (format nil "DNS failed for ~A: ~A" host (%condition-text e))))
    (usocket:socket-error (e)
      (error 'http-connection-error
             :message (format nil "connect ~A:~A failed: ~A" host port (%condition-text e))))
    (error (e)
      (error 'http-connection-error
             :message (format nil "connect ~A:~A failed: ~A" host port (%condition-text e))))))

(defun poll-error-message (&optional code)
  "Message for a failed poll. Every REGISTER-IO / UPDATE-IO callback here is
   called as (STATUS &optional CODE): STATUS is :OK or :ERROR, and CODE is the
   backend's error status when it has one (event-backend-libuv passes the
   negative UV_E* code; libev and NIO pass none)."
  (if code
      (format nil "poll failed on the socket (event backend status ~A)" code)
      "poll failed on the socket"))

(defun %impl-socket (usock)
  #+miser (if (miser-socket:tcp-socket-p usock)
              usock
              (usocket:socket usock))
  #-miser (usocket:socket usock))

(defvar *socket-fd-readers*
  '((:sb-bsd-sockets "SOCKET-FILE-DESCRIPTOR") ; SBCL, ECL
    (:ccl "SOCKET-DEVICE")
    (:openmcl-socket "SOCKET-OS-FD")
    (:comm "GET-FD-FROM-SOCKET"))         ; LispWorks
  "(package function-name) of each socket → OS descriptor reader SOCKET-FD
   tries, in order. ABCL has none (#65).")

(defvar *socket-fd-detachers*
  '((:miser-socket "DETACH-SOCKET-DESCRIPTOR" nil)) ; Miser (coalton-lang/miser#73)
  "(package detach-name close-name) of each Lisp that hands its socket
   descriptor to the caller: SOCKET-FD detaches it once per socket and
   CLOSE-SOCKET closes it, so the OS cannot reuse it while libuv polls.
   CLOSE-NAME, when non-NIL, is a function of the descriptor that closes it;
   otherwise the descriptor is closed with CLOSE / CLOSESOCKET. Miser's
   DETACH-SOCKET-DESCRIPTOR retires the socket and gives the caller a
   streamless descriptor to close.")

(defvar *held-fds* (make-hash-table :test #'eq)
  "usocket → (descriptor . close function), for descriptors SOCKET-FD detached.")

(defvar *held-fds-lock* (stack-concurrency:make-lock :name "http-backend-async held fds"))

(defun socket-fd-supported-p ()
  "True when this Lisp has a socket → OS descriptor reader, so
   http-backend-async can run here (not on ABCL, #65)."
  (and (or (some (lambda (reader) (apply #'%soft reader)) *socket-fd-readers*)
           (some (lambda (detacher)
                   (and (%soft (first detacher) (second detacher))
                        (or (null (third detacher))
                            (%soft (first detacher) (third detacher)))))
                 *socket-fd-detachers*))
       t))

(defun %close-native-fd (fd)
  "Close FD, an OS socket descriptor detached from its Lisp socket."
  #+http-backend-async-wsa-io
  (cffi:foreign-funcall "closesocket" :uintptr fd :int)
  #-http-backend-async-wsa-io
  (cffi:foreign-funcall "close" :int fd :int)
  nil)

(defun %held-fd (usock impl)
  "Detach USOCK's descriptor on first use through *SOCKET-FD-DETACHERS* and
   keep it until CLOSE-SOCKET; NIL when no detacher applies."
  (stack-concurrency:with-lock (*held-fds-lock*)
    (let ((held (gethash usock *held-fds*)))
      (if held
          (car held)
          (loop for entry in *socket-fd-detachers*
                for package = (first entry)
                for detach-name = (second entry)
                for close-name = (third entry)
                for detach-fn = (%soft package detach-name)
                for close-fn = (if close-name
                                   (%soft package close-name)
                                   #'%close-native-fd)
                thereis (and detach-fn close-fn
                             (let ((fd (funcall detach-fn impl)))
                               (when fd
                                 (setf (gethash usock *held-fds*)
                                       (cons fd close-fn))
                                 fd))))))))

(defun %take-held-fd (usock)
  "Remove and return (descriptor . close-function) for USOCK, if any."
  (stack-concurrency:with-lock (*held-fds-lock*)
    (prog1 (gethash usock *held-fds*)
      (remhash usock *held-fds*))))

(defun socket-fd (usock)
  "OS descriptor for event-protocol:register-io."
  (let ((impl (%impl-socket usock)))
    (or (loop for (package name) in *socket-fd-readers*
              for fn = (%soft package name)
                thereis (and fn (ignore-errors (funcall fn impl))))
        (%held-fd usock impl)
        (if (socket-fd-supported-p)
            (error 'http-connection-error
                   :message "cannot extract socket fd for register-io")
            (error 'unsupported-implementation)))))

(defun set-socket-nonblocking (usock nonblocking)
  "Best-effort nonblocking mode for register-io I/O. SBCL through
   sb-bsd-sockets; other POSIX Lisps (CCL) set O_NONBLOCK on the descriptor,
   which %POSIX-IO reads and writes (#101); other Lisps on Windows (Miser)
   set FIONBIO on the SOCKET, which %WSA-IO reads and writes (#163)."
  (let* ((impl (%impl-socket usock))
         (setf-fn (%soft-setf :sb-bsd-sockets "NON-BLOCKING-MODE")))
    (if setf-fn
        (funcall (fdefinition setf-fn) nonblocking impl)
        (progn
          #+http-backend-async-posix-io (%set-fd-nonblocking (socket-fd usock) nonblocking)
          #+http-backend-async-wsa-io (%wsa-set-nonblocking (socket-fd usock) nonblocking))))
  usock)

(defun socket-byte-stream (usock)
  (usocket:socket-stream usock))

(defun %would-block-p (condition)
  "True for EAGAIN/EWOULDBLOCK/EINPROGRESS and Windows WSAEWOULDBLOCK.
   SBCL on Windows often reports WSAEWOULDBLOCK (10035) as EINTR with
   message 'A non-blocking socket operation could not be completed immediately.'"
  (let ((msg (princ-to-string condition)))
    (or (search "WOULD-BLOCK" msg :test #'char-equal)
        (search "EAGAIN" msg :test #'char-equal)
        (search "EWOULDBLOCK" msg :test #'char-equal)
        (search "WSAEWOULDBLOCK" msg :test #'char-equal)
        (search "Resource temporarily unavailable" msg :test #'char-equal)
        (search "operation in progress" msg :test #'char-equal)
        (search "EINPROGRESS" msg :test #'char-equal)
        (search "could not be completed immediately" msg :test #'char-equal)
        ;; WSAEWOULDBLOCK via SBCL interrupted-error / EINTR wording
        (and (search "EINTR" msg :test #'char-equal)
             (or (search "non-blocking" msg :test #'char-equal)
                 (search "immediately" msg :test #'char-equal))))))

(defun %in-progress-condition-p (condition)
  (let ((op (%soft-class :sb-bsd-sockets "OPERATION-IN-PROGRESS"))
        (eintr (%soft-class :sb-bsd-sockets "INTERRUPTED-ERROR")))
    (or (and op (typep condition op))
        ;; Windows NB connect: WSAEWOULDBLOCK often typed as INTERRUPTED-ERROR
        (and eintr (typep condition eintr))
        (%would-block-p condition))))

;;; --- nonblocking connect (SBCL) -------------------------------------------

(defun %address-literal (host)
  "HOST as an octet vector (4 or 16 octets) when it is an IPv4 or IPv6 address
literal, brackets allowed ([::1]); else NIL. Parsed by ip-protocol."
  (when (stringp host)
    (let ((text (string-trim "[]" host)))
      (when (and (plusp (length text))
                 (every (lambda (c) (or (digit-char-p c 16) (member c '(#\: #\.))))
                        text))
        (let ((ip (handler-case (stack-ip:parse-ip text)
                    (stack-ip:ip-error () nil))))
          (when ip
            (let* ((n (if (eql 6 (stack-ip:ip-version ip)) 16 4))
                   (int (stack-ip:ip-integer ip))
                   (octets (make-array n :element-type '(unsigned-byte 8))))
              (dotimes (i n octets)
                (setf (aref octets i)
                      (ldb (byte 8 (* 8 (- n 1 i))) int))))))))))

#+sbcl
(defun %resolve-inet-addresses (host)
  "All A/AAAA addresses for HOST (same family mix as get-host-by-name). An
address literal is used as it is: SBCL's GET-HOST-BY-NAME asks for IPv4 only,
so ::1 came back with no address and the connect failed with EADDRNOTAVAIL
(#109)."
  (let ((literal (%address-literal host)))
    (when literal
      (return-from %resolve-inet-addresses (list literal))))
  (handler-case
      (let* ((ent (sb-bsd-sockets:get-host-by-name
                   (if (stringp host) host (princ-to-string host))))
             (addrs (remove nil
                            (or (sb-bsd-sockets:host-ent-addresses ent)
                                (list (sb-bsd-sockets:host-ent-address ent))))))
        (unless addrs
          (error 'http-connection-error
                 :message (format nil "DNS returned no addresses for ~A" host)))
        addrs)
    (http-connection-error (e) (error e))
    (error (e)
      (error 'http-connection-error
             :message (format nil "DNS failed for ~A: ~A" host (%condition-text e))))))

#+sbcl
(defun %parse-address (address)
  "IPv4 or IPv6 ADDRESS, text or octets → the octet vector sb-bsd-sockets dials."
  (if (typep address '(and vector (not string)))
      address
      (or (%address-literal address)
          (error 'http-connection-error
                 :message (format nil "not an IP address: ~A" address)))))

#+sbcl
(defun %ensure-connected-stream (usock)
  "Attach a binary stream once TCP is connected."
  (let ((stream (usocket:socket-stream usock))
        (impl (%impl-socket usock)))
    (when (or (null stream)
              (not (streamp stream))
              (not (open-stream-p stream)))
      ;; :none — we I/O via socket-send/receive + register-io, not the stream.
      ;; :full buffering on Windows can desync keep-alive reuse (INVALID-VERSION).
      (setf (usocket:socket-stream usock)
            (sb-bsd-sockets:socket-make-stream
             impl
             :input t :output t :buffering :none
             :element-type '(unsigned-byte 8)))))
  usock)

;; SOL_SOCKET / SO_ERROR — enough for connect-completion check.
(defconstant +sol-socket+
  #+darwin 65535
  #+linux 1
  #+(or win32 windows) #xffff
  #-(or darwin linux win32 windows) 1)

(defconstant +so-error+
  #+darwin 4103
  #+linux 4
  #+(or win32 windows) #x1007
  #-(or darwin linux win32 windows) 4)

(defun %socket-so-error (fd)
  "Return SO_ERROR errno for FD, or NIL if getsockopt unavailable/fails."
  (handler-case
      (cffi:with-foreign-objects ((err :int) (len :int))
        (setf (cffi:mem-ref len :int) (cffi:foreign-type-size :int))
        (let ((rc (cffi:foreign-funcall "getsockopt" :int fd
                                        :int +sol-socket+ :int +so-error+
                                        :pointer err :pointer len :int)))
          (when (zerop rc)
            (cffi:mem-ref err :int))))
    (error () nil)))

#+sbcl
(defun %try-connect-addr (addr port)
  "Nonblocking connect to one ADDR.
Returns (values usock :connected|:pending), or (values nil error) on immediate failure."
  (let* ((ipv6 (= 16 (length addr)))
         (sock (make-instance (if ipv6
                                  'sb-bsd-sockets:inet6-socket
                                  'sb-bsd-sockets:inet-socket)
                              :type :stream :protocol :tcp))
         (usock nil)
         (ok nil))
    (unwind-protect
         (progn
           (ignore-errors
             (setf (sb-bsd-sockets:sockopt-tcp-nodelay sock) t))
           (setf (sb-bsd-sockets:non-blocking-mode sock) t)
           (setf usock (usocket::make-stream-socket
                        :socket sock
                        :stream usocket::*dummy-stream*))
           #+win32
           (let ((outcome (%wsa-connect sock addr port)))
             (case outcome
               (:connected
                (%ensure-connected-stream usock)
                (setf ok t)
                (values usock :connected))
               (:pending
                (setf ok t)
                (values usock :pending))
               (t
                (values nil (make-condition
                             'http-connection-error
                             :message (format nil "~A (~D)"
                                              (%wsa-error-name outcome) outcome))))))
           #-win32
           (handler-case
               (progn
                 (sb-bsd-sockets:socket-connect sock addr port)
                 (%ensure-connected-stream usock)
                 (setf ok t)
                 (values usock :connected))
             (error (e)
               (if (%in-progress-condition-p e)
                   (progn
                     (setf ok t)
                     (values usock :pending))
                   (values nil e)))))
      (unless ok
        (ignore-errors (sb-bsd-sockets:socket-close sock))))))

(defun tcp-connect-nb (host port &key addresses timeout on-async)
  "Start TCP connect without blocking the event loop when possible.

Returns (values usocket status untried) where STATUS is:
  :connected — ready for I/O
  :pending   — arm register-io :write, then TCP-CONNECT-FINISH
  :async     — (USOCKET is NIL) the connect runs on a worker thread, which
               calls ON-ASYNC with (usocket nil) or (nil condition)

On SBCL, tries each DNS address until one connects or goes pending
(immediate refusals/unreachable skip to the next; EINPROGRESS stops the walk).
UNTRIED are the addresses left then: when the pending connect fails, call again
with them as ADDRESSES (#223).
Other Lisps have no nonblocking connect here: given ON-ASYNC, the blocking
connect (bounded by TIMEOUT seconds) runs on its own thread, so the loop and
its connect timeout keep running (#139); without it, it blocks the caller. They
try each of ADDRESSES in turn."
  #+sbcl
  (declare (ignore timeout on-async))
  #+sbcl
  (return-from tcp-connect-nb
    (let ((addrs (if addresses
                     (mapcar #'%parse-address addresses)
                     (%resolve-inet-addresses host)))
          (last-err nil))
      (loop for (addr . untried) on addrs
            do (multiple-value-bind (usock status-or-err)
                   (%try-connect-addr addr port)
                 (if usock
                     (return (values usock status-or-err untried))
                     (setf last-err status-or-err)))
            finally (error 'http-connection-error
                           :message (format nil "connect ~A:~A failed: ~A"
                                            host port
                                            (or last-err "no addresses"))))))
  #-sbcl
  (labels ((dial (targets)
             (handler-case (tcp-connect (first targets) port :timeout timeout)
               (http-connection-error (e)
                 (if (rest targets) (dial (rest targets)) (error e)))))
           (connect ()
             (let ((usock (dial (or addresses (list host)))))
               (set-socket-nonblocking usock t)
               usock)))
    (if on-async
        (progn
          (stack-concurrency:make-thread
           (lambda ()
             (multiple-value-bind (usock condition)
                 (handler-case (values (connect) nil)
                   (error (e) (values nil e)))
               (funcall on-async usock condition)))
           :name (format nil "http-backend-async connect ~A:~A" host port))
          (values nil :async))
        (values (connect) :connected))))

(defun tcp-connect-finish (usock)
  "After writable interest: finish nonblocking connect.
Returns T when connected. Signals HTTP-CONNECTION-ERROR on failure.
Returns NIL if connect still pending (spurious wakeup)."
  #+sbcl
  (let* ((impl (%impl-socket usock))
         (fd (ignore-errors (sb-bsd-sockets:socket-file-descriptor impl)))
         (err (and fd (%socket-so-error fd))))
    (cond
      ((and err (plusp err))
       (error 'http-connection-error
              :message (format nil "connect failed: errno ~A" err)))
      (t
       (handler-case
           (progn
             (sb-bsd-sockets:socket-peername impl)
             (%ensure-connected-stream usock)
             (setf (sb-bsd-sockets:non-blocking-mode impl) t)
             t)
         (error (e)
           (let ((msg (princ-to-string e)))
             (cond
               ((or (search "EINPROGRESS" msg :test #'char-equal)
                    (search "not connected" msg :test #'char-equal)
                    (search "ENOTCONN" msg :test #'char-equal)
                    (search "EINVAL" msg :test #'char-equal))
                nil)
               ;; Windows: SO_ERROR (an out-parameter, always reliable) says no
               ;; error, and getpeername's own code may be lost (#141): not
               ;; connected yet.
               #+win32
               ((eql err 0) nil)
               (t
                (error 'http-connection-error
                       :message (format nil "connect failed: ~A" e))))))))))
  #-sbcl
  (progn
    (set-socket-nonblocking usock t)
    t))

;;; --- Other POSIX Lisps: recv / send on the descriptor ---------------------
;;;
;;; SBCL reads and writes through sb-bsd-sockets. Other Lisps (CCL, ECL) had
;;; only the usocket stream, and READ-SEQUENCE on it waits until the buffer is
;;; full or the peer closes: a keep-alive response never returned and the event
;;; loop stopped in the read (#101, seen once CCL 1.14 arm64 could compile
;;; SEND-ASYNC). There the descriptor is set O_NONBLOCK and recv / send go
;;; through CFFI, as the Windows path does, so a read returns what has
;;; arrived and a would-block returns NIL.

#+http-backend-async-posix-io
(progn
  (defconstant +f-getfl+ 3)
  (defconstant +f-setfl+ 4)
  (defconstant +o-nonblock+ #+linux #x800 #-linux 4)
  ;; MSG_DONTWAIT as well, should O_NONBLOCK not be set; MSG_NOSIGNAL (Linux)
  ;; so a peer that closed gives EPIPE, not SIGPIPE.
  (defconstant +msg-flags+ #+linux (logior #x40 #x4000) #-linux #x80)
  (defconstant +eintr+ 4)
  (defconstant +eagain+ #+linux 11 #-linux 35)

  (defun %errno ()
    (cffi:mem-ref (cffi:foreign-funcall #+linux "__errno_location" #-linux "__error"
                                        :pointer)
                  :int))

  (defun %set-fd-nonblocking (fd nonblocking)
    (let ((flags (cffi:foreign-funcall "fcntl" :int fd :int +f-getfl+ :int)))
      (when (>= flags 0)
        ;; the flags are a variadic argument: Apple arm64 passes those on the stack (#198)
        (cffi:foreign-funcall-varargs "fcntl" (:int fd :int +f-setfl+)
                                      :int (if nonblocking
                                               (logior flags +o-nonblock+)
                                               (logandc2 flags +o-nonblock+))
                                      :int))))

  (defun %posix-io (usock operation octets start end)
    "recv (OPERATION :RECV) into, or send (:SEND) from, OCTETS[START,END) on
USOCK's descriptor. → count (0 = EOF for :RECV), NIL for would-block; any
other error → HTTP-CONNECTION-ERROR."
    (let* ((fd (socket-fd usock))
           (len (- end start))
           (buf (if (and (typep octets '(simple-array (unsigned-byte 8) (*)))
                         (zerop start))
                    octets
                    (let ((copy (make-array len :element-type '(unsigned-byte 8))))
                      (when (eq operation :send)
                        (replace copy octets :start2 start :end2 end))
                      copy)))
           (n 0) (err 0))
      (cffi:with-pointer-to-vector-data (ptr buf)
        (setf n (if (eq operation :recv)
                    (cffi:foreign-funcall "recv" :int fd :pointer ptr
                                                 :size len :int +msg-flags+ :long)
                    (cffi:foreign-funcall "send" :int fd :pointer ptr
                                                 :size len :int +msg-flags+ :long)))
        (when (minusp n)
          (setf err (%errno))))
      (cond
        ((not (minusp n))
         (when (and (eq operation :recv) (not (eq buf octets)))
           (replace octets buf :start1 start :end2 n))
         n)
        ((member err (list +eagain+ +eintr+)) nil)
        (t (error 'http-connection-error
                  :message (format nil "socket ~(~a~) failed: errno ~d"
                                   operation err)))))))

;;; --- Windows: recv / send through Winsock directly ---------------------------
;;;
;;; SB-BSD-SOCKETS declares recvfrom / send as returning SSIZE-T (64-bit on
;;; win64), but Winsock's return an int. A failed call leaves -1 in EAX; the
;;; upper half of RAX is zero, so SBCL reads 4294967295, the (= len -1) error
;;; test never fires and WSAGetLastError is never read: a socket the peer reset
;;; (WSAECONNRESET) looked like a huge count, which we had to treat as
;;; would-block, so the request waited for its timeout (#57). Calling recv /
;;; send with an :int return type and reading WSAGetLastError right after
;;; gives the real outcome.

(defconstant +wsaeintr+ 10004)
(defconstant +wsaewouldblock+ 10035)
(defconstant +wsaeinprogress+ 10036)

(defun %wsa-error-name (code)
  (case code
    (0 "error code lost")
    (10004 "WSAEINTR") (10035 "WSAEWOULDBLOCK") (10036 "WSAEINPROGRESS")
    (10037 "WSAEALREADY") (10038 "WSAENOTSOCK") (10047 "WSAEAFNOSUPPORT")
    (10048 "WSAEADDRINUSE") (10049 "WSAEADDRNOTAVAIL") (10050 "WSAENETDOWN")
    (10051 "WSAENETUNREACH") (10052 "WSAENETRESET") (10053 "WSAECONNABORTED")
    (10054 "WSAECONNRESET") (10055 "WSAENOBUFS") (10057 "WSAENOTCONN")
    (10058 "WSAESHUTDOWN") (10060 "WSAETIMEDOUT") (10061 "WSAECONNREFUSED")
    (10065 "WSAEHOSTUNREACH")
    (t "WSA error")))

;;; SBCL on Windows can clear the thread's last error between a failed
;;; Winsock call and the WSAGetLastError call after it: under GC load a
;;; nonblocking connect or recv then reads 0 ("The operation completed
;;; successfully"), not WSAEWOULDBLOCK (#141). Wrapping the two calls in
;;; WITHOUT-GCING or WITHOUT-INTERRUPTS does not stop it. A lost code is
;;; read as "not done yet": the poll that follows and SO_ERROR (an
;;; out-parameter) give the real outcome.

(defun %wsa-pending-code-p (code)
  "True when Winsock error CODE after a failed nonblocking connect, recv or
send means the operation is not done yet: WSAEWOULDBLOCK, WSAEINPROGRESS,
WSAEINTR, or 0 (the code was lost, #141)."
  (and (member code (list 0 +wsaewouldblock+ +wsaeintr+ +wsaeinprogress+)) t))

#+http-backend-async-wsa-io
(defun %wsa-set-nonblocking (handle nonblocking)
  "Set or clear FIONBIO on the SOCKET HANDLE; a failure → HTTP-CONNECTION-ERROR."
  (cffi:with-foreign-object (mode :uint32)
    (setf (cffi:mem-ref mode :uint32) (if nonblocking 1 0))
    (unless (zerop (cffi:foreign-funcall "ioctlsocket" :uintptr handle
                                                       :uint32 #x8004667E ; FIONBIO
                                                       :pointer mode :int))
      (let ((err (cffi:foreign-funcall "WSAGetLastError" :int)))
        (error 'http-connection-error
               :message (format nil "ioctlsocket FIONBIO failed: ~a (~d)"
                                (%wsa-error-name err) err))))))

#+(and sbcl win32)
(defun %wsa-connect (sock addr port)
  "connect nonblocking SB-BSD-SOCKETS socket SOCK to ADDR (4 or 16 octets)
and PORT through Winsock, reading WSAGetLastError right after (#141).
→ :CONNECTED, :PENDING, or the Winsock error code."
  (let* ((handle (sb-bsd-sockets:socket-file-descriptor sock))
         (ipv6 (= 16 (length addr)))
         ;; sockaddr_in6 is 28 bytes, address at 8; sockaddr_in 16, at 4
         (size (if ipv6 28 16)))
    (cffi:with-foreign-object (sa :uint8 size)
      (dotimes (i size)
        (setf (cffi:mem-aref sa :uint8 i) 0))
      (setf (cffi:mem-ref sa :uint16 0) (if ipv6 23 2) ; AF_INET6 / AF_INET
            (cffi:mem-aref sa :uint8 2) (ldb (byte 8 8) port)
            (cffi:mem-aref sa :uint8 3) (ldb (byte 8 0) port))
      (dotimes (i (length addr))
        (setf (cffi:mem-aref sa :uint8 (+ (if ipv6 8 4) i)) (aref addr i)))
      (if (zerop (cffi:foreign-funcall "connect" :uintptr handle :pointer sa
                                                 :int size :int))
          :connected
          (let ((err (cffi:foreign-funcall "WSAGetLastError" :int)))
            (if (%wsa-pending-code-p err) :pending err))))))

#+(or (and sbcl win32) http-backend-async-wsa-io)
(defun %wsa-io (usock operation octets start end)
  "recv (OPERATION :RECV) into, or send (:SEND) from, OCTETS[START,END) on
USOCK's SOCKET. → count (0 = EOF for :RECV), NIL for would-block; any other
Winsock error → HTTP-CONNECTION-ERROR."
  (let* ((handle (socket-fd usock))
         (len (- end start))
         (buf (if (and (typep octets '(simple-array (unsigned-byte 8) (*)))
                       (zerop start))
                  octets
                  (let ((copy (make-array len :element-type '(unsigned-byte 8))))
                    (when (eq operation :send)
                      (replace copy octets :start2 start :end2 end))
                    copy)))
         (n 0) (err 0))
    (cffi:with-pointer-to-vector-data (ptr buf)
      (setf n (if (eq operation :recv)
                  (cffi:foreign-funcall "recv" :uintptr handle :pointer ptr
                                               :int len :int 0 :int)
                  (cffi:foreign-funcall "send" :uintptr handle :pointer ptr
                                               :int len :int 0 :int)))
      (when (minusp n)
        (setf err (cffi:foreign-funcall "WSAGetLastError" :int))))
    (cond
      ((not (minusp n))
       (when (and (eq operation :recv) (not (eq buf octets)))
         (replace octets buf :start1 start :end2 n))
       n)
      ((%wsa-pending-code-p err) nil)
      (t (error 'http-connection-error
                :message (format nil "socket ~(~a~) failed: ~a (~d)"
                                 operation (%wsa-error-name err) err))))))

(defun socket-send-octets (usock octets start end)
  "Write OCTETS[START,END). Returns bytes sent, or NIL if would-block."
  (let* ((len (- end start))
         (impl (%impl-socket usock))
         (send (%soft :sb-bsd-sockets "SOCKET-SEND")))
    (when (zerop len) (return-from socket-send-octets 0))
    #+(or (and sbcl win32) http-backend-async-wsa-io)
    (return-from socket-send-octets (%wsa-io usock :send octets start end))
    #+http-backend-async-posix-io
    (return-from socket-send-octets (%posix-io usock :send octets start end))
    (cond
      (send
       ;; SBCL SOCKET-SEND has no offset — displace for partial sends.
       (let ((buf (if (zerop start)
                      octets
                      (make-array len
                                  :element-type '(unsigned-byte 8)
                                  :displaced-to octets
                                  :displaced-index-offset start)))
             (eintr (%soft-class :sb-bsd-sockets "INTERRUPTED-ERROR"))
             (op-in-prog (%soft-class :sb-bsd-sockets "OPERATION-IN-PROGRESS")))
         (handler-case
             (let ((n (funcall send impl buf len)))
               ;; Same Windows guard as recv: -1 leaked as unsigned is not a count.
               (if (and (integerp n) (<= 0 n len))
                   n
                   nil))
           (error (e)
             (cond
               ((and eintr (typep e eintr)) nil)
               ((and op-in-prog (typep e op-in-prog)) nil)
               ((%would-block-p e) nil)
               (t (error 'http-connection-error
                         :message (format nil "socket send failed: ~A" e))))))))
      (t
       (let ((stream (socket-byte-stream usock)))
         (handler-case
             (progn
               (write-sequence octets stream :start start :end end)
               (force-output stream)
               len)
           ((or usocket:socket-error stream-error) (e)
             (if (%would-block-p e)
                 nil
                 (error 'http-connection-error
                        :message (format nil "socket send failed: ~A" e))))))))))

(defun socket-recv-octets (usock buffer)
  "Read into BUFFER. Returns byte count, 0 on EOF, NIL if would-block. A
   socket error (the peer reset it) → HTTP-CONNECTION-ERROR."
  #+(or (and sbcl win32) http-backend-async-wsa-io)
  (return-from socket-recv-octets (%wsa-io usock :recv buffer 0 (length buffer)))
  #+http-backend-async-posix-io
  (return-from socket-recv-octets (%posix-io usock :recv buffer 0 (length buffer)))
  (let* ((impl (%impl-socket usock))
         (recv (%soft :sb-bsd-sockets "SOCKET-RECEIVE")))
    (cond
      (recv
       (let ((eintr (%soft-class :sb-bsd-sockets "INTERRUPTED-ERROR")))
         (handler-case
             (multiple-value-bind (buf n)
                 (funcall recv impl buffer (length buffer))
               (declare (ignore buf))
               ;; NIL length → would-block on nonblocking SBCL sockets. An
               ;; out-of-range count is never data (Windows SBCL reads recv's
               ;; -1 as 4294967295; that platform goes through %WSA-IO).
               (if (and (integerp n) (<= 0 n (length buffer)))
                   n
                   nil))
           (error (e)
             (cond
               ((and eintr (typep e eintr)) nil)
               ((%would-block-p e) nil)
               (t (error 'http-connection-error
                         :message (format nil "socket recv failed: ~A" e))))))))
      (t
       (let ((stream (socket-byte-stream usock)))
         (handler-case
             (read-sequence buffer stream)
           (end-of-file () 0)
           ((or usocket:socket-error stream-error) (e)
             (if (%would-block-p e)
                 nil
                 (error 'http-connection-error
                        :message (format nil "socket recv failed: ~A" e))))))))))

(defun %close-impl-socket (usock)
  #+miser
  (if (miser-socket:tcp-socket-p usock)
      (ignore-errors (miser-socket:socket-close usock))
      (ignore-errors (usocket:socket-close usock)))
  ;; Not USOCKET:SOCKET-CLOSE, which closes the stream only: a pending
  ;; connect has none yet, so its descriptor stayed open until a GC. This
  ;; also makes the socket forget its descriptor, whose number the next
  ;; connection gets.
  #+sbcl
  (ignore-errors (sb-bsd-sockets:socket-close (%impl-socket usock) :abort t))
  #-(or miser sbcl)
  (ignore-errors (usocket:socket-close usock)))

(defun close-socket (usock)
  (when usock
    (let ((held (%take-held-fd usock)))
      (unwind-protect
           (when held (funcall (cdr held) (car held)))
        ;; After a real detach the socket is retired; this closes a test
        ;; detacher's usocket and is a no-op for Miser.
        (%close-impl-socket usock)))))

(defvar *probe-idle-sockets* t
  "When T, SOCKET-IDLE-OPEN-P probes a pooled cleartext socket before reuse.
   Tests bind it to NIL to exercise the stale-socket retry.")

(defun socket-idle-open-p (usock)
  "T when idle USOCK still looks open: a nonblocking recv would block.
   EOF (the peer closed it, e.g. its keep-alive timeout fired), stray octets
   or an error mean it must not carry another request. Raw socket-receive
   (SBCL) or recv (%POSIX-IO) only -- a stream read would block -- and never
   on a TLS socket, whose records the probe would consume."
  (if (or (not *probe-idle-sockets*)
          (and (null (%soft :sb-bsd-sockets "SOCKET-RECEIVE"))
               (not (or (member :http-backend-async-posix-io *features*)
                        (member :http-backend-async-wsa-io *features*)))))
      t
      (let ((probe (make-array 1 :element-type '(unsigned-byte 8))))
        (handler-case (null (socket-recv-octets usock probe))
          (error () nil)))))
