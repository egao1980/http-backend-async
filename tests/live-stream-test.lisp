(in-package #:http-backend-async/tests)

;;; #70: the blocking SEND with :WANT-STREAM T returns at the headers with the
;;; live body; each SSE event reaches the reader as it arrives, not in one
;;; burst at the end. A gate origin proves it: after each event it waits for
;;; the reader to acknowledge that event before it sends the next one, so a
;;; buffered body would stall every gate.

(defun %gate-write (stream string)
  (write-sequence (babel:string-to-octets string :encoding :utf-8) stream)
  (force-output stream))

(defun %gate-chunk (stream text)
  (%gate-write stream (format nil "~X~C~C~A~C~C" (length (babel:string-to-octets text))
                              #\Return #\Newline text #\Return #\Newline)))

(defstruct gate-origin
  url
  (gate (stack-concurrency:make-semaphore :name "sse-gate"))
  (stalls 0)                  ; gates that timed out: the reader never saw it
  (sent '())                  ; (index . seconds since start), newest first
  (write-failed-at nil)       ; seconds since start, once the peer is gone
  (start (get-internal-real-time)))

(defun %gate-seconds (origin)
  (float (/ (- (get-internal-real-time) (gate-origin-start origin))
            internal-time-units-per-second)))

(defun %gate-serve (origin stream &key (events 5) (first-delay 0) (gap 0)
                                    (gate-timeout 3) (gated t))
  "One chunked text/event-stream answer: EVENTS events `data: eN`. Before the
   first, FIRST-DELAY seconds; after each, wait for the reader's ack (GATED)
   up to GATE-TIMEOUT, then GAP seconds."
  (when (%drip-read-request stream)
    (%gate-write stream (format nil "HTTP/1.1 200 OK~C~CContent-Type: text/event-stream~C~CTransfer-Encoding: chunked~C~CConnection: close~C~C~C~C"
                                #\Return #\Newline #\Return #\Newline
                                #\Return #\Newline #\Return #\Newline
                                #\Return #\Newline))
    (sleep first-delay)
    (handler-case
        (progn
          (dotimes (i events)
            (%gate-chunk stream (format nil "data: e~D~%~%" i))
            (push (cons i (%gate-seconds origin)) (gate-origin-sent origin))
            (when gated
              (unless (stack-concurrency:wait-on-semaphore (gate-origin-gate origin)
                                                           :timeout gate-timeout)
                (incf (gate-origin-stalls origin))))
            (sleep gap))
          (%gate-write stream (format nil "0~C~C~C~C"
                                      #\Return #\Newline #\Return #\Newline)))
      (error ()
        (setf (gate-origin-write-failed-at origin) (%gate-seconds origin))))))

(defvar *gate-origin-serve-args* nil
  "Serve args the next GATE-ORIGIN setup passes to %GATE-SERVE.")

(deffixture gate-origin ()
  "One connection served by %GATE-SERVE with *GATE-ORIGIN-SERVE-ARGS*;
   yields the GATE-ORIGIN."
  (let* ((serve-args *gate-origin-serve-args*)
         (origin (make-gate-origin))
         (server (usocket:socket-listen "127.0.0.1" 0 :reuseaddress t
                                                      :element-type '(unsigned-byte 8)))
         (port (usocket:get-local-port server))
         (thread
           (stack-concurrency:make-thread
            (lambda ()
              (handler-case
                  (let ((c (usocket:socket-accept server
                                                  :element-type '(unsigned-byte 8))))
                    (unwind-protect
                         (apply #'%gate-serve origin (usocket:socket-stream c)
                                serve-args)
                      (ignore-errors (usocket:socket-close c))))
                (error () nil)))
            :name "sse-gate-origin")))
    (setf (gate-origin-url origin) (format nil "http://127.0.0.1:~D/sse" port))
    (yield origin)
    (%wait-until (lambda () (not (stack-concurrency:thread-alive-p thread))) 10)
    (ignore-errors (usocket:socket-close server))
    (when (stack-concurrency:thread-alive-p thread)
      (ignore-errors (stack-concurrency:destroy-thread thread)))))

(defun %sync-live (url timeout &key bound)
  "Blocking SEND, :WANT-STREAM T: the response as returned. BOUND keeps the
   caller's event loop bound (as cl-stack-code does); else none is."
  (if bound
      (http:request :get url :timeout timeout :want-stream t)
      (let ((event-protocol:*event-backend* nil)
            (event-protocol:*event-loop* nil))
        (http:request :get url :timeout timeout :want-stream t))))

(defun %read-lf-line (stream)
  "One LF-terminated line as a string (without the LF), NIL at EOF."
  (let ((out (make-array 0 :element-type '(unsigned-byte 8)
                           :adjustable t :fill-pointer 0)))
    (loop for b = (read-byte stream nil nil)
          do (cond ((null b)
                    (return (and (plusp (length out))
                                 (babel:octets-to-string out :encoding :utf-8))))
                   ((= b 10)
                    (return (babel:octets-to-string out :encoding :utf-8)))
                   (t (vector-push-extend b out))))))

(defun %pump-threads ()
  (remove-if-not (lambda (th)
                   (and (stack-concurrency:thread-alive-p th)
                        (search "stream pump" (stack-concurrency:thread-name th))))
                 (stack-concurrency:all-threads)))

(defun %wait-until (predicate seconds)
  (loop with end = (+ (get-internal-real-time)
                      (* seconds internal-time-units-per-second))
        until (or (funcall predicate) (> (get-internal-real-time) end))
        do (sleep 0.05))
  (funcall predicate))

(deftest-parametrize sync-want-stream-delivers-each-event-as-it-arrives
    ((bound)
     (nil)
     ;; the caller bound its own loop: the request runs on a private one
     (t))
  (with-async-test (eb el hb)
    (declare (ignore eb el hb))
    (let ((*gate-origin-serve-args* (list :events 5 :first-delay 1 :gap 0.3)))
      (with-fixture (origin gate-origin)
        (let* ((res (%sync-live (gate-origin-url origin) '(:connect 5 :read 5)
                                :bound bound))
               (returned-at (%gate-seconds origin))
               (seen '()))
          (ok (= 200 (response-status res)))
          (ok (streamp (response-body res)) "the body is the live stream")
          (ok (< returned-at 0.9)
              (format nil "SEND returned at the headers (~,2F s), before the first event"
                      returned-at))
          (let ((s (body-stream res)))
            (unwind-protect
                 (loop for line = (%read-lf-line s)
                       while line
                       when (and (> (length line) 6) (string= "data: " line :end2 6))
                         do (push (cons (subseq line 6) (%gate-seconds origin)) seen)
                            (stack-concurrency:signal-semaphore (gate-origin-gate origin)))
              (close (response-body res))))
          (setf seen (nreverse seen))
          (ok (equal '("e0" "e1" "e2" "e3" "e4") (mapcar #'car seen)))
          (ok (zerop (gate-origin-stalls origin))
              (format nil "each event reached the reader before the next was sent (~D stalls)"
                      (gate-origin-stalls origin)))
          (let ((first-seen (cdr (first seen)))
                (last-sent (cdr (first (gate-origin-sent origin)))))
            (ok (and first-seen last-sent (< (+ first-seen 0.8) last-sent))
                (format nil "first event read at ~,2F s, last sent at ~,2F s"
                        first-seen last-sent)))
          (ok (%wait-until (lambda () (null (%pump-threads))) 3)
              "the pump ends with the body"))))))

(deftest sync-want-stream-close-ends-the-request
  ;; The reader stops after one event: CLOSE ends the request, so the origin
  ;; sees the connection go and the pump thread exits.
  (with-async-test (eb el hb)
    (declare (ignore eb el hb))
    (let ((*gate-origin-serve-args* (list :events 100 :gap 0.1 :gated nil)))
      (with-fixture (origin gate-origin)
        (let* ((res (%sync-live (gate-origin-url origin) '(:connect 5 :read 5)
                                :bound t))
               (s (body-stream res))
               (line (loop for l = (%read-lf-line s)
                           while l
                           when (plusp (length l)) return l))
               (closed-at nil))
          (ok (equal "data: e0" line))
          (close (response-body res))
          (setf closed-at (%gate-seconds origin))
          (ok (%wait-until (lambda () (gate-origin-write-failed-at origin)) 5)
              "the origin saw the connection close")
          (let ((failed (gate-origin-write-failed-at origin)))
            (ok (and failed (< failed (+ closed-at 3)))
                (format nil "closed at ~,2F s, origin noticed at ~A" closed-at failed)))
          (ok (%wait-until (lambda () (null (%pump-threads))) 3)
              "the pump thread ended"))))))

(deftest sync-want-stream-read-timeout-ends-the-live-body
  ;; Headers, one event, then silence: the :READ (idle) limit fails the read,
  ;; not the SEND, which returned at the headers.
  (with-async-test (eb el hb)
    (declare (ignore eb el hb))
    (let ((*gate-origin-serve-args* (list :events 1 :gap 8 :gated nil)))
      (with-fixture (origin gate-origin)
        (let* ((res (%sync-live (gate-origin-url origin) '(:connect 5 :read 1)))
               (s (body-stream res))
               (c (handler-case (loop while (%read-lf-line s)) (http-timeout-error (e) e)))
               (at (%gate-seconds origin)))
          (ignore-errors (close (response-body res)))
          (ok (typep c 'http-timeout-error) (format nil "~A" c))
          (ok (< at 4) (format nil "failed at ~,2F s" at))
          (ok (%wait-until (lambda () (null (%pump-threads))) 3)
              "the pump thread ended"))))))

(defparameter +h2-drip-path+ "/http-backend-async/h2-drip"
  "#73: the H2 :want-stream test drips from a local origin. It used
   httpbingo.org /drip, which once closed a Windows runner's TLS connection
   before any header.")

(http2/server:define-exact-handler "/http-backend-async/h2-drip"
    (lambda (connection stream)
      ;; Headers at once, then one octet every 1.5 s; the last ends the stream.
      (http2/core:send-headers stream '((:status "200")
                                        ("content-type" "application/octet-stream")))
      (http2/core:flush-http2-data connection)
      (dotimes (i 3)
        (unless (zerop i) (sleep 1.5))
        (http2/core:write-data-frame stream
                                     (make-array 1 :element-type '(unsigned-byte 8)
                                                   :initial-element 42)
                                     :end-stream (= i 2))
        (http2/core:flush-http2-data connection))))

(deffixture h2-drip-origin ()
  "Run an HTTP/2 TLS origin (http2's threaded server, ALPN h2,
   tests/certs/origin.crt) on a loopback port; yields the drip URL."
  (let ((server nil) (url nil))
    (multiple-value-setq (server url)
                         (http2/server:start 0 :dispatcher 'http2/server:detached-tls-threaded-dispatcher
                                             ;; the address the URL names: "localhost" (the
                                             ;; default) can bind ::1 only (CCL)
                                               :host "127.0.0.1"
                                               :certificate-file (%test-cert "origin.crt")
                                               :private-key-file (%test-cert "origin.key")))
    (yield (format nil "https://127.0.0.1:~D~A" (puri:uri-port url)
                   +h2-drip-path+))
    (ignore-errors (http2/server:stop server))))

(defun %h2-drip-request (url)
  "The drip request: blocking SEND, no loop bound, :WANT-STREAM T."
  (let ((event-protocol:*event-backend* nil)
        (event-protocol:*event-loop* nil))
    (http:request :get url
                  :client (make-http-client *http-backend* :verify nil)
                  ;; identity here; encoded-stream-test covers gzip and br
                  ;; (http-protocol#47)
                  :accept-encoding nil
                  :timeout '(:connect 5 :read 5)
                  :want-stream t)))

(deftest sync-want-stream-h2-local
  "H2 :want-stream via the blocking SEND: octets arrive over time (#73)."
  (with-async-test (eb el hb)
    (declare (ignore eb el))
    (let ((*http-backend* hb))
      (with-fixture (url h2-drip-origin)
        (let* ((start (get-internal-real-time))
               (res (%h2-drip-request url))
               (returned (%elapsed-since start))
               (s (body-stream res))
               (times '()))
          (unwind-protect
               (loop for b = (read-byte s nil nil)
                     while b do (push (%elapsed-since start) times))
            (close (response-body res)))
          (setf times (nreverse times))
          (ok (= 200 (response-status res)))
          (ok (eq :http/2 (response-http-version res)))
          (ok (= 3 (length times)))
          (ok (and times
                   (< returned (- (car (last times)) 1.0))
                   (< (first times) (- (car (last times)) 1.0)))
              (format nil "returned ~,2F s; octets at ~{~,2F~^ ~}"
                      returned times)))))))
