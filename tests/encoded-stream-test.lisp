(in-package #:http-backend-async/tests)

(deftest accept-encoding-is-silent-about-a-missing-optional-coding
  "#179: snappy (or another optional coding) not loaded is left out of
   Accept-Encoding without a warning."
  (let ((warnings '()))
    (handler-bind ((warning (lambda (w) (push w warnings) (muffle-warning w))))
      (http-backend-async::%accept-encoding-header :default))
    (ok (null warnings) (format nil "~{~A~^; ~}" warnings))))

;;; http-protocol#47: a text/event-stream with Content-Encoding gzip (the
;;; Anthropic API answers so) must reach the reader one event at a time, as
;;; an identity body does (#70). The origin flushes one compressed block per
;;; event, then waits for the reader to acknowledge that event before it
;;; sends the next, so a decoder that waits for a full buffer stalls a gate.

(defun %encoded-serve (origin stream chunks coding &key (gate-timeout 3))
  "One chunked text/event-stream answer with Content-Encoding CODING: each
   of CHUNKS (octet vectors, one flushed block per event, then the end) in
   its own HTTP chunk. Wait for the reader's ack after every event chunk."
  (when (%drip-read-request stream)
    (%gate-write stream (format nil "HTTP/1.1 200 OK~C~CContent-Type: text/event-stream~C~CContent-Encoding: ~A~C~CTransfer-Encoding: chunked~C~CConnection: close~C~C~C~C"
                                #\Return #\Newline #\Return #\Newline coding
                                #\Return #\Newline #\Return #\Newline
                                #\Return #\Newline #\Return #\Newline))
    (handler-case
        (loop for (chunk . more) on chunks
              for i from 0
              do (%gate-write stream (format nil "~X~C~C" (length chunk) #\Return #\Newline))
                 (write-sequence chunk stream)
                 (%gate-write stream (format nil "~C~C" #\Return #\Newline))
                 (push (cons i (%gate-seconds origin)) (gate-origin-sent origin))
                 ;; the last chunk only ends the encoding: no event to ack
                 (when more
                   (unless (stack-concurrency:wait-on-semaphore (gate-origin-gate origin)
                                                                :timeout gate-timeout)
                     (incf (gate-origin-stalls origin))))
              finally (%gate-write stream (format nil "0~C~C~C~C"
                                                  #\Return #\Newline #\Return #\Newline)))
      (error ()
        (setf (gate-origin-write-failed-at origin) (%gate-seconds origin))))))

(defvar *encoded-origin-chunks* nil
  "Chunks the next ENCODED-ORIGIN setup serves.")

(defvar *encoded-origin-coding* nil
  "Content-Encoding the next ENCODED-ORIGIN setup names.")

(deffixture encoded-origin ()
  "Like the gate origin: one connection served by %ENCODED-SERVE. Setup
   reads *ENCODED-ORIGIN-CHUNKS* and *ENCODED-ORIGIN-CODING*; yields the
   GATE-ORIGIN."
  (let* ((chunks *encoded-origin-chunks*)
         (coding *encoded-origin-coding*)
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
                         (%encoded-serve origin (usocket:socket-stream c) chunks coding)
                      (ignore-errors (usocket:socket-close c))))
                (error () nil)))
            :name "encoded-sse-origin")))
    (setf (gate-origin-url origin) (format nil "http://127.0.0.1:~D/sse" port))
    (yield origin)
    ;; an unacked gate times out in 3 s; then the thread ends
    (%wait-until (lambda () (not (stack-concurrency:thread-alive-p thread))) 15)
    (ignore-errors (usocket:socket-close server))
    (when (stack-concurrency:thread-alive-p thread)
      (ignore-errors (stack-concurrency:destroy-thread thread)))))

(deftest-parametrize encoded-sse-delivers-each-event-before-the-next-is-sent
    ((coding fixture)
     ("gzip" :gzip)
     ("deflate" :zlib)
     ("br" :br))
  (with-async-test (eb el hb)
    (declare (ignore eb el hb))
    (let ((*encoded-origin-chunks* (compression-protocol/testing:flushed-chunks fixture))
          (*encoded-origin-coding* coding))
      (with-fixture (origin encoded-origin)
        (let* ((res (%sync-live (gate-origin-url origin) '(:connect 5 :read 5)))
               (events (mapcar (lambda (e) (string-right-trim '(#\Newline)
                                                              (babel:octets-to-string e)))
                               compression-protocol/testing:*paced-events*))
               (seen '()))
          (ok (= 200 (response-status res)))
          (let ((s (body-stream res)))
            (unwind-protect
                 (loop for line = (%read-lf-line s)
                       while line
                       when (plusp (length line))
                         do (push (cons line (%gate-seconds origin)) seen)
                            (stack-concurrency:signal-semaphore (gate-origin-gate origin)))
              (close (response-body res))))
          (setf seen (nreverse seen))
          (ok (equal events (mapcar #'car seen))
              (format nil "~A: the three events, decoded" coding))
          (ok (zerop (gate-origin-stalls origin))
              (format nil "~A: each event reached the reader before the next was sent (~D stalls)"
                      coding (gate-origin-stalls origin)))
          (let ((sent (reverse (gate-origin-sent origin))))
            ;; event 1 is stamped before its ack and block 2 after it, so the
            ;; times may be equal on a coarse clock, never reversed
            (ok (and (second seen) (second sent)
                     (<= (cdr (first seen)) (cdr (second sent))))
                (format nil "~A: event 1 read at ~,3F s, block 2 sent at ~,3F s"
                        coding (cdr (first seen)) (cdr (second sent)))))
          (ok (%wait-until (lambda () (null (%pump-threads))) 3)
              "the pump ends with the body"))))))

(defun %drip-encoded (accept-encoding)
  "httpbingo /drip (3 octets over 3 s) with ACCEPT-ENCODING: the response
   and the seconds each octet arrived, from the request."
  (let ((start (get-internal-real-time))
        (res (let ((event-protocol:*event-backend* nil)
                   (event-protocol:*event-loop* nil))
               (http:request :get "https://httpbingo.org/drip?duration=3&numbytes=3&delay=0"
                             :headers '(("user-agent" . "http-backend-async-tests"))
                             :accept-encoding accept-encoding
                             :timeout '(:connect 10 :read 10)
                             :want-stream t)))
        (times '()))
    (let ((s (body-stream res)))
      (unwind-protect
           (loop for b = (read-byte s nil nil)
                 while b do (push (%elapsed-since start) times))
        (close (response-body res))))
    (values res (nreverse times))))

(deftest-parametrize encoded-drip-live
    ((accept-encoding)
     ("gzip")
     ("br"))
  "Live: httpbingo /drip with a compressed body sends an octet about every
   1.5 s; each arrives on its own. Gate with HTTP_ASYNC_H2_LIVE=1."
  (if (not (equal (process-protocol:environment-variable "HTTP_ASYNC_H2_LIVE") "1"))
      (skip "set HTTP_ASYNC_H2_LIVE=1")
      (with-async-test (eb el hb)
        (declare (ignore eb el hb))
        (multiple-value-bind (res times)
            (handler-case (%drip-encoded accept-encoding)
              ((or http-tls-error http-connection-error) (c)
                (values nil c)))
          (if (null res)
              (skip (format nil "httpbingo unreachable: ~A" times))
              (progn
                (ok (= 200 (response-status res)))
                (ok (= 3 (length times)))
                (ok (and (= 3 (length times))
                         (< (first times) (- (third times) 2.0)))
                    (format nil "~A: octets at ~{~,2F~^ ~} s" accept-encoding times))))))))
