(in-package #:http-backend-async)

;;; Blocking SEND on the async engine. Retries use protocol HTTP-RETRY /
;;; HTTP-TIMEOUT.
;;;
;;; With no loop bound by the caller (the usual case), each attempt runs on
;;; the client's ASYNC-IO-GROUP (io-group.lisp, #105): one long-lived I/O
;;; thread and loop shared by every calling thread. :WANT-STREAM T returns at
;;; the headers with the live ASYNC-BODY-INPUT-STREAM as the body (#70); the
;;; I/O loop feeds it, the caller reads it.
;;;
;;; When the caller bound a loop (event-protocol:*event-loop*) the attempt
;;; runs that loop on the caller's thread, as before. A streamed request
;;; there gets a private loop of the same backend and a pump thread: another
;;; thread must never run the caller's loop. An event backend without
;;; WAKE-CALL cannot run a shared loop either: it gets a loop per attempt.

(defun %spawn-stream-pump (backend event-backend event-loop handle feed
                           total-timer)
  "Run EVENT-LOOP on a new thread until FEED finishes, then end the request
   and close the loop (it was made for this call)."
  (flet ((pump ()
           (unwind-protect
                (with-event-backend (event-backend)
                  (with-event-loop-var (event-loop)
                    (loop until (async-body-finished-p feed)
                          do (event-protocol:run event-backend event-loop
                                                 :stop-when-idle nil))))
             ;; The reader CLOSEd early (or the body failed): stop the IO;
             ;; a request that completed is not touched (CANCELED-P).
             (ignore-errors (cancel-request backend handle))
             (when total-timer
               (ignore-errors (cancel event-backend total-timer)))
             (ignore-errors (close-event-loop event-backend event-loop)))))
    (stack-concurrency:make-thread #'pump :name "http-backend-async stream pump")))

(defun %stream-pump-p (event-backend event-loop)
  "T when this backend can hand its loop to a pump thread (WAKE-CALL)."
  (handler-case (progn (event-protocol:wake-call event-backend event-loop (lambda ())) t)
    (error () nil)))

(defun %await-event-context (want-stream-p)
  "(values event-backend event-loop owned-p) for one blocking SEND. A
   streamed request on a loop the caller bound gets a private loop of the
   same backend, so its pump never runs the caller's loop."
  (multiple-value-bind (eb el owned-p) (%ensure-event-context)
    (if (or owned-p (not want-stream-p))
        (values eb el owned-p)
        (let ((private (make-event-loop eb)))
          (if (%stream-pump-p eb private)
              (values eb private t)
              (progn (close-event-loop eb private)
                     (values eb el nil)))))))

(defun %await-send-async (backend client request &key (timeout-seconds 30.0))
  "Run SEND-ASYNC to completion on a fresh/bound event loop. Returns HTTP-RESPONSE.
   :WANT-STREAM T returns at the headers; the body is the live stream, fed
   by a pump thread until it ends. Read it to EOF or CLOSE it. With a loop
   the caller bound, a streamed request runs on a private loop of the same
   event backend (pumped and closed like a fresh one); an event backend
   without WAKE-CALL reads the body whole on a worker first.
   TIMEOUT-SECONDS caps the whole wait, body included; NIL means no cap here
   (SEND-ASYNC's connect / read watchdog still ends a stalled request)."
  (multiple-value-bind (event-backend event-loop owned-p)
      (%await-event-context (http-request-want-stream request))
    (let* ((result nil)
           (err nil)
           (done nil)
           (in-run nil)
           (handle nil)
           (total-timer nil)
           (pumped nil)
           (want-stream-p (http-request-want-stream request))
           (live-p (and want-stream-p owned-p
                        (%stream-pump-p event-backend event-loop))))
      (labels ((finish (res)
                 (setf result res done t)
                 (stop event-backend event-loop))
               (fail (c)
                 (setf err c done t)
                 (stop event-backend event-loop))
               (on-total-timeout ()
                 (let ((c (make-condition
                           'http-timeout-error
                           :message (format nil "sync await timed out after ~,1F s"
                                            timeout-seconds))))
                   (cond
                     ((not done) (fail c))
                     ;; Streaming past the headers: end the body with it.
                     ((and handle (async-request-body-feed handle))
                      (async-body-abort (async-request-body-feed handle) c)
                      (cancel-request backend handle)))))
               (on-response (res)
                 (cond
                   ((not (and want-stream-p (streamp (response-body res))))
                    (finish res))
                   (live-p (finish res))
                   (t
                    (submit event-backend event-loop
                            (lambda () (slurp-octets (body-stream res)))
                            :callback
                            (lambda (octets)
                              (finish
                               (make-instance 'http-response
                                              :status (response-status res)
                                              :headers (response-headers res)
                                              :body octets
                                              :url (response-url res)
                                              :http-version (response-http-version res)
                                              :cookies (response-cookies res)
                                              :history (response-history res)
                                              :request (response-request res))))
                            :error-callback #'fail)))))
        (unwind-protect
             (with-event-backend (event-backend)
               (with-event-loop-var (event-loop)
                 (setf handle
                       (send-async
                        backend client request
                        :callback #'on-response
                        :error-callback #'fail))
                 (when timeout-seconds
                   (setf total-timer
                         (sleep* event-backend event-loop timeout-seconds
                                 :callback #'on-total-timeout)))
                 (setf in-run t)
                 (event-protocol:run event-backend event-loop :stop-when-idle nil)
                 (setf in-run nil)
                 ;; Headers are in and the body still runs: hand the loop to
                 ;; a pump. The watch stops RUN on the pump once the body
                 ;; ends; NIL means it already ended, so close here.
                 (let ((feed (and live-p result (not err)
                                  (typep handle 'async-request-handle)
                                  (async-request-body-feed handle))))
                   (when (and feed
                              (async-body-watch-finish
                               feed
                               (lambda ()
                                 (ignore-errors
                                  (event-protocol:wake-call event-backend event-loop
                                             (lambda ()
                                               (stop event-backend event-loop)))))))
                     (%spawn-stream-pump backend event-backend event-loop
                                         handle feed total-timer)
                     (setf pumped t)))))
          ;; A loop made for this call is this call's to release: each open
          ;; libuv loop keeps a descriptor, so one per SEND exhausted
          ;; FD_SETSIZE in long-lived clients. Never close it from an unwind
          ;; out of RUN itself (libuv is mid-iteration there). A pumped loop
          ;; is closed by its pump.
          (when (and owned-p (not in-run) (not pumped))
            (close-event-loop event-backend event-loop))))
      (when err (error err))
      result)))

(defun %discard-response-body (res)
  "Drop a response that will be retried: a live stream body is CLOSEd (its
   pump ends the request); a pooled one goes back to the pool."
  (let ((b (response-body res)))
    (when (typep b 'stream)
      (ignore-errors (close b :abort t))))
  (release-response-connection res :abort t))

(defun %sleep-retry (seconds)
  (when (and seconds (plusp seconds))
    (sleep seconds)))

(defun %raise-send-failure (condition)
  "Signal CONDITION, the reason SEND gives up. A TLS-RAGGED-EOF-ERROR that
   carries its response (#94) is signalled with a CONTINUE restart: → that
   response when a handler invokes it."
  (if (and (typep condition 'tls-ragged-eof-error)
           (tls-ragged-eof-error-response condition)
           (%signal-ragged-eof condition))
      (tls-ragged-eof-error-response condition)
      (error condition)))

(defun %blocking-io-group (client request)
  "The ASYNC-IO-GROUP this blocking SEND runs on, or NIL to run a loop on the
   caller's thread (the caller bound one, or the backend has no WAKE-CALL)."
  (let ((bound (and event-protocol:*event-backend* event-protocol:*event-loop*)))
    (cond
      ((and bound *io-worker*
            (eq event-protocol:*event-loop* (io-worker-event-loop *io-worker*)))
       ;; RUN cannot be entered again from one of its own callbacks.
       (error 'http-error
              :message "blocking SEND on the I/O thread (in a request callback) would deadlock: use SEND-ASYNC there"))
      (bound nil)
      (t (%usable-io-group client request)))))

(defun %send-attempt (group backend client request timeout-seconds)
  (if group
      (%send-on-group group backend client request :timeout-seconds timeout-seconds)
      (%await-send-async backend client request :timeout-seconds timeout-seconds)))

(defmethod send ((backend async-backend) client request &key)
  "Blocking send: await SEND-ASYNC with HTTP-RETRY backoff. Without a loop
   bound by the caller it runs on CLIENT-IO-GROUP's I/O thread."
  (let* ((group (%blocking-io-group client request))
         (retry (effective-retry request client))
         ;; Only a :TOTAL cap bounds the wait: a streamed body that keeps
         ;; arriving under a :READ (idle) timeout is never cut off.
         (total-s (%timeout-seconds request client))
         (attempt 0)
         (last-condition nil)
         (last-response nil))
    (loop
      (incf attempt)
      (handler-case
          (let ((res (%send-attempt group backend client request total-s)))
            (setf last-response res)
            (let ((status (response-status res)))
              (if (retry-should-retry-p retry attempt
                                        (http-request-method request)
                                        :status status
                                        :response res)
                  (progn
                    (%discard-response-body res)
                    (%sleep-retry (retry-delay-seconds retry attempt
                                                       :response res)))
                  (return-from send res))))
        (http-client-closed-error (e)
          (return-from send (error e)))
        (http-error (e)
          (setf last-condition e)
          (if (retry-should-retry-p retry attempt
                                    (http-request-method request)
                                    :condition e)
              (%sleep-retry (retry-delay-seconds retry attempt))
              (return-from send (%raise-send-failure e)))))
      (when (>= (1- attempt) (retry-total retry))
        (if last-condition
            (return-from send (%raise-send-failure last-condition))
            (return-from send last-response))))))
