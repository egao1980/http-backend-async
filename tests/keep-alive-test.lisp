(in-package #:http-backend-async/tests)

;;; #55: LM Studio (Express) answers GET /v1/models with Content-Length framing,
;;; Connection: keep-alive and Keep-Alive: timeout=5, then closes the idle
;;; socket after 5 s. The next request on the pooled socket read EOF before any
;;; response octet: "incomplete HTTP response".

(defparameter +lmstudio-models-body+
  (babel:string-to-octets
   "{
  \"data\": [
    {
      \"id\": \"qwen3.5-2b\",
      \"object\": \"model\",
      \"owned_by\": \"organization_owner\"
    }
  ],
  \"object\": \"list\"
}"))

(defun %lmstudio-models-handler (keep-alive-timeout)
  "Response head as LM Studio sends it (captured with curl -sv)."
  (lambda (method path headers body)
    (declare (ignore method path headers body))
    (values 200
            `(("X-Powered-By" . "Express")
              ("Content-Type" . "application/json; charset=utf-8")
              ("Content-Length" . ,(princ-to-string
                                    (length +lmstudio-models-body+)))
              ("ETag" . "W/\"26a-3gTbltnD7QTQdmN+U+MOBsnxyg8\"")
              ("Date" . "Fri, 20 Nov 2026 10:25:34 GMT")
              ("Keep-Alive" . ,(format nil "timeout=~D" keep-alive-timeout)))
            +lmstudio-models-body+)))

(deftest keep-alive-timeout-header
  (let ((ht (make-hash-table :test #'equal)))
    (ok (null (http-backend-async::keep-alive-timeout ht)))
    (setf (gethash "keep-alive" ht) "timeout=5")
    (ok (eql 5 (http-backend-async::keep-alive-timeout ht)))
    (setf (gethash "keep-alive" ht) "timeout=60, max=100")
    (ok (eql 60 (http-backend-async::keep-alive-timeout ht)))
    (setf (gethash "keep-alive" ht) "max=100")
    (ok (null (http-backend-async::keep-alive-timeout ht))))
  (ok (= 4 (http-backend-async::keep-alive-reuse-limit 5)))
  (ok (= 1/2 (http-backend-async::keep-alive-reuse-limit 1))))

(deftest pooled-connection-expires-after-keep-alive-timeout
  (let ((c (http-backend-async::make-async-pooled-connection nil :idle-timeout 5)))
    (ok (not (http-backend-async::async-conn-idle-expired-p c)))
    (decf (http-backend-async::async-conn-idle-since c)
          (* 5 internal-time-units-per-second))
    (ok (http-backend-async::async-conn-idle-expired-p c)))
  (let ((c (http-backend-async::make-async-pooled-connection
            nil :idle-timeout 5 :idle-limit 1)))
    (decf (http-backend-async::async-conn-idle-since c)
          (* 2 internal-time-units-per-second))
    (ok (not (http-backend-async::async-conn-idle-expired-p c))
        "the server's Keep-Alive timeout rules, not the pool's idle limit"))
  (let ((c (http-backend-async::make-async-pooled-connection nil :idle-limit nil)))
    (decf (http-backend-async::async-conn-idle-since c)
          (* 3600 internal-time-units-per-second))
    (ok (not (http-backend-async::async-conn-idle-expired-p c))
        "no Keep-Alive timeout and no idle limit: reused however long it idled")))

;;; #75: api.anthropic.com sends no Keep-Alive header. Its idle TLS socket
;;; (never probed) was reused after 25 minutes, the POST read EOF and failed
;;; with "incomplete HTTP response". Without a Keep-Alive timeout the pool's
;;; idle limit (*POOL-IDLE-LIMIT*, 30 s) retires the connection.

(deftest pooled-connection-without-keep-alive-timeout-expires-at-idle-limit
  (ok (eql 30 *pool-idle-limit*))
  (let ((c (http-backend-async::make-async-pooled-connection nil)))
    (ok (eql *pool-idle-limit* (http-backend-async::async-conn-idle-limit c)))
    (decf (http-backend-async::async-conn-idle-since c)
          (* 29 internal-time-units-per-second))
    (ok (not (http-backend-async::async-conn-idle-expired-p c)) "29 s idle: reused")
    (decf (http-backend-async::async-conn-idle-since c)
          (* 2 internal-time-units-per-second))
    (ok (http-backend-async::async-conn-idle-expired-p c) "31 s idle: retired"))
  (ok (eql 30 (pool-idle-limit (make-lru-connection-pool))))
  (ok (eql 2 (pool-idle-limit (make-lru-connection-pool :idle-limit 2))))
  (ok (null (pool-idle-limit (make-lru-connection-pool :idle-limit nil))))
  (let ((*pool-idle-limit* 7))
    (ok (eql 7 (lru-pool-idle-limit (make-lru-connection-pool)))
        "a pool reads *POOL-IDLE-LIMIT* when it is made")
    (ok (eql 7 (pool-idle-limit :not-an-lru-pool)) "other pools: the special"))
  (ok (signals (make-lru-connection-pool :idle-limit -1) 'type-error)))
(deftest stale-pooled-connection-is-redialed
  "The server says keep-alive, then hangs up (its idle timeout fired): the
   second GET reads EOF on the pooled socket and is sent again on a new one."
  (let ((http-protocol:*default-connection-pool* nil))
    (let ((*http-fixture-handler* (%lmstudio-models-handler 5))
          (*http-fixture-keep-alive* :close-after-response))
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (with-async-test (eb el hb)
          (let* ((pool (make-lru-connection-pool :max-size 4))
                 (client (make-http-client hb :pool pool)))
            (dotimes (i 2)
              (let ((res (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0)))
                (ok (= 200 (response-status res)))
                (ok (equalp +lmstudio-models-body+ (response-body res)))))
            (ok (= 2 *fixture-accept-count*))
            (ok (= 2 *fixture-request-count*))
            (pool-clear pool)))))))

(deftest stale-pooled-socket-is-dropped-before-post
  "Before reuse, an idle cleartext socket is probed: the server's close shows
   as EOF, so the POST goes out once, on a new connection."
  (let ((http-protocol:*default-connection-pool* nil))
    (let ((*http-fixture-handler* (%lmstudio-models-handler 5))
          (*http-fixture-keep-alive* :close-after-response))
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (with-async-test (eb el hb)
          (let* ((pool (make-lru-connection-pool :max-size 4))
                 (client (make-http-client hb :pool pool)))
            (ok (= 200 (response-status
                        (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0))))
            ;; The probe sees a close that already happened. One that races
            ;; the request (the POST written before the FIN arrives) it cannot
            ;; see, and a POST is not replayed (#68): wait for the hang-up.
            (ok (%wait-fixture-closes 1) "the server hung up")
            (ok (= 200 (response-status
                        (await (post-async (fixture-url "/v1/chat") :client client
                                                                    :content "{}") :timeout 5.0))))
            (ok (= 2 *fixture-accept-count*)
                (format nil "two connections (accepted ~D)" *fixture-accept-count*))
            (ok (= 2 *fixture-request-count*)
                (format nil "two requests (served ~D)" *fixture-request-count*))
            (pool-clear pool)))))))

(defclass %watched-pool (lru-connection-pool)
  ((released :initform nil :accessor %watched-released)
   (discarded :initform nil :accessor %watched-discarded))
  (:documentation "An LRU pool that remembers the connections released to it
   and discarded from it, newest first."))

(defmethod http-protocol:pool-release :before ((pool %watched-pool) key connection
                                               &key on-evict)
  (declare (ignore key on-evict))
  (push connection (%watched-released pool)))

(defmethod http-protocol:pool-discard :before ((pool %watched-pool) connection)
  (push connection (%watched-discarded pool)))

(deftest keep-alive-timeout-retires-idle-connection
  "Keep-Alive: timeout=1: the pooled connection keeps the server's timeout
   and, idle past its reuse limit, is retired before the next request, which
   goes out on a new connection. The test moves the idle clock instead of
   sleeping against the limit (#99): it checks retirement, not timer edges."
  (let ((http-protocol:*default-connection-pool* nil))
    (let ((*http-fixture-handler* (%lmstudio-models-handler 1))
          (*http-fixture-keep-alive* t))
      (with-fixture (fixture http-fixture)
        (declare (ignore fixture))
        (with-async-test (eb el hb)
          (let* ((pool (make-instance '%watched-pool :max-size 4))
                 (client (make-http-client hb :pool pool)))
            (ok (= 200 (response-status
                        (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0))))
            (let ((conn (first (%watched-released pool))))
              (ok (typep conn 'http-backend-async::async-pooled-connection)
                  "the first connection was pooled")
              (ok (eql 1 (http-backend-async::async-conn-idle-timeout conn))
                  "it carries the server's Keep-Alive timeout")
              ;; Idle 2 s: past the 1/2 s reuse limit of timeout=1.
              (decf (http-backend-async::async-conn-idle-since conn)
                    (* 2 internal-time-units-per-second))
              (ok (= 200 (response-status
                          (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0))))
              (ok (member conn (%watched-discarded pool))
                  "the expired connection was retired")
              (ok (not (eq conn (first (%watched-released pool))))
                  "the second request went out on another connection"))
            (ok (= 2 *fixture-accept-count*)
                (format nil "two connections (accepted ~D, served ~D requests, closed ~D)"
                        *fixture-accept-count* *fixture-request-count*
                        *fixture-close-count*))
            (pool-clear pool)))))))

;;; Without the probe (it can miss a close that races the request, and it
;;; skips TLS sockets) the request itself reads EOF on the stale socket.

(defmacro %without-probe (&body body)
  ;; On Windows too since #57: a reset socket is a connection error there,
  ;; not a would-block read.
  `(let ((http-backend-async::*probe-idle-sockets* nil)) ,@body))

(deftest stale-pooled-get-is-replayed
  (%without-probe
    (let ((http-protocol:*default-connection-pool* nil))
      (let ((*http-fixture-handler* (%lmstudio-models-handler 5))
            (*http-fixture-keep-alive* :close-after-response))
        (with-fixture (fixture http-fixture)
          (declare (ignore fixture))
          (with-async-test (eb el hb)
            (let* ((pool (make-lru-connection-pool :max-size 4))
                   (client (make-http-client hb :pool pool)))
              (dotimes (i 2)
                (let ((res (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0)))
                  (ok (= 200 (response-status res)))))
              (ok (= 2 *fixture-accept-count*))
              (ok (= 2 *fixture-request-count*))
              (pool-clear pool))))))))

(deftest stale-pooled-post-is-not-replayed
  "POST is not idempotent: on a stale socket it fails; it is not sent twice."
  (%without-probe
    (let ((http-protocol:*default-connection-pool* nil))
      (let ((*http-fixture-handler* (%lmstudio-models-handler 5))
            (*http-fixture-keep-alive* :close-after-response))
        (with-fixture (fixture http-fixture)
          (declare (ignore fixture))
          (with-async-test (eb el hb)
            (let* ((pool (make-lru-connection-pool :max-size 4))
                   (client (make-http-client hb :pool pool)))
              (ok (= 200 (response-status
                          (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0))))
              (ok (signals (await (post-async (fixture-url "/v1/chat") :client client
                                                                       :content "{}") :timeout 5.0)
                           'http-error))
              (ok (= 1 *fixture-request-count*))
              (pool-clear pool))))))))

(deftest stale-pooled-post-is-replayed-when-the-client-opts-in
  "#77: a client made with :RETRY-STALE-NON-IDEMPOTENT T sends a POST that
   read EOF before any response octet on a reused socket once more, on a new
   connection; *RETRY-STALE-NON-IDEMPOTENT* is the default."
  (dolist (how '(:client :special))
    (%without-probe
      (let ((http-protocol:*default-connection-pool* nil)
            (*retry-stale-non-idempotent* (eq how :special)))
        (let ((*http-fixture-handler* (%lmstudio-models-handler 5))
              (*http-fixture-keep-alive* :close-after-response))
          (with-fixture (fixture http-fixture)
            (declare (ignore fixture))
            (with-async-test (eb el hb)
              (let* ((pool (make-lru-connection-pool :max-size 4))
                     (client (if (eq how :client)
                                 (make-http-client hb :pool pool :retry-stale-non-idempotent t)
                                 (make-http-client hb :pool pool))))
                (ok (= 200 (response-status
                            (await (get-async (fixture-url "/v1/models") :client client)
                                   :timeout 5.0))))
                (let ((res (handler-case
                               (await (post-async (fixture-url "/v1/chat") :client client
                                                                           :content "{}")
                                      :timeout 5.0)
                             (http-error (e) e))))
                  (ok (and (typep res 'http-response) (= 200 (response-status res)))
                      (format nil "~S: POST → ~A" how res)))
                (ok (= 2 *fixture-accept-count*) (format nil "~S: a new connection" how))
                (ok (= 2 *fixture-request-count*) (format nil "~S: the POST was served once" how))
                (pool-clear pool)))))))))

;;; #75 end to end, probe off: a TLS socket is never probed before reuse.

(defun %no-keep-alive-header-handler (method path headers body)
  "200 JSON with Connection: keep-alive (the fixture's) and no Keep-Alive
   header, as api.anthropic.com answers."
  (declare (ignore method path headers body))
  (values 200 '(("content-type" . "application/json"))
          (babel:string-to-octets "{\"ok\":true}")))

(deftest idle-limit-retires-a-pooled-socket-before-post
  "The server says keep-alive, sends no Keep-Alive timeout and drops the idle
   socket. Unprobed (as a TLS socket is), the POST after the pool's idle limit
   goes out on a new connection instead of reading EOF on the old one."
  (%without-probe
    (let ((http-protocol:*default-connection-pool* nil))
      (let ((*http-fixture-handler* #'%no-keep-alive-header-handler)
            (*http-fixture-keep-alive* :close-after-response))
        (with-fixture (fixture http-fixture)
          (declare (ignore fixture))
          (with-async-test (eb el hb)
            (let* ((pool (make-lru-connection-pool :max-size 4 :idle-limit 0.3))
                   (client (make-http-client hb :pool pool)))
              (ok (= 200 (response-status
                          (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0))))
              (sleep 0.5)
              (let ((res (handler-case
                             (await (post-async (fixture-url "/v1/messages") :client client
                                                                             :content "{}") :timeout 5.0)
                           (http-error (e) e))))
                (ok (typep res 'http-response) (princ-to-string res))
                (ok (and (typep res 'http-response) (= 200 (response-status res)))))
              (ok (= 2 *fixture-accept-count*))
              (ok (= 2 *fixture-request-count*) "the POST was sent once")
              (pool-clear pool))))))))

(deftest pooled-socket-is-reused-within-the-idle-limit
  "No Keep-Alive timeout and a live socket: a POST inside the idle limit
   reuses the pooled connection."
  (%without-probe
    (let ((http-protocol:*default-connection-pool* nil))
      (let ((*http-fixture-handler* #'%no-keep-alive-header-handler)
            (*http-fixture-keep-alive* t))
        (with-fixture (fixture http-fixture)
          (declare (ignore fixture))
          (with-async-test (eb el hb)
            (let* ((pool (make-lru-connection-pool :max-size 4 :idle-limit 5))
                   (client (make-http-client hb :pool pool)))
              (ok (= 200 (response-status
                          (await (get-async (fixture-url "/v1/models") :client client) :timeout 5.0))))
              (ok (= 200 (response-status
                          (await (post-async (fixture-url "/v1/messages") :client client
                                                                          :content "{}") :timeout 5.0))))
              (ok (= 1 *fixture-accept-count*))
              (ok (= 2 *fixture-request-count*))
              (pool-clear pool))))))))

;;; #57: a socket the peer reset is a connection error, not a would-block read
;;; (Windows SBCL used to read recv's -1 as 4294967295 and wait).

(deftest reset-socket-recv-is-a-connection-error
  (let ((server (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                     :element-type '(unsigned-byte 8))))
    (unwind-protect
         (let* ((port (usocket:get-local-port server))
                (client (http-backend-async::tcp-connect "127.0.0.1" port))
                (peer (usocket:socket-accept server :element-type '(unsigned-byte 8))))
           (unwind-protect
                (progn
                  (http-backend-async::set-socket-nonblocking client t)
                  (ok (null (http-backend-async::socket-recv-octets
                             client (make-array 16 :element-type '(unsigned-byte 8))))
                      "nothing sent yet: would-block")
                  ;; Unread data at close makes the peer send RST, not FIN.
                  (ok (eql 4 (http-backend-async::socket-send-octets
                              client (make-array 4 :element-type '(unsigned-byte 8)
                                                   :initial-element 65)
                              0 4)))
                  (sleep 0.2)
                  (usocket:socket-close peer)
                  (setf peer nil)
                  (let ((outcome
                          (loop repeat 100
                                for r = (handler-case
                                            (http-backend-async::socket-recv-octets
                                             client (make-array 16 :element-type '(unsigned-byte 8)))
                                          (http-connection-error () :reset))
                                when r return r
                                do (sleep 0.02))))
                    (ok (member outcome '(:reset 0))
                        "reset (or EOF): never would-block for ever")
                    (ok (not (http-backend-async::socket-idle-open-p client))
                        "the idle probe drops it")))
             (when peer (usocket:socket-close peer))
             (http-backend-async::close-socket client)))
      (usocket:socket-close server))))
