(in-package #:http-backend-async)

;;; Concrete HTTP-CONNECTION-POOL: thread-safe LRU (bordeaux-threads).
;;; Registers as http-protocol:*connection-pool-constructor* on load.

(defclass lru-pool-entry ()
  ((prev :initform nil :accessor lru-entry-prev)
   (next :initform nil :accessor lru-entry-next)
   (key :initarg :key :accessor lru-entry-key)
   (connection :initarg :connection :accessor lru-entry-connection)
   (on-evict :initarg :on-evict :accessor lru-entry-on-evict :initform nil)))

(defvar *pool-idle-limit* 30
  "Seconds a pooled HTTP/1.1 connection may sit idle and still be reused when
   its server sent no Keep-Alive: timeout=N. Past it the pool closes the
   connection instead of reusing it: a server or load balancer that drops idle
   sockets without saying when (api.anthropic.com) answers a request on one
   with EOF, and a POST is not resent (#75). NIL: no limit. A Keep-Alive
   timeout, when the server sends one, applies instead.
   A pool reads it when it is made; MAKE-LRU-CONNECTION-POOL :IDLE-LIMIT
   sets it per pool.")

(defclass lru-connection-pool (http-connection-pool)
  ((lock :initform (stack-concurrency:make-lock :name "http-connection-pool") :reader lru-pool-lock)
   (table :initform (make-hash-table :test #'equal) :reader lru-pool-table)
   (head :initform nil :accessor lru-pool-head)
   (tail :initform nil :accessor lru-pool-tail)
   (count :initform 0 :accessor lru-pool-count)
   (max-size :initarg :max-size :accessor lru-pool-max-size :initform 8)
   (idle-limit :initarg :idle-limit :accessor lru-pool-idle-limit
               :initform *pool-idle-limit*
               :documentation "Idle seconds after which a connection whose
server sent no Keep-Alive timeout is not reused, or NIL (*POOL-IDLE-LIMIT*)."))
  (:documentation "LRU multi-map: same KEY may hold several connections."))

(defun make-lru-connection-pool (&key (max-size 8) (idle-limit *pool-idle-limit*))
  "LRU pool of at most MAX-SIZE idle connections. IDLE-LIMIT: idle seconds
   after which a connection whose server sent no Keep-Alive timeout is closed
   instead of reused (NIL: no limit)."
  (check-type idle-limit (or null (real 0)))
  (make-instance 'lru-connection-pool :max-size max-size :idle-limit idle-limit))

(defgeneric pool-idle-limit (pool)
  (:documentation "Idle seconds after which POOL does not reuse a connection
   whose server sent no Keep-Alive timeout, or NIL for no limit.")
  (:method ((pool t))
    *pool-idle-limit*)
  (:method ((pool lru-connection-pool))
    (lru-pool-idle-limit pool)))

(defun %lru-unlink (pool entry)
  (let ((prev (lru-entry-prev entry))
        (next (lru-entry-next entry)))
    (if prev
        (setf (lru-entry-next prev) next)
        (setf (lru-pool-head pool) next))
    (if next
        (setf (lru-entry-prev next) prev)
        (setf (lru-pool-tail pool) prev)))
  (let* ((key (lru-entry-key entry))
         (table (lru-pool-table pool))
         (rest (delete entry (gethash key table) :count 1)))
    (if rest
        (setf (gethash key table) rest)
        (remhash key table)))
  (decf (lru-pool-count pool))
  entry)

(defun %lru-evict-tail (pool)
  (let ((tail (lru-pool-tail pool)))
    (when tail
      (%lru-unlink pool tail)
      (values (lru-entry-connection tail) (lru-entry-on-evict tail)))))

(defun %discard-evicted (pool connection callback)
  "Notify once before discarding a detached entry. Called outside the pool lock."
  (when callback (ignore-errors (funcall callback connection)))
  (ignore-errors (pool-discard pool connection)))

(defmethod pool-acquire ((pool lru-connection-pool) key)
  (loop
    (let* ((entry (stack-concurrency:with-lock ((lru-pool-lock pool))
                    (let ((head (first (gethash key (lru-pool-table pool)))))
                      (when head (%lru-unlink pool head))
                      head)))
           (conn (and entry (lru-entry-connection entry))))
      (unless entry (return nil))
      ;; The detached entry is ours. Probe and notify outside the pool lock.
      (when (connection-alive-p conn) (return conn))
      (%discard-evicted pool conn (lru-entry-on-evict entry)))))

(defmethod pool-release ((pool lru-connection-pool) key connection &key on-evict)
  (unless (connection-alive-p connection)
    (pool-discard pool connection)
    (return-from pool-release nil))
  (let (evicted-conn evicted-cb)
    (stack-concurrency:with-lock ((lru-pool-lock pool))
      (let* ((entry (make-instance 'lru-pool-entry
                                   :key key
                                   :connection connection
                                   :on-evict on-evict))
             (old-head (lru-pool-head pool))
             (table (lru-pool-table pool)))
        (setf (lru-entry-next entry) old-head
              (lru-pool-head pool) entry)
        (when old-head
          (setf (lru-entry-prev old-head) entry))
        (unless (lru-pool-tail pool)
          (setf (lru-pool-tail pool) entry))
        (push entry (gethash key table))
        (incf (lru-pool-count pool))
        (when (> (lru-pool-count pool) (lru-pool-max-size pool))
          (setf (values evicted-conn evicted-cb) (%lru-evict-tail pool)))))
    (when evicted-conn
      (%discard-evicted pool evicted-conn evicted-cb))
    t))

(defmethod pool-clear ((pool lru-connection-pool))
  (loop
    (multiple-value-bind (conn cb)
        (stack-concurrency:with-lock ((lru-pool-lock pool))
          (%lru-evict-tail pool))
      (unless conn (return))
      (%discard-evicted pool conn cb))))

(setf http-protocol:*connection-pool-constructor*
      (lambda (&key (max-size 8))
        (make-lru-connection-pool :max-size max-size)))

(defun response-keeps-alive-p (headers &optional (http-version 1.1))
  "T when the response allows connection reuse (HTTP/1.1 default keep-alive)."
  (let* ((raw (or (and (hash-table-p headers) (gethash "connection" headers)) ""))
         (close-p nil)
         (ka-p nil))
    (loop for start = 0 then (1+ pos)
          for pos = (position #\, raw :start start)
          for tok = (string-trim '(#\Space #\Tab #\Return #\Newline)
                                 (subseq raw start (or pos (length raw))))
          when (plusp (length tok))
            do (cond
                 ((string-equal tok "close") (setf close-p t))
                 ((string-equal tok "keep-alive") (setf ka-p t)))
          while pos)
    (cond
      (close-p nil)
      (ka-p t)
      (t (let ((v (if (numberp http-version)
                      http-version
                      (ignore-errors (read-from-string (string http-version))))))
           (and v (>= (float v 1.0d0) 1.1d0)))))))

(defun keep-alive-timeout (headers)
  "Seconds from a Keep-Alive: timeout=N response header (RFC 2068 §19.7.1.1),
   or NIL. HEADERS is the response's EQUAL hash-table (lowercase keys)."
  (let ((raw (and (hash-table-p headers) (gethash "keep-alive" headers))))
    (when (stringp raw)
      (let ((pos (search "timeout=" raw :test #'char-equal)))
        (when pos
          (let ((n (parse-integer raw :start (+ pos 8) :junk-allowed t)))
            (and n (plusp n) n)))))))

(defun keep-alive-reuse-limit (timeout)
  "Idle seconds after which a connection the server keeps for TIMEOUT seconds
   is no longer reused: one second early (half the time for short timeouts),
   so the request does not race the server's close."
  (max (/ timeout 2) (- timeout 1)))

;;; Connections are pinned to the event loop that dialed them (#105): libuv
;;; and libev handles are loop-affine, and two loops on two threads must never
;;; drive one socket. The pool key a request uses carries its loop's id, so a
;;; request only ever acquires a connection of its own loop.

(defvar *loop-ids*
  (make-hash-table :test #'eq
                   #+(or sbcl ecl) :weakness #+(or sbcl ecl) :key
                   #+ccl :weak #+ccl :key)
  "EVENT-LOOP → small integer id, for LOOP-POOL-KEY. Weak on the key where
   the implementation allows it.")

(defvar *loop-ids-guard* (stack-concurrency:make-lock :name "http-backend-async loop ids"))
(defvar *next-loop-id* 0)

(defun loop-id (event-loop)
  "A small integer naming EVENT-LOOP, stable while it lives."
  (stack-concurrency:with-lock (*loop-ids-guard*)
    (or (gethash event-loop *loop-ids*)
        (setf (gethash event-loop *loop-ids*) (incf *next-loop-id*)))))

(defun loop-pool-key (key event-loop)
  "Pool KEY (POOL-KEY) scoped to EVENT-LOOP: \"KEY|loopN\". NIL loop → KEY."
  (if event-loop
      (format nil "~A|loop~D" key (loop-id event-loop))
      key))

(defgeneric drop-loop-connections (pool event-loop)
  (:documentation "Discard every connection idle in POOL that belongs to EVENT-LOOP. → their
   count. Call it on the loop's thread before CLOSE-EVENT-LOOP: a connection is
   pinned to the loop that dialed it, so once that loop is closed no request can
   take it and it only holds a slot of the pool (#196). The backend does it for
   the loops it makes itself. A pool that cannot be walked (the default method,
   and NIL) answers 0 and keeps such entries until it evicts them.")
  (:method (pool event-loop)
    (declare (ignore pool event-loop))
    0))

(defmethod drop-loop-connections ((pool lru-connection-pool) event-loop)
  (let* ((mark (format nil "|loop~D" (loop-id event-loop)))
         (dropped
           (stack-concurrency:with-lock ((lru-pool-lock pool))
             (let ((victims '()))
               (maphash (lambda (key entries)
                          (when (and (stringp key) (search mark key)
                                     ;; "|loop1" must not match "|loop12"
                                     (let ((end (+ (search mark key) (length mark))))
                                       (or (= end (length key))
                                           (char= #\| (char key end)))))
                            (dolist (e entries) (push e victims))))
                        (lru-pool-table pool))
               (dolist (e victims) (%lru-unlink pool e))
               victims))))
    (dolist (e dropped)
      (%discard-evicted pool (lru-entry-connection e) (lru-entry-on-evict e)))
    (length dropped)))
