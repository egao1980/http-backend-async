(in-package #:http-backend-async/tests)

;;; #107: optional systems load once, one ASDF call at a time, when the first
;;; requests come from several threads at once.

(deftest soft-loads-from-many-threads-run-asdf-one-at-a-time
  #-sbcl (skip "needs SB-INT:ENCAPSULATE")
  #+sbcl
  (let ((inside (make-hash-table :test #'eq)) ; thread → nesting depth
        (peak 0) (loads 0)
        (lock (stack-concurrency:make-lock :name "soft-load-test")))
    (flet ((counting (f &rest args)
             (let ((me (stack-concurrency:current-thread)))
               (stack-concurrency:with-lock (lock)
                 (incf (gethash me inside 0))
                 (setf peak (max peak (hash-table-count inside))))
               (unwind-protect
                    (progn (sleep 0.005) (apply f args))
                 (stack-concurrency:with-lock (lock)
                   (when (zerop (decf (gethash me inside)))
                     (remhash me inside)))))))
      (sb-int:encapsulate 'asdf:component-loaded-p 'soft-load-test #'counting)
      (sb-int:encapsulate 'asdf:find-system 'soft-load-test #'counting)
      (sb-int:encapsulate 'http-backend-async::soft-load-system 'soft-load-test
                          (lambda (f &rest args)
                            (stack-concurrency:with-lock (lock) (incf loads))
                            (apply f args)))
      ;; Global values: the threads do not see a LET binding.
      (setf http-backend-async::*fast-websocket-loaded* nil)
      (unwind-protect
           (let ((threads
                   (loop repeat 8
                         collect (stack-concurrency:make-thread
                                  (lambda ()
                                    (http-backend-async::make-async-backend)
                                    (http-backend-async::ensure-fast-websocket)
                                    (ensure-http2))
                                  :name "soft-load-test"))))
             (dolist (th threads) (%join th 30))
             (ok (= 1 peak) (format nil "ASDF entered by ~D threads at once" peak))
             ;; fast-websocket once (br / zstd load with the system, #120)
             (ok (<= loads 1) (format nil "~D soft loads" loads)))
        (sb-int:unencapsulate 'asdf:component-loaded-p 'soft-load-test)
        (sb-int:unencapsulate 'asdf:find-system 'soft-load-test)
        (sb-int:unencapsulate 'http-backend-async::soft-load-system 'soft-load-test)))))

(deftest soft-load-inside-an-asdf-operation-does-not-operate
  "#135: a soft load reached from inside a running ASDF operation (this
   test-op, a consumer's) returns NIL and loads nothing: no recursive OPERATE."
  (let ((inner "http-backend-async-tests-probe"))
    (eval `(asdf:defsystem ,inner))
    (unwind-protect
         (let ((r (http-backend-async::soft-load-system inner)))
           (if (and r (asdf:component-loaded-p inner))
               (skip "not run inside an ASDF operation (asdf:test-system)")
               (progn
                 (ok (null r) (format nil "nested soft load → ~S" r))
                 (ok (not (asdf:component-loaded-p inner))
                     "the probe system was not loaded"))))
      (asdf:clear-system inner))))

(deftest h2-system-loads-http2-and-fast-websocket
  "#135: http-backend-async/h2 brings HTTP/2 and RFC 8441 with it, so
   ENSURE-HTTP2 finds them loaded and calls no ASDF."
  (ok (asdf:component-loaded-p "http-backend-async/h2"))
  (ok (ensure-http2))
  (ok (member :http/2 (backend-ws-transports (make-async-backend)))))
