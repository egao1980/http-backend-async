(defsystem "http-backend-async"
  :version "0.10.2"
  :description "Async http-protocol backend on event-protocol (register-io)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "http-protocol" "0.16.0")
               (:version "event-protocol" "0.7.3")
               (:version "ws-protocol" "0.8.0")
               (:version "http-encoding-chipz" "0.1.2")
               "quri"
               "fast-http"
               "encoding-protocol"
               "sysinfo-protocol"
               (:feature :darwin "sysinfo-backend-darwin")
               (:feature :linux "sysinfo-backend-linux")
               (:feature :windows "sysinfo-backend-windows")
               "alexandria"
               (:version "concurrency-protocol" "0.1.0")
               (:version "process-protocol" "0.8.0")
               "trivial-gray-streams"
               "trivial-garbage"
               "cffi"
               "usocket"
               ;; not cl+ssl directly: cl-stack-ssl points cl+ssl at its own
               ;; OpenSSL before cl+ssl loads (a bare cl+ssl took Homebrew's)
               (:version "cl-stack-ssl" "3.5.9.15")
               ;; address literals (#109)
               (:version "ip-protocol" "0.1.1")
               ;; br and zstd: loaded here, never at run time, so making a backend
               ;; inside a running ASDF operation (a consumer's test-op) does not call
               ;; OPERATE again (#120). Their natives are optional: absent, the coding
               ;; is left out of Accept-Encoding.
               (:version "http-encoding-brotli" "0.1.2")
               (:version "http-encoding-zstd" "0.1.2"))
  :properties
  (:cl-repo
   (:ci (:with ("http2" "fast-websocket")
               ;; The event backend is a matrix choice: a local `cl-repo test`
               ;; installs and loads the same one CI does.
         :env (("HTTP_ASYNC_EVENT_BACKEND" :default "libuv"
                :install t :load-before-test t
                :systems (("libuv" "event-backend-libuv")
                          ("libev" "event-backend-libev"))))
         :record-versions (("cl-stack-ssl" . "CL_STACK_SSL_VERSION")))))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "conditions")
               (:file "soft-load")
               (:file "pool")
               (:file "socket")
               (:file "socks")
               (:file "async-body-stream")
               (:file "http1")
               (:file "http2")
               (:file "redirect")
               (:file "route")
               (:file "tls")
               (:file "h2-mux")
               (:file "tunnel")
               (:file "backend")
               (:file "request")
               (:file "request-response")
               (:file "request-h2")
               (:file "request-io")
               (:file "send-async")
               (:file "io-group")
               (:file "websocket")
               (:file "websocket-open")
               (:file "sync"))
  :in-order-to ((test-op (test-op "http-backend-async/tests"))))

;; HTTP/2 and RFC 8441 WebSocket without ASDF at request time (#135): a
;; consumer that wants them depends on this system. Without it the backend
;; soft-loads http2/client and fast-websocket on first use, and inside a
;; running ASDF operation does not load them at all (HTTP/1.1 only).
(defsystem "http-backend-async/h2"
  :description "http-backend-async with HTTP/2 (http2/client) and RFC 8441 WebSocket (fast-websocket) loaded"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("http-backend-async/http2" "http-backend-async/ws"))

;; The code that calls the optional libraries, one system for each (#184).
;; ENSURE-HTTP2 / ENSURE-FAST-WEBSOCKET soft-load them. Needs http2 2.2.8.
(defsystem "http-backend-async/http2"
  :description "HTTP/2 for http-backend-async, on http2/client"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("http-backend-async" "http2/client")
  :pathname "src"
  :components ((:file "http2-wire")))

(defsystem "http-backend-async/ws"
  :description "RFC 8441 WebSocket for http-backend-async, on fast-websocket"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("http-backend-async/http2" "fast-websocket")
  :pathname "src"
  :components ((:file "websocket-wire")))

(defsystem "http-backend-async/tests"
  :depends-on ("http-backend-async" "event-protocol/promises" (:version "rove" "0.15.1")
               (:version "rove-fixtures" "0.1.2")
               "babel" "concurrency-protocol" "usocket" "ws-protocol"
               "trivial-gray-streams"
               ;; encoded-stream-test: br next to gzip, and the flushed fixtures
               "http-encoding-brotli" "compression-protocol/testing"
               ;; the optional HTTP/2 and RFC 8441 code under test: loaded
               ;; here, so ENSURE-HTTP2 / ENSURE-FAST-WEBSOCKET find them
               ;; loaded and do not call ASDF inside the test-op
               "http-backend-async/h2" "http2/server/threaded"
               ;; image-dump-test: child Lisps
               (:version "process-protocol" "0.5.0")
               "process-backend-uiop")
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "fixture")
               (:file "watchdog")
               (:file "socket-test")
               (:file "pool-test")
               (:file "keep-alive-test")
               (:file "redact-test")
               (:file "closure-budget-test")
               (:file "proxy-test")
               (:file "https-proxy-test")
               (:file "proxy-redirect-test")
               (:file "socks-test")
               (:file "backend-test")
               (:file "user-agent-test")
               (:file "redirect-hop-test")
               (:file "poll-error-test")
               (:file "timeout-test")
               (:file "live-stream-test")
               (:file "close-delimited-test")
               (:file "encoded-stream-test")
               (:file "framing-test")
               (:file "error-response-test")
               (:file "http2-test")
               (:file "h2-mux-test")
               (:file "ipv6-host-test")
               (:file "connect-test")
               (:file "shared-loop-bench")
               (:file "shared-loop-test")
               (:file "loop-group-test")
               (:file "latency-test")
               (:file "soft-load-test")
               (:file "websocket-test")
               (:file "tls-options-test")
               (:file "verify-pool-test")
               (:file "request-head-test")
               (:file "response-limits-test")
               (:file "websocket-data-test")
               (:file "tunnel-test")
               (:file "cancel-token-test")
               (:file "h2c-test")
               (:file "image-dump-test")
               (:file "live-test"))
  :perform (test-op (o c)
                    (unless (symbol-call :rove :run c)
                      (error "tests failed for ~A" (component-name c)))))
