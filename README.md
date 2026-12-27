# http-backend-async

Async [`http-protocol`](https://github.com/egao1980/http-protocol) backend on
[`event-protocol`](https://github.com/egao1980/event-protocol).

One HTTP backend × N event loops (`event-backend-libuv`, `event-backend-libev`).
**Not** Carrier/cl-async — Carrier hard-wires libuv; we only use `register-io`.

## Status (wave-1)

- HTTP/1.1 over portable **usocket** TCP (nonblocking connect on SBCL →
  FD → `event-protocol:register-io` `:read-write`)
- HTTPS via `cl+ssl` / `cl-stack-ssl` socket-BIO: `SSL_connect` /
  `SSL_read` / `SSL_write` pumped with `WANT_READ`/`WANT_WRITE` on the
  event loop (no blocking `ensure-ssl-funcall`). TLS inside TLS (an https
  origin through an `https://` proxy) runs the inner session on two memory
  BIOs carried by the outer one
- Proxies: `http://` (absolute-form, or CONNECT for https), `https://` and
  `socks5://` / `socks5h://`. An `https://` proxy gets TLS first, verified
  against the proxy's host name with the client's `:verify`; CONNECT or the
  absolute-form request and `Proxy-Authorization` go inside it, as curl and
  urllib3 do (#53). Nothing reaches such a proxy in cleartext
- `send-async` + `cancel-request`; facade promises via `http:*-async`
- Cookie-jar (cl-cookie) + redirect follow (`response-history`; 301/302/303→GET).
  Each hop is built for its own URL (#82): the proxy is resolved again,
  `http://` goes to it in absolute-form with `Proxy-Authorization`, `https://`
  through CONNECT, and the request inside the tunnel never carries
  `Proxy-Authorization`. A hop to another origin (scheme, host or port) drops
  `Authorization`; `Cookie` comes from the jar for the new URL
- Content-Encoding decode: gzip / deflate (chipz), br, zstd — all load with the system, none at run time (#120)
- HTTP/1 framing (#91): interim responses (`100 Continue`, `103 Early Hints`,
  any 1xx but `101`) are skipped, so the final response is the one returned
  (RFC 9110 §15.2). A transfer coding other than `chunked`
  (`Transfer-Encoding: gzip, chunked`, or `gzip` alone, which is then
  close-delimited) is decoded with the content codings: it is appended to the
  response's `Content-Encoding` (so with `:decompress nil` it stays applied and
  is listed there). `chunked` that is not the final coding is an
  `http-protocol-error`. A close-delimited body ends at the peer's FIN; one cut
  by an RST fails as a connection error, as in urllib3. An error of a body
  sink is signalled as it is, not as "response parse failed"
- Bodies via `http-protocol` ≥ **0.2.0**: `:form-data` / typed `:data` / `:content` / streams
- Live CE tests: `HTTP_ASYNC_LIVE=1` (default in CI) → httpbingo `/gzip` `/brotli`
- HTTP/2 without TLS (h2c, prior knowledge, RFC 9113 §3.3; 0.9.0, #190): ask
  for `:http-version :http/2` on an `http://` URL. It is pooled and
  multiplexed like h2 over TLS. `:auto` on `http://` stays HTTP/1.1; an HTTP
  proxy cannot carry it (`http-version-not-available`), a SOCKS5 one can.
- A pooled HTTP/2 connection that the peer closed is replaced: an idempotent
  request with a replayable body is sent again once, as over HTTP/1.1
  (0.9.0, #201)
- HTTP/2 over ALPN `h2`, multiplexed: one pooled `h2-mux` per origin and event
  loop carries concurrent requests as streams, up to the peer's
  `SETTINGS_MAX_CONCURRENT_STREAMS` (RFC 9113 §5.1.2) capped by
  `*h2-max-streams-per-connection*` (100). A full connection leaves the pool;
  the next request queues (FIFO) for its next free stream, and dials another
  connection only after `*h2-stream-wait-timeout*` (2 s; NIL dials at once) or
  when `*h2-max-stream-waiters*` (32) already wait. Needs http2
  ≥ 2.2.8 (0.9.0, #184): the code that calls it is the system
  `http-backend-async/http2`, loaded on first use; `http-backend-async/ws` is
  the same for fast-websocket. Depending on `http2/client` alone no longer
  readies HTTP/2 inside a running ASDF operation: depend on
  `http-backend-async/h2`.
  Live h2 tests: `HTTP_ASYNC_H2_LIVE=1`
- Timeouts follow `http-protocol:http-timeout`: `:connect` bounds TCP/proxy/TLS
  setup, `:read` the silence between octets (a stream that keeps arriving is
  never cut off), `:total` the whole attempt. An unset phase has no limit. A
  bare number is `:total`; no timeout is the protocol default (30 s total);
  `(:connect 30 :read 300)` has no total cap. Errors are `http-timeout-error`
  ("connect timed out …", "read timed out: no data for N s …").
- Headers: client headers, then request headers. A request header replaces
  the client headers of the same name; a `nil` value removes the name. The
  default `User-Agent` comes from http-protocol (`*default-user-agent*`).
- Blocking `send` with `:want-stream t` returns when the headers arrive; the
  body is the live stream (SSE events reach the reader as they arrive). The
  client's I/O loop feeds it (see [Threads and loops](#threads-and-loops));
  read it to EOF or `close` it (closing early ends the request). Timeouts
  while the body streams signal from the read, and are not retried. On a
  loop the caller bound (`event-protocol:*event-loop*`), a streamed request
  runs on a private loop of the same event backend, run by a pump thread.
- HTTP/1.1 keep-alive pool (`make-lru-connection-pool`): an idle connection
  is reused until just before the server's `Keep-Alive: timeout=N`. Without
  that header it is reused for `*pool-idle-limit*` seconds (30; per pool
  `:idle-limit`, NIL for no limit), then closed: servers that drop idle
  sockets without saying when (api.anthropic.com) otherwise answer the next
  request with EOF. An idempotent request (GET, HEAD, OPTIONS, TRACE, PUT,
  DELETE) that reads EOF before any response octet on a reused socket is
  sent again on a new one; a POST is not.
- A response cut off by EOF is `http-protocol:http-incomplete-response`, a
  connection error: `:retry` resends an idempotent request.
- Ragged TLS EOF (#94): by default a TCP close without a TLS `close_notify`
  ends a close-delimited HTTPS body (no `Content-Length`, not chunked) like a
  clean close, as Python's `ssl` (`suppress_ragged_eofs`), requests and
  urllib3 do. Anyone on the path can cut such a body short. A client made
  with `:strict-tls-eof t` (or `:defaults '(:strict-tls-eof t)`; the default
  for clients without the key is `*strict-tls-eof*`, NIL) fails it with
  `tls-ragged-eof-error`, an `http-tls-error` and an
  `http-incomplete-response` (so `:retry` resends an idempotent request on
  its read budget). A body that ends with `close_notify` is accepted in both
  modes, and framed bodies cut short stay `http-incomplete-response`.
  Restart `continue` accepts the body as it is: a blocking `send` then
  returns the response (`tls-ragged-eof-error-response`), a `:want-stream`
  body reads EOF where it ended (its queued octets are read first).

  ```lisp
  (handler-bind ((http-backend-async:tls-ragged-eof-error #'continue))
    (http:get url :client (http:make-http-client hb :strict-tls-eof t)))
  ```

## Fixes in 0.10.2

- A host with several addresses: when the connect to one is refused, the next one
  is tried, for requests and WebSockets, and for `:connect-to` with several
  addresses on every Lisp (#223). On SBCL a refusal that did not come at once
  ended the request.

## Fixes in 0.10.1

- The default proxy configuration is loaded once, not again for every blocking
  request (#219). On Windows, where it is read from the registry, a request on a
  kept-alive connection took 33 ms longer than it had to.

## Changes in 0.10.0

- http-protocol's `:trace-context` works (needs 0.16.0). A redirect to another
  origin drops `traceparent`, `tracestate` and `baggage` with `Authorization`
  (#216).

## Fixes in 0.9.3

- A streamed body (`:want-stream`) ends for its reader after the connection is
  back in the pool. The next request of the same client finds it there; before,
  it could dial a second connection (#211).
- SBCL: a connect given up while still pending (timeout, cancel) closes its
  descriptor at once. Before, it stayed open until a garbage collection (#212).

## Changes in 0.9.2

- CCL: requests no longer corrupt memory when another thread allocates (#204:
  `BOGUS object`, memory faults, a dead process). CCL 1.14 and older links the
  closures of a `LABELS` without its ephemeral GC's write barrier; `send-async`
  and `connect-async` made such closures for each request. Both are top-level
  functions of an explicit state now (#181). CCL fixed it after 1.14
  (Clozure/ccl#727).

## Changes in 0.8.1

- WebSocket `connect-async` compiles on CCL 1.14 arm64 again: the handshake
  state lives in the connection object, so its closures stay under CCL's
  30-value limit (#193). Before, CCL arm64 fell back to dexador.

## Changes in 0.8.0

- Needs ws-protocol 0.8.0 and http-protocol 0.10.2.
- WebSocket: `send-text`, `send-binary` and `ping` on a closed connection
  signal `ws-connection-closed` (CONTINUE drops the message) (#121).
- WebSocket: honours the client's `max-message-octets` (close 1009) and
  `close-timeout` from `make-ws-client` (#157).
- New system `http-backend-async/h2` (http2 + fast-websocket): depend on it
  to get HTTP/2 and RFC 8441 without a load at request time (#135).
- `make-http-client ... :retry-stale-non-idempotent t` (or
  `*retry-stale-non-idempotent*`) replays a POST once when a pooled
  connection turns out closed before any response octet (#77). Off by
  default: only for servers where a replay is safe.
- No warning about a missing optional coding in `Accept-Encoding` (#179).
- Loopback latency check: on Windows a request takes 0.2-0.6 ms (#178).
- Internal: request state declared once (#180); one await cell for blocking
  waits, WebSocket `connect` no longer polls (#186); image-dump test runs
  under cl-repo's output translations (#188).

## Fixes in 0.7.6

- A response read whole whose `Content-Length` exceeds
  `:max-response-body-octets` is refused at the header block with
  `http-response-too-large` instead of waiting for the body (#161), matching
  http-backend-dexador. `:want-stream t` bodies keep no body limit.

## Fixes in 0.7.5

- A blocking `send` on the shared I/O group now carries the caller's `let`
  of the response size limit specials (`*max-response-header-octets*`,
  `*max-interim-responses*`, `*max-response-body-octets*`,
  `*max-content-codings*`) to the I/O thread (#160).

## Fixes in 0.7.4

- Exit hook (`shutdown-io-groups`) goes through `process-protocol:add-exit-hook`
  instead of SBCL/CCL-only native hooks (#145), so it runs on CCL, ECL and ABCL
  as well. Save hooks stay per Lisp.

## Changes in 0.7.3

- Response size limits come from `http-protocol` ≥ 0.8.0 (#159): the
  condition, specials and capped decoding are the protocol's; this backend
  reads them with `client-response-limit`. `http-error-message` is read as a
  public export (#168, `http-protocol` ≥ 0.10.0).
- Tests use `event-protocol/promises:await` (#158) and `rove-fixtures` named
  fixtures (#165); floors are `event-protocol` ≥ 0.7.3 and
  `event-backend-libev` ≥ 0.2.6.

## Fixes in 0.7.0

Security and data-loss fixes from the 2026-12-17 review (cl-stack#892).

- Pooled connections are kept apart by `:verify` (#150). A connection opened
  by a `:verify nil` (or `:optional`) client is never handed to a client that
  verifies: that client dials its own and checks the certificate.
  `client-pool-tag` now carries the verify mode.
- CR, LF or NUL in a header value, a header name or method that is not an
  RFC 9110 token, or a space or control character in the request target
  signals `http-protocol-error` before anything is sent (#151): HTTP/1.1,
  HTTP/2, the proxy `CONNECT` and the WebSocket handshake. The message names
  the header, never its value.
- Response limits (#154), each a client `:defaults` key (NIL: no limit) with
  a special variable as default:

  | key | default |
  |-----|---------|
  | `:max-response-header-octets` | `*max-response-header-octets*`, 1 MiB (1xx responses and a proxy's CONNECT reply included) |
  | `:max-interim-responses` | `*max-interim-responses*`, 16 |
  | `:max-response-body-octets` | `*max-response-body-octets*`, 1 GiB; a body read whole, on the wire and decoded |
  | `:max-content-codings` | `*max-content-codings*`, 5 (as curl and urllib3) |

  Past one: `http-response-too-large` (an `http-protocol-error`;
  `http-response-too-large-limit-name` names the key), and the connection
  is closed. A `:want-stream t` body has no body limit.

  ```lisp
  (http:get url :client (http:make-http-client
                         hb :defaults '(:max-response-body-octets 10000000)))
  ```

- WebSocket (RFC 8441) data path (#152, #153): a message over 16 KiB is
  written whole (the fd stays armed for write until it is), frames sent
  back to back queue behind each other instead of replacing the unsent
  rest, a message split across reads arrives whole, and received data is
  credited back (WINDOW_UPDATE). A server Ping gets a Pong. A peer Close is
  echoed, fires `:close` with its code and reason, and the socket is closed.
  `close-connection :code :reason` sends them and closes the socket on the
  peer's Close or after `*ws-close-timeout*` (5 s). A frame the parser
  refuses closes with its code (1002, 1007). One message (fragments
  together) over `*ws-max-message-octets*` (64 MiB) closes with 1009.

## Fixes in 0.6.8

- Windows (SBCL): a nonblocking connect no longer fails with "Socket error
  in connect: 0 (The operation completed successfully.)" under GC load. SBCL
  can clear the thread's Winsock error between the failed call and
  `WSAGetLastError`, so the code read is 0. Connect now goes through Winsock
  directly, and a lost code (connect, recv, send) means "not done yet": the
  poll and `SO_ERROR` give the real outcome (#141).

## Fixes in 0.6.7

- CCL, ECL and other Lisps without a nonblocking connect here: the TCP
  connect (DNS included) runs on its own thread, so the `:connect` timeout
  fires and the loop keeps serving other requests. Before, the connect
  blocked the loop thread: a silent host held a request on CCL for minutes,
  whatever `:connect` said (#139). The worker's connect is bounded by
  `:connect` too; a socket it opens after the request gave up is closed.

## Fixes in 0.6.2

- An image that made a blocking request saves again (`save-lisp-and-die`,
  `uiop:dump-image`): `shutdown-io-groups` runs before the save, and the
  saved image starts a new shared group on its first request (#114).
- An origin certificate refused inside an `https://` proxy tunnel signals
  `tls-verify-error`, as on a direct origin (#130). So does any handshake a
  context with `SSL_VERIFY_PEER` ends on a bad certificate.
- TLS goes through cl-stack-ssl's client handshake surface: no `cl+ssl::`
  internals left (#131, cl-stack-ssl 3.5.9.15).

## Fixes in 0.6.1

- An `https://` origin through an `https://` proxy gets the client's
  `:tls-context` and `:tls-peer-check`, as a direct origin does (#127).
  Before, TLS inside the tunnel used the global context and skipped the
  peer check. The proxy hop itself keeps the global (or carried) context.
- The caller's global TLS context is read with
  `cl-stack-ssl:current-global-context` (cl-stack-ssl 3.5.9.14).

## Changes in 0.6.0

- A blocking `send` (and a blocking WS `connect`) keeps the caller's
  `cl+ssl:with-global-context`. Since 0.3.0 these run on the client's I/O
  thread, which did not see the caller's binding, so a private CA trusted
  that way failed with `tls-verify-error` (#123). The context now travels
  with the request: the direct TLS session, an `https://` proxy hop and TLS
  inside its tunnel all use it, and its connections are pooled apart.
  A client's `:tls-context` still wins for the origin.
- `make-async-backend` signals `unsupported-implementation` (an
  `http-protocol:unsupported-operation`, operation `:register-io`) on a Lisp
  whose sockets have no OS descriptor, with a `use-value` restart to return
  another backend. `socket-fd-supported-p` asks first (#65).

  ```lisp
  (handler-bind ((http-backend-async:unsupported-implementation
                   (lambda (c) (use-value (make-other-backend) c))))
    (http-backend-async:make-async-backend))
  ```

## Supported implementations

SBCL, CCL, ECL and LispWorks: each has a socket to file descriptor reader
(`sb-bsd-sockets`, `ccl`, `comm`). ABCL does not (its sockets are Java
objects): use another HTTP backend there.

## Tests in 0.6.5

- Each test has a deadline: 60 s, `HTTP_ASYNC_TEST_DEADLINE` (#78). Past it
  the suite prints the test name and every thread's backtrace; in CI
  (`CI=true` or `HTTP_ASYNC_TEST_DEADLINE_EXIT=1`) it then exits with
  status 3, so a hang ends the job in a minute with a report

## Fixes in 0.5.2

- A blocking WS `connect` without a bound loop works again: `client-io-group` takes a `ws-client` (it has no HTTP defaults) and gives the shared group. Since 0.4.0 it signalled `no-applicable-method` for `http-client-defaults`.

## Fixes in 0.5.1

- An IPv6 literal URL (`http://[::1]:8080/`) connects: literals skip the
  resolver (SBCL's asks for IPv4 only) and are parsed by `ip-protocol` (#109)
- A bound `event-protocol:*event-backend*` with no `*event-loop*` gets a loop
  of its own for a blocking request (#80)
- A failed lookup names the host on Windows too: a condition whose report
  fails (`gai_strerror` is not in ws2_32.dll) is described by its type (#86)
- An idle pooled HTTP/2 connection drops its read interest, so
  `event-protocol:run` returns once the requests are done (#79)
- A failed blocking WebSocket `connect` stops its loop pump from the loop
  thread and joins it; no `destroy-thread` (#92)
- Tests: a refused connect fails at once (#59); a watchdog prints a test that
  runs past 180 s (`HTTP_ASYNC_TEST_WATCHDOG`) and the thread backtraces (#78)

## Client TLS options *(0.5.0)*

HTTP/2 requests with a whole body now send `content-length` (some servers, Cloudflare DoH among them, answer 400 without it).

Keys in the client's `:defaults` plist:

- `:tls-context`: a cl+ssl `SSL_CTX` the client's TLS sessions are made
  from: its trust store (a private CA) and its client certificate (mutual
  TLS). Default: cl+ssl's global context (the OS store, cl-stack-ssl).
- `:tls-peer-check`: a function of the server certificate's DER octets and
  the host, called after verification. A condition it signals ends the
  request before any octet is sent: `tls-peer-check-error`
  (`tls-peer-check-error-cause`). Key pinning goes here.
- `:connect-to`: dial these addresses instead of resolving the host, while
  SNI and the certificate check keep the URL's host (curl `--connect-to`).
  An alist `(("dns.example" "192.0.2.1" "2001:db8::1"))` or a function of the
  host. Direct connections only.

A failed certificate check is `tls-verify-error` (an `http-tls-error`).
Connections of a client with any of these keys are pooled apart from other
clients' (`client-pool-tag`).

```lisp
(let ((ctx (cl+ssl:make-context :verify-location "ca.crt"
                                :certificate-chain-file "client.crt"
                                :private-key-file "client.key")))
  (http:get "https://dns.example/dns-query?dns=..."
            :client (http:make-http-client
                     hb :defaults (list :tls-context ctx
                                        :tls-peer-check #'check-pin
                                        :connect-to '(("dns.example" "192.0.2.1"))))))
```

## Threads and loops

Since 0.3.0 (#105) a blocking `send` (`http:request`, `http:get`, …) with no
loop bound by the caller runs on a shared I/O thread, as Java's
`HttpClient` does:

- An `async-io-group` runs one or more I/O threads, each driving one
  long-lived `event-protocol` loop (a loop group, as Netty's
  `EventLoopGroup`; 0.4.0, #108). The calling thread submits the request
  with `wake-call` and waits; any number of threads share the loops.
- Size: `:io-threads n` on `make-http-client` (implies `:io-loop :own`),
  or `*io-threads*` for new groups, the shared ones included. Default
  `default-io-threads`: the processor count, at most 4, on every Lisp.
  CCL: several loops need event-backend-libuv 0.2.9 or event-backend-libev
  0.2.5 (an atomic wake queue; older ones lose a `wake-call`, #113). A
  worker's thread starts with its first request.
- Pick: the worker with the fewest requests in flight, the lowest index on
  a tie. One caller stays on worker 0 (one thread, its keep-alive
  connection reused); concurrent callers spread over the workers.
- Which group: a client made with `:io-loop :own` owns one, made lazily
  (the thread starts with its first request) and stopped by
  `http:close-http-client` / `http:with-client` (0.9.0, #192) or
  `close-async-client`. Every other client (the default `:shared`, and the
  client `http:request` makes per call) uses the process-wide group of the
  event backend class `*event-backend-maker*` returns. `shutdown-io-groups`
  stops them all; it runs at process exit and before the image is saved
  (SBCL, CCL; `uiop:dump-image` elsewhere). A saved image starts a new
  shared group with its first blocking request; a client's own group stays
  closed (0.6.2).
- Connections are pinned to the loop that dialed them: the pool key carries
  the loop (`loop-pool-key`), so a connection is never driven by two loops.
  Keep-alive connections and HTTP/2 streams are reused across calls and
  threads on the same loop. A closed group closes its pooled connections.
- A loop of your own: call `(drop-loop-connections pool loop)` on its thread
  before `close-event-loop` (0.9.0, #196). It discards the loop's idle
  connections, which no later request could take, and returns their count. The
  backend does it for the loops it makes itself.
- In-flight limit per group: `*max-in-flight*` (64) requests at once,
  `*max-in-flight-per-host*` (16) to one origin, over all its I/O threads. More wait for a slot; they
  never fail for it. Per client: `:max-in-flight` / `:max-in-flight-per-host`
  (implies `:io-loop :own`). A streamed body holds its slot until it ends.
- A `:want-stream` body is fed by the I/O loop and read on the caller's
  thread: no pump thread per request.
- Errors keep their types. The condition is made on the I/O thread and
  signalled again on the caller's, so `handler-bind` around `send` sees it
  as before; restarts the caller sees (`tls-ragged-eof-error`'s `continue`)
  are established on the caller's thread. Specials a request reads when it
  starts (`*default-connection-pool*`, `*strict-tls-eof*`, `*pool-idle-limit*`,
  the response size limit specials, the h2 limits, …) are the caller's
  values; one read later from an I/O callback is the I/O thread's global
  value.
- A caller unwound while it waits (an interrupt, a `throw`) cancels its
  request on the loop. Closing the client fails requests in flight and
  waiting with `http-client-closed-error` (not retried). If the I/O thread
  dies, its requests fail with `io-loop-error` at once and the next request
  starts a new thread.
- Cancel token (0.9.0, #191): `(make-http-request … :token token)` with an
  `event-protocol` cancel token. Canceling it, from any thread, or its
  deadline aborts the request in any phase: the connection closes (an HTTP/2
  stream is reset, its connection stays) and the request, or the streamed
  body's reader, gets the token's reason (`event-canceled`,
  `event-timeout`). A canceled token fails a request before it connects.
- A caller that bound `event-protocol:*event-backend*` and `*event-loop*`
  keeps the old behaviour: `send` runs that loop on its own thread, and
  `send-async` uses the bound loop. A blocking `send` from a callback on the
  I/O thread is refused (`http-error`): use `send-async` there.
- An event backend without `wake-call` gets a loop per call, as before.
  Needs `event-protocol` ≥ 0.7.3 and `event-backend-libuv` ≥ 0.2.6.
  Several I/O threads on libev need `event-backend-libev` ≥ 0.2.6 (per-loop
  callback tables and a stop before run is kept, event-backend-libev#27, #37).

```lisp
;; global: threads do not inherit dynamic bindings
(setf http-backend-async:*event-backend-maker* #'event-backend-libuv:make-libuv-backend)

;; one client, many threads, one loop
(let ((client (http:make-http-client hb :io-loop :own :max-in-flight-per-host 8)))
  (unwind-protect
       (mapc #'bt:join-thread
             (loop repeat 8
                   collect (bt:make-thread
                            (lambda ()
                              (dotimes (i 25)
                                (http:get "http://127.0.0.1:8080/ok"
                                          :backend hb :client client))))))
    (http-backend-async:close-async-client client)))
```

Loopback numbers (macOS arm64, libuv, `tests/shared-loop-bench.lisp`, a
fresh client per request): before, 200 / 800 loops made for 1 / 8 threads;
after, 1 loop. Requests/s 1 thread 10–12k → 13–17k (warm); 8 threads 33–43k →
16–29k: one I/O thread serialised what 8 private loops ran in parallel.
0.4.0 (#108, `tests/loop-group-test.lisp`), 8 threads by I/O threads:
1 → 27k, 2 → 42k, 4 → 39k, 8 → 42k req/s (best of 3). More than 2–4
threads add nothing on loopback, so the default stops at 4.

## Use

```lisp
(asdf:load-system "event-backend-libuv")
(asdf:load-system "http-backend-async")

(let* ((eb (event-backend-libuv:make-libuv-backend))
       (el (event-protocol:make-event-loop eb))
       (hb (http-backend-async:make-async-backend)))
  (event-protocol:with-event-backend (eb)
    (event-protocol:with-event-loop-var (el)
      (let ((http-protocol:*http-backend* hb))
        (blackbird:attach
         (http:get-async "http://127.0.0.1:8080/ok")
         (lambda (res)
           (print (http:response-status res))
           (event-protocol:stop eb el)))
        (event-protocol:run eb el)))))
```

## Test matrix

```bash
HTTP_ASYNC_EVENT_BACKEND=libuv qlot exec ros -e '(asdf:test-system "http-backend-async")'
HTTP_ASYNC_EVENT_BACKEND=libev qlot exec ros -e '(asdf:test-system "http-backend-async")'
```

Tracks [egao1980/cl-stack#31](https://github.com/egao1980/cl-stack/issues/31).

## Publish

Source-only OCI publish is centralized in [`cl-stack-systems`](https://github.com/egao1980/cl-stack-systems)
(`imports/http-backend-async/qlfile` pin + shared `publish.yml`). Packaging metadata lives in the `.asd`
(`auto-package-spec`):

```bash
gh workflow run publish.yml -R egao1980/cl-stack-systems -f import=http-backend-async
```

