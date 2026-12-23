# Changelog

All notable changes to nhttpc will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0] - 2026-12-23

### Added

- HTTP/3: `nhttpc:open/2` opens HTTP/3 connections.
- HTTP/3: the pool option `http3 => alt_svc` discovers HTTP/3 from the
  `Alt-Svc` field (RFC 7838). The pool starts on TCP and moves its
  connections to QUIC one at a time while the origin advertises `h3`. A
  failed QUIC connect stops QUIC, and a 421 response on QUIC moves the pool
  back to TCP.
- HTTP/3: `nhttpc:request/2` takes a `{stream, Source}` body with
  `via => {pool, Ref}` and `via => {conn, Conn}`.
- `nhttpc_multipart` builds `multipart/form-data` request bodies from fields,
  files and raw parts. File parts stream from disk.
- `t:nhttpc:error/0` has a `{multipart_error, Reason}` arm.
- `t:nhttpc:body_reason/0` has a `{file_size_changed, Path}` arm. A form whose
  file changes size gives
  `{body_error, {iterator, {file_size_changed, Path}}}`.

### Changed

- HTTP/3: the order of `versions` is the order of the connect attempts on
  every path (RFC 9114 Section 3.1). `[http3, http2]` tries QUIC first,
  `[http2, http3]` tries TCP first, and a failed connect tries the other
  transport. Before, any `versions` with `http3` connected over QUIC only. A
  pool keeps the transport of its first handshake until it has no
  connection left.
- `versions` with `http3` between two TCP versions give
  `{invalid_opts, interleaved_versions}`.
- Require `nhttp_lib` 2.3.0, which requires `nquic` 1.3.0.
- HTTP/3: `nhttpc:stream/2` with a `{stream, Source}` body gives
  `{invalid_opts, stream_requires_http2}`.
- HTTP/3 verifies certificates and uses the `tls` option. A self-signed
  server needs `cacertfile` or `verify => verify_none`.
- With `http3` in `versions`, `tls` keys that QUIC cannot honor give
  `{invalid_opts, {http3_tls_option, Key}}`.
- `nhttpc:open/2` waits up to `timeouts.connect`, not a fixed five seconds.
- `tls.versions` takes `'tlsv1.2'` and `'tlsv1.3'` only. Other values give
  `{invalid_opts, {bad_tls_versions, Versions}}`, from `ws_open/2` too.
- WebSocket honors `tls.certs_keys` and `tls.wildcard_hostname`.
- A pooled request waits for a connection up to `timeouts.checkout`, not
  `timeouts.request`.
- HTTP/2: a response that ends before the request body no longer cuts the
  body (RFC 9113 Section 8.1). On a pool and on a connection from
  `open/2`, the response reaches the caller at once and the connection
  sends the rest of the body. A `oneshot` request sends the rest of the
  body, then returns the response. RST_STREAM from the server and the
  request deadline stop the body.
- HTTP/2 and HTTP/3: a source that returns an error after a complete response
  does not change the result. The request gives the response, and the
  client logs an `upload_failed_after_response` warning.

### Security

- HTTP/3 no longer skips certificate verification.
- TLS over TCP offers only `tls.versions`. A server that supports none of
  them fails the handshake.

### Fixed

- `tls.versions` reaches the TLS handshake on every TCP path.
- HTTP/3: a cancelled or aborted pooled request also sends STOP_SENDING
  (RFC 9114 Section 4.1.1).
- HTTP/3: stop server uni streams of an unknown type (RFC 9114 Section 6.2).
- HTTP/3: close the connection on a server-initiated bidi stream
  (RFC 9114 Section 6.1).
- HTTP/3: a oneshot request body above one congestion window no longer
  stalls.
- HTTP/3: a oneshot request runs in its own process and leaves no QUIC
  message in the mailbox of the caller.
- HTTP/3: oneshot errors after connect match HTTP/1.1 and HTTP/2.
- HTTP/3: a pooled request body above the peer window waits for flow
  control instead of failing.
- HTTP/3: a oneshot request body above the peer window waits for flow
  control instead of failing, and the source is read as the peer takes it.
- HTTP/3: a oneshot request whose response ends before its body sends the
  rest of the body first (RFC 9114 Section 4.1).
- HTTP/3: an early response without STOP_SENDING reaches the caller while
  the body goes on (RFC 9114 Section 4.1.2).
- HTTP/3: a send that QUIC refuses fails only its request.
- HTTP/3: a pooled body that outlives its response holds its stream slot
  until it ends.
- HTTP/2: a oneshot upload whose source fails resets its stream with CANCEL.
  The connection closes after the peer acknowledges a PING sent after the
  reset, or after 5000 ms or the request deadline, whichever comes first.
- HTTP/2: a pooled body that outlives its response holds its stream slot
  and its request deadline, and the idle check and a GOAWAY wait for it.
- HTTP/2: a draining connection (GOAWAY or `max_streams_per_connection`)
  sends a PING after its last request. It closes after the peer
  acknowledges the PING, or after 5000 ms.
- `oneshot` over TCP counts the connect in `timeouts.request`.
- `oneshot` uses only the versions in `versions`. Over TLS, another
  negotiated protocol fails with `{tls_error, {handshake, {alpn, _}}}`.
- A pooled request honors its own `timeouts.checkout`.
- HTTP/1.1 and URLs: signed or malformed numbers are refused, or ignored in
  `Keep-Alive`.
- HTTP/1.1: malformed response framing with `body_to` returns a protocol
  error instead of crashing the caller.

## [1.3.0] - 2026-12-02

### Added

- `nhttpc_sse`: a pure decoder for `text/event-stream` bodies
  (WHATWG HTML, server-sent events). It takes the `data` events of
  `nhttpc:stream/2` and gives events, `retry` values and the last event
  ID. `is_event_stream/1` checks the content type.
- The `{sse_error, {event_too_large, Max}}` arm of `nhttpc:error()`.

### Fixed

- The error events of `oneshot` `stream/2` handles and of `send/2`
  handles carry `nhttpc:error()`, the value that `await/2` gives. A body
  timeout is `{timeout, body}`, not an internal map.
- An idle HTTP/2 connection no longer overwrites the send credit that a
  pooled checkout claimed at the same moment. Before, the connection
  showed credit its peer did not grant. Bodies were then admitted,
  refused and sent to another connection, until the connection was idle
  again.

## [1.2.0] - 2026-11-25

### Added

- `nhttpc:stream/2` takes `via => {pool, Ref}` and `via => {conn, Conn}`
  on HTTP/2, with `consume/2` as stream window credit and `cancel/1` as
  RST_STREAM. Other protocols return
  `{invalid_opts, stream_requires_http2}`.
- `nhttpc:request/2` and `nhttpc:stream/2` take a `{stream, Source}`
  body and `body_from` with `via => {pool, Ref}` and
  `via => {conn, Conn}` on HTTP/2. The source runs in a process of its
  own, and the stream window of the peer is its backpressure. Such a
  request has no retry and follows no redirect. Other protocols return
  `{invalid_request, stream_body_requires_http2}`.

### Fixed

- `timeouts => #{request => infinity}` no longer stops the pool manager
  or a pooled connection.
- A pooled HTTP/2 request that reaches the request timeout of its
  connection gives its stream slot back.
- A `oneshot` stream ends when its owner exits, and uses HTTP/2 on an
  `http` URL with `versions => [http2]`.
- A request body that is not iodata no longer stops a pooled
  connection. The request returns `{invalid_request, invalid_body}`.
- `nhttpc:stream/2` with `via => oneshot` and a `{stream, Source}` body
  returns `{invalid_request, stream_body_requires_shared_connection}`.
  The stream worker no longer stops with `badarg`.

## [1.1.1] - 2026-10-28

### Changed

- Require `nhttp_lib` 2.1.1. The nhttpc API and its behavior do not
  change.

## [1.1.0] - 2026-10-27

### Added

- The QUERY method (RFC 10008) on HTTP/1.1, HTTP/2 and HTTP/3.
  `nhttpc:url/2` and `nhttpc:request/1,2` accept `query` and
  `<<"QUERY">>`. A retry treats QUERY as idempotent. A 301 or a 302
  redirect keeps the QUERY method and the body.

### Changed

- Require `nhttp_lib` 2.1.0 and `nquic` 1.2.0. The HTTP/2 codec checks
  the connection preface of the server (RFC 9113 Section 3.4) and keeps
  the HPACK state after a malformed field section. An HTTP/3 connection
  completes the handshake after the loss of the server Initial or the
  client Finished. Loss detection and congestion control conform to
  RFC 9002 and RFC 9438.

## [1.0.0] - 2026-10-21

Initial public release.

### Public surface

- `nhttpc`: request / response API, pool lifecycle, async / streaming
  envelope, WebSocket, opts vocabulary, error taxonomy.
- `nhttpc_cookie_jar`: opaque-ref cookie jar with `start_link/0,1`,
  `stop/1`, `get/2`, `set/3`, `set_from_headers/3`, `clear/1,2`,
  `all/1`, `persist/1`.

Everything else is an implementation module.

### Features

- **Protocols**: HTTP/1.1, HTTP/2 (ALPN), HTTP/3 (QUIC), WebSocket
  (RFC 6455).
- **Dispatch modes**: `via => oneshot | {pool, Ref} | {conn, Conn}`.
  Illegal combinations unrepresentable.
- **Async / streaming envelope**: every async surface delivers
  `{nhttpc, Handle, Event}`. `cancel/1` returns only after draining
  the owner's mailbox of `{nhttpc, Handle, _}`.
- **Streaming backpressure**: explicit consumer credit via
  `consume/2`; `{pause, _}` / `{resume, _}` events on the same
  envelope.
- **Sane defaults**: TLS verify on with system CAs, decompression
  on, redirect-following on with a cap, retries off. Once enabled,
  retries of a non-idempotent method fire only on `connection_refused`.
- **TLS key exchange groups**: `tls => #{supported_groups => Groups}`
  and the `supported_groups` key of `nhttpc_conn:conn_opts()` set the
  groups the client offers, so a client on OTP 29 can reach a server
  without ML-KEM.
- **Sealed error taxonomy**: every public spec returns
  `{error, nhttpc:error()}`; no upstream `term()` leaks except the
  documented `{connect_error, term()}` arm for QUIC. An HTTP/2 GOAWAY
  with debug data reaches the caller as
  `{protocol_error, http2, {h2, Code, DebugData}}`.
- **Telemetry**: `telemetry` events and OpenTelemetry metrics and
  traces for the request, connection and pool lifecycle, gated by
  `otel => true | #{events, metrics, traces}`. Request `stop` and
  `error` events carry the full request metadata, and `start` events
  measure `monotonic_time`. `[nhttpc, pool, checkout]` and
  `[nhttpc, pool, checkin]` fire for every pooled request, and a
  checkout served by the lock-free path reports a `queue_time` of 0.
  `[nhttpc, pool, credit_starved]`, `[nhttpc, connection, credit]` and
  `[nhttpc, connection, goaway]` report HTTP/2 flow control and
  connection shutdown. See the Telemetry section of the `nhttpc` docs.

### HTTP/2 pooling and flow control

- The pool option `stream_selection` takes `pack` (default) or
  `spread`. Under `pack` the pool starts one multiplexed connection and
  opens another only when every connection sits at its concurrent
  stream cap, bounded by `size + max_overflow`, so `size` is an upper
  bound and not a target. Under `spread` the pool opens `size`
  connections at start. An HTTP/1.1 pool always fills to `size`.
- Pooled HTTP/2 and HTTP/3 checkout and checkin are lock-free and do
  not pass through the pool manager. A checkout reserves a stream slot
  and the send credit for its body with one compare-and-swap each.
- A request is admitted only to a connection that can carry its body,
  under both `stream_selection` policies. When none can, the pool opens
  the next connection. The `nhttpc` docs describe, next to `max_overflow`,
  how to size a pool for a peer that credits on processing.
- The concurrent stream cap of each connection follows the peer's
  `SETTINGS_MAX_CONCURRENT_STREAMS`, default 100.
- A body that fits a fresh stream window is sent whole against the
  credit reserved at checkout, so it never waits in the send queue
  behind its HEADERS frame. A connection that cannot send it whole
  refuses it with `refused_stream`.
- A body above the peer's credit waits in the codec send queue, bounded
  by the pool options `max_send_buffer` and `max_queued_streams`, and
  is sent as WINDOW_UPDATE frames arrive. Poolless requests, streaming
  uploads and streaming downloads use the same queue.
- A request the peer refuses before its stream opens, or that meets a
  send queue bound, fails with
  `{stream_error, {protocol, refused_stream}}`. The pool re-dispatches
  it onto another connection whatever the method and the caller's
  retry options, since no frame reached the peer, at most twice and
  within the caller's deadline.
- A request or streaming upload that times out with octets still
  queued sends RST_STREAM and fails with the retryable
  `refused_stream` reason, because the peer never saw its END_STREAM.
- In a streaming upload `chunk_size` is the read size of a file
  source, not a frame size, and progress reports the octets written to
  the socket.
- Receive credit is returned in batches: the connection window at
  32 KiB of consumed octets and on the last frame of every stream, each
  stream window at half its size.

### Quality bar

- `rebar3 check` clean (compile + format + xref + dialyzer + hank,
  warnings treated as errors).
- `nhttpc_unified_async_SUITE` enforces the cancel-no-leak contract
  across HTTP/1.1, HTTP/2, HTTP/3, and WebSocket, plus five hardening
  scenarios: TLS-handshake cancellation, pool race after conn death,
  H3 mid-drain cancellation, upload mid-file-read cancellation, and
  the send / socket-flush race.
- Full CT suite green (`rebar3 test`).
