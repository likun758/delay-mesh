# Rules for delaymesh-sink-http

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, sections 11.2 and 11.5](../docs/init/03-technical-design.md#112-http-sink), the details in the [spec of iteration 12](../docs/specs/m3-delivery-and-operations/12-sinks.md).

- This module depends on `spi`, OkHttp and the SLF4J API only. `Addresses` and `Host` also exist in `delaymesh-sink-kafka`: change both.
- **At most one request for each `deliver`.** OkHttp repeats requests in more cases than its settings show. After an update of OkHttp, read `RetryAndFollowUpInterceptor` and `RouteSelector` again.
- **The address that is checked is the one that is used.** Names are checked in `NameResolver`, which OkHttp asks when it opens a connection. It does not ask for IP addresses: these are only checked in `HttpSink.read`.
- No proxy of the system is used. `Proxy.NO_PROXY` alone does not prevent SOCKS, therefore there is `DirectSocketFactory`.
- `NameResolver` finds the limit of a call through a `ThreadLocal`. It relies on OkHttp calling `Dns.lookup` in the thread of the call.
- The status comes from `CallProgress`, never from the response alone: OkHttp throws exceptions for some complete responses. Once there is a status, nothing changes the result.
- `timeout_ms` limits the whole call. Do not add limits for its parts.
- Do not enable `fastFallback`: it needs a thread for every address of a name, without a limit.
- `validate` never accesses the network.
- Error summaries and exceptions are fixed texts. Never use the message of an exception of OkHttp or the JDK, which contains the host.
