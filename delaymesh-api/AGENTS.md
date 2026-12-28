# Rules for delaymesh-api

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, section 12](../docs/init/03-technical-design.md#12-http-api-与管理台), the details in the [spec of iteration 08](../docs/specs/m1-core/08-ingress-routing.md).

- **`openapi/delaymesh-v1.yaml` is the contract.** Change it first; the interfaces and types in `com.delaymesh.api.generated` are generated from it during the build. Never return a field or status that is not in it.
- This module only translates between HTTP and `MessageService`. Decisions about routing and storage belong to `delaymesh-router`.
- **Never return or log payloads, `sink_config` or the values of rejected fields.** An error names the field. The name of an unknown field comes from the caller, so it is not shown either.
- Spring logs the objects it passes to controllers. Types that hold a payload or `sink_config` need a `toString()` without them; the generated one shows everything.
- `sink_config` is passed on as the text of the request. Parsing it into objects would change its numbers.
- Limits of size are checked while reading, so that memory does not depend on the size of a request.
- All errors, also those of Spring and of the web server, have the format of `ErrorResponse` and an `X-Request-Id`.
