# Rules for delaymesh-admin-web

In addition to the [rules of the repository](../AGENTS.md). The details are in the [spec of iteration 15](../docs/specs/m3-delivery-and-operations/15-admin-web.md).

- **`openapi/delaymesh-v1.yaml` is the contract.** The types in `src/generated` are generated from it and never committed. Requests are only sent by the functions in `src/api/admin.ts`, not with `fetch`.
- The console shows what the API returns. It does not work out or change the state of a message by itself; after an operation it loads the page again.
- **An operation is sent once.** Without a clear answer its result is `unknown`: never call it a failure, and never send it again. This includes answers with 5xx, a lost connection, a timeout and content that cannot be read. All operations go through `src/operations.ts`.
- **Queries go through `useQuery`**, which ignores late answers. The data of other filters or of another message must never be visible, so the component that uses it is created again for them (see the `key` in `App.vue` and `MessageListPage.vue`).
- The token is only in `sessionStorage`. It never appears in an address, a log or an error. Cursors are only in memory.
- Text of the server is never inserted as HTML.
- All texts are in `src/text.ts`, in English and Chinese.
- The `data-testid` and `data-value` attributes in the spec are used by the acceptance. Do not change them.
- Tables are native `<table>` elements, because rows of `ElTable` cannot have a `data-testid`.
- Nothing is loaded from other servers, and the content security policy in `nginx/default.conf` must be sufficient. `vite.config.ts` contains the same policy for the browser tests.
- A new library needs the approval of a maintainer. Versions are exact, and `package-lock.json` only refers to `https://registry.npmjs.org/`.
