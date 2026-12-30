# DelayMesh Admin Web

The admin console: find a message, see why its delivery failed and deliver it again; check the time wheels and the nodes; reduce the number of time wheels after nodes have been removed. It is a static web page that uses the admin API, `/admin/v1`.

It is built with Vue 3, TypeScript and Element Plus, and is not part of the Maven build.

## Develop

Node.js 22.12 or newer is required, and Google Chrome for the browser tests.

```bash
npm ci
npm run dev        # with a node at DELAYMESH_ADMIN_URL, by default http://127.0.0.1:8081
npm run generate   # the types of the API, from ../openapi/delaymesh-v1.yaml
npm run check      # types, lint rules and format
npm run format     # fix the format
npm test           # unit tests
npm run test:e2e   # browser tests with simulated answers
npm run build      # the files to deploy, in dist/
```

## Deploy

Any server for static files can serve `dist/`, below any path. [`nginx/default.conf`](nginx/default.conf) is an example that also passes requests for the admin API on to `http://delaymesh:8081`, so that the page and the API have the same origin.

If the API is somewhere else, change `config.js`. The console does not have to be built again:

```js
window.DELAYMESH_CONFIG = {
  apiBaseUrl: "https://api.example.com",
};
```

With another origin, add it to `connect-src` of the content security policy as well, and add the origin of the page to `DELAYMESH_ADMIN_CORS_ORIGINS` of the server.

`index.html`, `config.js` and `licenses.txt` must not be cached. The names of all other files contain a hash of their content, so they can be cached for as long as you like.

If the server requires a token, the console asks for it and keeps it in the `sessionStorage` of the tab.
