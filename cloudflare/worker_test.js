import { createServer } from "node:http";
import assert from "node:assert/strict";
import worker, { wantsMarkdown, markdownPath, isPassthroughPath, HOP_HEADER } from "./worker.js";

assert.equal(wantsMarkdown(null), false);
assert.equal(wantsMarkdown(""), false);
assert.equal(wantsMarkdown("text/html"), false);
assert.equal(wantsMarkdown("text/html, text/markdown;q=0.9"), true);
assert.equal(wantsMarkdown("text/markdown"), true);

assert.equal(markdownPath("/"), "/index.md");
assert.equal(markdownPath(""), "/index.md");
assert.equal(markdownPath("/architecture/"), "/architecture/index.md");
assert.equal(markdownPath("/architecture"), "/architecture/index.md");
assert.equal(markdownPath("/processors/iceberg/"), "/processors/iceberg/index.md");
assert.equal(markdownPath("/index.md"), "/index.md");
assert.equal(markdownPath("/docs/index.md"), "/docs/index.md");

assert.equal(isPassthroughPath("/assets/css/site.css"), true);
assert.equal(isPassthroughPath("/robots.txt"), true);
assert.equal(isPassthroughPath("/sitemap.xml"), true);
assert.equal(isPassthroughPath("/llms.txt"), true);
assert.equal(isPassthroughPath("/llms-full.txt"), true);
assert.equal(isPassthroughPath("/architecture/"), false);
assert.equal(isPassthroughPath("/index.md"), false);

const files = {
  "/": { type: "text/html; charset=utf-8", body: "<html>home</html>" },
  "/index.md": { type: "text/plain", body: "# Home markdown\n" },
  "/architecture/": { type: "text/html; charset=utf-8", body: "<html>arch</html>" },
  "/architecture/index.md": { type: "text/plain", body: "# Architecture markdown\n" },
  "/missing/": { type: "text/html; charset=utf-8", body: "<html>missing page</html>" },
};

const server = createServer((req, res) => {
  const item = files[req.url];
  if (!item) {
    res.writeHead(404, { "Content-Type": "text/html" });
    res.end("<html>404</html>");
    return;
  }
  res.writeHead(200, { "Content-Type": item.type });
  if (req.method === "HEAD") {
    res.end();
    return;
  }
  res.end(item.body);
});

await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const { port } = server.address();
const origin = `http://127.0.0.1:${port}`;

const originalFetch = globalThis.fetch;
globalThis.fetch = (input, init) => {
  const req = input instanceof Request ? input : new Request(input, init);
  const u = new URL(req.url);
  return originalFetch(new Request(origin + u.pathname + u.search, req));
};

try {
  const html = await worker.fetch(new Request("https://kafscale.io/architecture/", {
    headers: { Accept: "text/html" },
  }));
  assert.equal(html.status, 200);
  assert.match(html.headers.get("content-type"), /text\/html/);
  assert.equal(await html.text(), "<html>arch</html>");

  const md = await worker.fetch(new Request("https://kafscale.io/architecture/", {
    headers: { Accept: "text/html, text/markdown;q=0.8" },
  }));
  assert.equal(md.status, 200);
  assert.equal(md.headers.get("content-type"), "text/markdown; charset=utf-8");
  assert.equal(md.headers.get("vary"), "Accept");
  assert.equal(await md.text(), "# Architecture markdown\n");

  const home = await worker.fetch(new Request("https://kafscale.io/", {
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(home.status, 200);
  assert.equal(home.headers.get("content-type"), "text/markdown; charset=utf-8");
  assert.equal(await home.text(), "# Home markdown\n");

  const direct = await worker.fetch(new Request("https://kafscale.io/index.md"));
  assert.equal(direct.status, 200);
  assert.equal(direct.headers.get("content-type"), "text/markdown; charset=utf-8");
  assert.equal(await direct.text(), "# Home markdown\n");

  const missing = await worker.fetch(new Request("https://kafscale.io/missing/", {
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(missing.status, 200);
  assert.match(missing.headers.get("content-type"), /text\/html/);
  assert.equal(await missing.text(), "<html>missing page</html>");

  const robots = await worker.fetch(new Request("https://kafscale.io/robots.txt", {
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(robots.status, 404);

  const hop = await worker.fetch(new Request("https://kafscale.io/architecture/", {
    headers: { Accept: "text/markdown", [HOP_HEADER]: "1" },
  }));
  assert.match(hop.headers.get("content-type"), /text\/html/);

  const head = await worker.fetch(new Request("https://kafscale.io/", {
    method: "HEAD",
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(head.status, 200);
  assert.equal(head.headers.get("content-type"), "text/markdown; charset=utf-8");
  assert.equal(await head.text(), "");

  console.log("worker tests passed");
} finally {
  globalThis.fetch = originalFetch;
  server.close();
}
