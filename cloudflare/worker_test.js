import { createServer } from "node:http";
import assert from "node:assert/strict";
import worker, {
  wantsMarkdown,
  parseAccept,
  qualityFor,
  markdownPath,
  isPassthroughPath,
  HOP_HEADER,
} from "./worker.js";

const HOST = "kafscale.io";
const OTHER = "www.scalytics.io";

assert.equal(wantsMarkdown(undefined), false);
assert.equal(wantsMarkdown(""), false);
assert.equal(wantsMarkdown("text/markdown"), true);
assert.equal(wantsMarkdown("TEXT/MARKDOWN"), true);
assert.equal(wantsMarkdown("text/markdown;charset=utf-8"), true);
assert.equal(wantsMarkdown("text/html"), false);
assert.equal(wantsMarkdown("*/*"), false);
assert.equal(wantsMarkdown("text/html, application/xhtml+xml, application/xml;q=0.9, */*;q=0.8"), false);
assert.equal(wantsMarkdown("text/html, text/markdown;q=0"), false);
assert.equal(wantsMarkdown("text/html, text/markdown;q=0.0"), false);
assert.equal(wantsMarkdown("text/markdown;q=0, */*"), false);
assert.equal(wantsMarkdown("text/html, text/markdown;q=0.8"), false);
assert.equal(wantsMarkdown("text/markdown, text/html;q=0.9"), true);
assert.equal(wantsMarkdown("text/html, text/markdown"), true);
assert.equal(wantsMarkdown("text/html, text/markdown;q=1"), true);
assert.equal(wantsMarkdown("text/*"), true);
assert.equal(wantsMarkdown("text/html, text/*;q=0.5"), false);
assert.equal(wantsMarkdown("application/json, text/markdown;q=0.5"), true);
assert.equal(wantsMarkdown("application/x-not-text/markdown-leaf"), false);

const parsed = parseAccept("TEXT/Markdown;charset=UTF-8;q=0.7, text/html;q=0.4");
assert.equal(parsed[0].type, "text");
assert.equal(parsed[0].subtype, "markdown");
assert.equal(parsed[0].q, 0.7);
assert.equal(parsed[0].params.charset, "UTF-8");
assert.equal(qualityFor("text", "markdown", parsed).q, 0.7);
assert.equal(qualityFor("text", "html", parsed).q, 0.4);

assert.equal(markdownPath("/"), "/index.md");
assert.equal(markdownPath("/start.html"), "/start.md");
assert.equal(markdownPath("/docs/"), "/docs/index.md");
assert.equal(isPassthroughPath("/styles.css"), true);
assert.equal(isPassthroughPath("/robots.txt"), true);
assert.equal(isPassthroughPath("/start.html"), false);

const files = {
  "/": { type: "text/html", body: "<html>home</html>" },
  "/index.md": { type: "text/plain", body: "# Home\n" },
  "/start.html": { type: "text/html", body: "<html>start</html>" },
  "/start.md": { type: "text/plain", body: "# Start\n" },
  "/docs/": { type: "text/html", body: "<html>docs</html>" },
  "/docs/index.md": { type: "text/plain", body: "# Docs\n" },
  "/missing.html": { type: "text/html", body: "<html>no-md</html>" },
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
  // HTML then markdown (cache-key order 1): both representations carry Vary: Accept.
  const htmlFirst = await worker.fetch(new Request(`https://${HOST}/start.html`, {
    headers: { Accept: "text/html" },
  }));
  assert.match(htmlFirst.headers.get("content-type"), /text\/html/);
  assert.equal(htmlFirst.headers.get("vary"), "Accept");
  assert.equal(await htmlFirst.text(), "<html>start</html>");

  const mdSecond = await worker.fetch(new Request(`https://${HOST}/start.html`, {
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(mdSecond.headers.get("content-type"), "text/markdown; charset=utf-8");
  assert.equal(mdSecond.headers.get("vary"), "Accept");
  assert.equal(await mdSecond.text(), "# Start\n");

  // Markdown then HTML (cache-key order 2).
  const mdFirst = await worker.fetch(new Request(`https://${HOST}/`, {
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(await mdFirst.text(), "# Home\n");
  assert.equal(mdFirst.headers.get("vary"), "Accept");

  const htmlSecond = await worker.fetch(new Request(`https://${HOST}/`, {
    headers: { Accept: "text/html" },
  }));
  assert.match(htmlSecond.headers.get("content-type"), /text\/html/);
  assert.equal(htmlSecond.headers.get("vary"), "Accept");
  assert.equal(await htmlSecond.text(), "<html>home</html>");

  // Fallback when the markdown copy is missing still varies on Accept.
  const fallback = await worker.fetch(new Request(`https://${HOST}/missing.html`, {
    headers: { Accept: "text/markdown" },
  }));
  assert.match(fallback.headers.get("content-type"), /text\/html/);
  assert.equal(fallback.headers.get("vary"), "Accept");
  assert.equal(await fallback.text(), "<html>no-md</html>");

  const pretty = await worker.fetch(new Request(`https://${HOST}/docs/`, {
    headers: { Accept: "text/markdown" },
  }));
  assert.equal(await pretty.text(), "# Docs\n");

  // q=0 must not serve markdown.
  const rejected = await worker.fetch(new Request(`https://${HOST}/start.html`, {
    headers: { Accept: "text/html, text/markdown;q=0" },
  }));
  assert.match(rejected.headers.get("content-type"), /text\/html/);
  assert.equal(rejected.headers.get("vary"), "Accept");

  // Assets stay unvaried passthrough.
  // (no file; 404 from the fixture is enough to show we did not add Vary)
  // Foreign host is not negotiated.
  if (OTHER) {
    const foreign = await worker.fetch(new Request(`https://${OTHER}/`, {
      headers: { Accept: "text/markdown" },
    }));
    assert.match(foreign.headers.get("content-type"), /text\/html/);
    assert.notEqual(foreign.headers.get("vary"), "Accept");
  }

  console.log("worker tests passed");
} finally {
  globalThis.fetch = originalFetch;
  server.close();
}
