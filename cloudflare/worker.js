/**
 * Markdown negotiation for kafscale.io (Cloudflare Worker, Free plan).
 *
 * When Accept prefers text/markdown (see wantsMarkdown), serve the
 * matching /path/index.md (or /index.md for the homepage) from the
 * GitHub Pages origin with Content-Type: text/markdown; charset=utf-8.
 * Both the markdown and HTML representations of a negotiable URL get
 * Vary: Accept, including HTML fallbacks when the markdown copy is
 * missing. Direct .md requests also get the markdown content type.
 *
 * Deploy: see README.md in this folder. Do not publish this folder on
 * GitHub Pages (_config.yml excludes it). Route must be kafscale.io/*,
 * not *.kafscale.io/*.
 */

export const HOP_HEADER = "X-KafScale-MD";
export const HOSTS = new Set([
  "kafscale.io",
]);

export function parseAccept(accept) {
  if (accept == null) return [];
  const text = String(accept).trim();
  if (!text) return [];
  const ranges = [];
  for (const raw of splitCommaList(text)) {
    const segs = raw.split(";").map((s) => s.trim()).filter(Boolean);
    if (!segs.length) continue;
    const slash = segs[0].indexOf("/");
    if (slash === -1) continue;
    const type = segs[0].slice(0, slash).trim().toLowerCase();
    const subtype = segs[0].slice(slash + 1).trim().toLowerCase();
    if (!type || !subtype) continue;
    let q = 1;
    const params = {};
    for (const p of segs.slice(1)) {
      const eq = p.indexOf("=");
      if (eq === -1) continue;
      const key = p.slice(0, eq).trim().toLowerCase();
      let value = p.slice(eq + 1).trim();
      if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) {
        value = value.slice(1, -1);
      }
      if (key === "q") {
        const n = Number(value);
        q = Number.isFinite(n) ? Math.min(1, Math.max(0, n)) : 0;
      } else {
        params[key] = value;
      }
    }
    ranges.push({ type, subtype, q, params });
  }
  return ranges;
}

function splitCommaList(text) {
  const parts = [];
  let current = "";
  let quoted = false;
  for (const ch of text) {
    if (ch === '"') quoted = !quoted;
    if (ch === "," && !quoted) {
      if (current.trim()) parts.push(current.trim());
      current = "";
    } else {
      current += ch;
    }
  }
  if (current.trim()) parts.push(current.trim());
  return parts;
}

// Specificity: 3 = type/subtype, 2 = type/*, 1 = */*. A more specific
// range with q=0 rejects the type even if a wildcard would allow it.
export function qualityFor(type, subtype, ranges) {
  let best = null;
  for (const range of ranges) {
    let spec = 0;
    if (range.type === type && range.subtype === subtype) spec = 3;
    else if (range.type === type && range.subtype === "*") spec = 2;
    else if (range.type === "*" && range.subtype === "*") spec = 1;
    else continue;
    if (!best || spec > best.spec) best = { q: range.q, spec };
  }
  if (!best) return { q: 0, spec: 0 };
  return best;
}

export function wantsMarkdown(accept) {
  if (accept == null || !String(accept).trim()) return false;
  const ranges = parseAccept(accept);
  if (!ranges.length) return false;
  const markdown = qualityFor("text", "markdown", ranges);
  const html = qualityFor("text", "html", ranges);
  if (markdown.q === 0) return false;
  // A bare */* (curl, generic clients) should not flip the site to markdown.
  // text/markdown or text/* still counts.
  if (markdown.spec < 2) return false;
  return markdown.q >= html.q;
}

export function markdownPath(pathname) {
  if (!pathname || pathname === "/") return "/index.md";
  if (pathname.endsWith(".md")) return pathname;
  if (pathname.toLowerCase().endsWith(".html")) {
    return pathname.replace(/\.html$/i, ".md");
  }
  if (pathname.endsWith("/")) return `${pathname}index.md`;
  return `${pathname}/index.md`;
}

export function isPassthroughPath(pathname) {
  if (!pathname) return true;
  const lower = pathname.toLowerCase();
  if (
    lower.startsWith("/assets/") ||
    lower.startsWith("/media/") ||
    lower.startsWith("/fonts/") ||
    lower.startsWith("/badges/") ||
    lower.startsWith("/cloudflare/")
  ) {
    return true;
  }
  const leaf = lower.split("/").pop() || "";
  if (leaf.includes(".") && !leaf.endsWith(".md") && !leaf.endsWith(".html")) {
    return true;
  }
  return false;
}

export function mergeVaryAccept(headers) {
  const next = new Headers(headers);
  const vary = next.get("Vary");
  if (!vary) {
    next.set("Vary", "Accept");
  } else if (!vary.toLowerCase().split(",").map((s) => s.trim()).includes("accept")) {
    next.set("Vary", `${vary}, Accept`);
  }
  return next;
}

export function withVaryAccept(res) {
  return new Response(res.body, {
    status: res.status,
    statusText: res.statusText,
    headers: mergeVaryAccept(res.headers),
  });
}

export function withMarkdownHeaders(res) {
  const headers = mergeVaryAccept(res.headers);
  headers.set("Content-Type", "text/markdown; charset=utf-8");
  return new Response(res.body, {
    status: res.status,
    statusText: res.statusText,
    headers,
  });
}

function hostAllowed(hostname) {
  return HOSTS.size === 0 || HOSTS.has(hostname);
}

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (!hostAllowed(url.hostname)) {
      return fetch(request);
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      return fetch(request);
    }
    if (request.headers.get(HOP_HEADER) === "1" || isPassthroughPath(url.pathname)) {
      return fetch(request);
    }
    if (url.pathname.toLowerCase().endsWith(".md")) {
      const res = await fetch(request);
      return withMarkdownHeaders(res);
    }
    if (!wantsMarkdown(request.headers.get("Accept"))) {
      const res = await fetch(request);
      return withVaryAccept(res);
    }
    const mdUrl = new URL(markdownPath(url.pathname), url.origin);
    const mdRequest = new Request(mdUrl, {
      method: "GET",
      headers: { [HOP_HEADER]: "1" },
      redirect: "follow",
    });
    const mdRes = await fetch(mdRequest);
    if (!mdRes.ok) {
      const res = await fetch(request);
      return withVaryAccept(res);
    }
    if (request.method === "HEAD") {
      const headed = withMarkdownHeaders(mdRes);
      return new Response(null, { status: headed.status, headers: headed.headers });
    }
    return withMarkdownHeaders(mdRes);
  },
};
