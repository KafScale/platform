/**
 * Markdown negotiation for kafscale.io (Cloudflare Worker, Free plan).
 *
 * When Accept includes text/markdown, serve the matching /path/index.md
 * (or /index.md for the homepage) from the GitHub Pages origin with
 * Content-Type: text/markdown; charset=utf-8 and Vary: Accept.
 * Otherwise pass the request through.
 *
 * Direct .md requests also get the markdown content type.
 *
 * Deploy: see README.md in this folder. Do not publish this folder on
 * GitHub Pages (_config.yml excludes it).
 */

export const HOP_HEADER = "X-KafScale-MD";

export function wantsMarkdown(accept) {
  if (!accept) return false;
  return accept.toLowerCase().includes("text/markdown");
}

export function markdownPath(pathname) {
  if (!pathname || pathname === "/") return "/index.md";
  if (pathname.endsWith(".md")) return pathname;
  if (pathname.endsWith("/")) return `${pathname}index.md`;
  return `${pathname}/index.md`;
}

export function isPassthroughPath(pathname) {
  if (!pathname) return true;
  const lower = pathname.toLowerCase();
  if (lower.startsWith("/assets/")) return true;
  if (lower.startsWith("/media/")) return true;
  if (lower.startsWith("/badges/")) return true;
  if (lower.startsWith("/cloudflare/")) return true;
  const leaf = lower.split("/").pop() || "";
  if (leaf.includes(".") && !leaf.endsWith(".md") && !leaf.endsWith(".html")) {
    return true;
  }
  return false;
}

export default {
  async fetch(request) {
    if (request.method !== "GET" && request.method !== "HEAD") {
      return fetch(request);
    }

    const url = new URL(request.url);
    if (request.headers.get(HOP_HEADER) === "1" || isPassthroughPath(url.pathname)) {
      return fetch(request);
    }

    if (url.pathname.toLowerCase().endsWith(".md")) {
      const res = await fetch(request);
      return withMarkdownHeaders(res);
    }

    if (!wantsMarkdown(request.headers.get("Accept"))) {
      return fetch(request);
    }

    const mdUrl = new URL(markdownPath(url.pathname), url.origin);
    const mdRequest = new Request(mdUrl, {
      method: "GET",
      headers: { [HOP_HEADER]: "1" },
      redirect: "follow",
    });
    const mdRes = await fetch(mdRequest);
    if (!mdRes.ok) {
      return fetch(request);
    }
    if (request.method === "HEAD") {
      const headed = withMarkdownHeaders(mdRes);
      return new Response(null, { status: headed.status, headers: headed.headers });
    }
    return withMarkdownHeaders(mdRes);
  },
};

function withMarkdownHeaders(res) {
  const headers = new Headers(res.headers);
  headers.set("Content-Type", "text/markdown; charset=utf-8");
  const vary = headers.get("Vary");
  if (!vary) {
    headers.set("Vary", "Accept");
  } else if (!vary.toLowerCase().split(",").map((s) => s.trim()).includes("accept")) {
    headers.set("Vary", `${vary}, Accept`);
  }
  return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
}
