(function () {
  var sites = { "kafscale.io": 1, "www.kafscale.io": 1 };
  var links = document.querySelectorAll("a[href]");
  for (var i = 0; i < links.length; i++) {
    var a = links[i];
    var href = a.getAttribute("href");
    if (!href) continue;
    var trimmed = href.trim();
    var lower = trimmed.toLowerCase();
    if (!trimmed || lower.charAt(0) === "#" || lower.indexOf("mailto:") === 0 || lower.indexOf("tel:") === 0) continue;
    var url;
    try {
      url = new URL(trimmed, window.location.href);
    } catch (e) {
      continue;
    }
    if (url.protocol !== "http:" && url.protocol !== "https:") continue;
    if (sites[url.hostname] || url.hostname === window.location.hostname) continue;
    a.setAttribute("target", "_blank");
    var rel = (a.getAttribute("rel") || "").split(/\s+/).filter(Boolean);
    if (rel.indexOf("noopener") === -1) rel.push("noopener");
    if (rel.indexOf("noreferrer") === -1) rel.push("noreferrer");
    a.setAttribute("rel", rel.join(" "));
  }
})();
