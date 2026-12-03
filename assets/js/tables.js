(function () {
  var tables = document.querySelectorAll(".doc-content table");
  for (var i = 0; i < tables.length; i++) {
    var table = tables[i];
    var parent = table.parentElement;
    if (!parent || (parent.className && parent.className.split(/\s+/).indexOf("table-wrap") !== -1)) continue;
    var wrap = document.createElement("div");
    wrap.className = "table-wrap";
    parent.insertBefore(wrap, table);
    wrap.appendChild(table);
  }
})();
