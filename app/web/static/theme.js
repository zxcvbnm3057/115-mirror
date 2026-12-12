(function () {
  var stored = null;
  try { stored = localStorage.getItem("nasb-theme"); } catch (e) {}
  var light = stored ? stored === "light" : window.matchMedia("(prefers-color-scheme: light)").matches;
  document.documentElement.dataset.theme = light ? "light" : "dark";
})();
