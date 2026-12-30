"use strict";
/* Woodstock opens Daily Update in a small window. Without this script the link opens the page itself. */
(() => {
  const link = document.getElementById("home-daily");
  const box = document.getElementById("daily-window");
  if (!link || !box || typeof box.showModal !== "function") return;
  let frame, imported = false;

  link.addEventListener("click", event => {
    if (event.button || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    if (!frame) {
      frame = document.createElement("iframe");
      frame.title = "Daily Update";
      frame.src = link.href;
      // Focus goes inside so Ctrl+V reaches the upload form.
      frame.addEventListener("load", () => { if (box.open) frame.contentWindow.focus(); });
      box.append(frame);
    }
    box.showModal();
    frame.contentWindow.focus();
  });
  document.getElementById("daily-window-close").addEventListener("click", () => box.close());
  box.addEventListener("close", () => {
    if (imported) window.location.reload(); // show the new data on the homepage
    else link.focus();
  });
  window.addEventListener("message", event => {
    if (event.origin !== window.location.origin || !frame || event.source !== frame.contentWindow) return;
    const message = event.data && event.data.dailyUpdate;
    if (!message) return;
    if (message.height > 0) frame.style.height = `${message.height}px`;
    if (message.imported) imported = true;
    if (message.close) box.close();
  });
  // A file dropped beside the form must not make the browser leave the page.
  ["dragover", "drop"].forEach(type => window.addEventListener(type, event => { if (box.open) event.preventDefault(); }));
})();
