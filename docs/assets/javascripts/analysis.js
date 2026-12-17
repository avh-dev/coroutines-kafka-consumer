(() => {
  const article = document.querySelector(".ckc-analysis");
  const dialog = document.querySelector(".analysis-image-dialog");
  if (typeof dialog?.showModal !== "function") return;

  const image = dialog.querySelector("img");
  const caption = dialog.querySelector("figcaption");
  const original = dialog.querySelector(".analysis-original");
  const scroll = dialog.querySelector(".analysis-image-scroll");
  for (const link of article.querySelectorAll(".analysis-figure a[href]")) {
    const thumbnail = link.querySelector("img");
    if (!thumbnail) continue;
    link.setAttribute("aria-haspopup", "dialog");
    link.addEventListener("click", event => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      image.src = link.href;
      image.alt = thumbnail.alt;
      original.href = link.href;
      caption.textContent = link.closest("figure").querySelector("figcaption")?.textContent.trim() || "";
      dialog.showModal();
      scroll.scrollTo(0, 0);
      event.preventDefault();
    });
  }
  dialog.addEventListener("click", event => {
    if (event.target === dialog) dialog.close();
  });
  dialog.addEventListener("close", () => image.removeAttribute("src"));
})();
