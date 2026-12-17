// Keep Zensical's drawer toggle and search dialog as the source of state.
(() => {
  const menu = document.querySelector(".ckc-menu");
  const drawer = document.getElementById("__drawer");
  const sidebar = document.querySelector(".md-sidebar--primary");
  const mobile = matchMedia("(max-width: 76.234375em)");

  document.querySelector(".ckc-search").addEventListener("click", () => {
    document.querySelector(".md-search__button").click();
  });

  function syncDrawer() {
    const open = mobile.matches && drawer.checked;
    menu.setAttribute("aria-expanded", String(open));
    sidebar.inert = mobile.matches && !open;
    if (open) sidebar.querySelector("a.md-nav__link").focus();
  }

  menu.addEventListener("click", () => drawer.click());
  drawer.addEventListener("change", syncDrawer);
  mobile.addEventListener("change", () => {
    if (drawer.checked) drawer.click();
    syncDrawer();
  });
  syncDrawer();

  // Close the overlay when Tab leaves the navigation in either direction.
  document.addEventListener("focusin", (event) => {
    if (drawer.checked && !sidebar.contains(event.target)) drawer.click();
  });
  sidebar.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && drawer.checked) {
      drawer.click();
      menu.focus();
    }
  });
})();
