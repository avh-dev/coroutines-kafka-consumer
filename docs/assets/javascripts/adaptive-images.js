(() => {
  const figures = [...document.querySelectorAll(".adaptive-illustration")].map(figure => ({
    figure,
    image: figure.querySelector("img[data-adaptive-image]"),
    link: figure.querySelector(".adaptive-render"),
    choices: JSON.parse(figure.dataset.variants),
    current: null,
  }));
  if (!figures.length) return;

  // Match the corresponding container query in illustrations.css.
  const mobileWidth = 560;
  const systemDark = matchMedia("(prefers-color-scheme: dark)");
  const entries = new Map(figures.map(entry => [entry.figure, entry]));

  function theme() {
    const scheme = document.body.dataset.mdColorScheme;
    return scheme ? (scheme === "slate" ? "dark" : "light") : (systemDark.matches ? "dark" : "light");
  }

  function select(entry) {
    const {figure, image, link, choices} = entry;
    const width = figure.getBoundingClientRect().width;
    if (!width) return; // Hidden tabs and details are observed when opened.
    const size = width < mobileWidth ? "mobile" : "desktop";
    const selected = choices[`${size}-${theme()}`];
    if (entry.current === selected.src) return;

    // A variant may have a different aspect ratio or chart geometry. Reset
    // the viewer before changing sources, and reserve the new ratio before
    // requesting the image.
    image.dispatchEvent(new Event("illustration:sourcechange"));
    entry.current = selected.src;
    image.width = selected.width;
    image.height = selected.height;
    image.style.setProperty("--adaptive-ratio", `${selected.width}/${selected.height}`);
    link.href = selected.src;
    image.dataset.variant = selected.src;
    image.src = selected.src;
  }

  const resize = new ResizeObserver(changes => {
    for (const change of changes) select(entries.get(change.target));
  });
  const updateTheme = () => figures.forEach(select);
  new MutationObserver(updateTheme).observe(document.body, {
    attributes: true, attributeFilter: ["data-md-color-scheme"],
  });
  systemDark.addEventListener("change", updateTheme);
  for (const entry of figures) resize.observe(entry.figure);
  updateTheme();
})();
