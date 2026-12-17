(() => {
  const root = document.querySelector(".ckc-registry");
  const filters = root.querySelector(".registry-filters");
  if (!filters) return;

  const fields = [...filters.querySelectorAll("input, select")];
  const query = filters.querySelector("[name=q]");
  const reset = root.querySelector(".registry-results button");
  const count = root.querySelector(".registry-results [role=status]");
  const empty = root.querySelector(".registry-empty");
  const list = root.querySelector(".registry-groups");
  const groups = [...list.children].map(section => {
    const grid = section.querySelector(".run-grid");
    const runs = [...grid.children].map(card => {
      const tags = [...card.querySelectorAll(".run-tags span")].map(tag => tag.textContent);
      const text = [...card.querySelectorAll("h3, p, [data-identifier] code")].map(node => node.textContent);
      return {
        card, tags,
        search: [...text, ...tags].join(" ").toLowerCase(),
        date: card.querySelector("time").dateTime,
        id: card.querySelector("h3").id,
      };
    });
    return {section, grid, runs};
  });

  function render() {
    const {q, environment, tag, sort} = Object.fromEntries(fields.map(f => [f.name, f.value]));
    const words = q.toLowerCase().trim().split(/\s+/);
    const direction = sort === "oldest" ? 1 : -1;
    const compare = (a, b) => a.date === b.date
      ? (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)
      : direction * (a.date < b.date ? -1 : 1);

    // Keep categories together. Their first visible run determines category order.
    let total = 0;
    const visible = [];
    for (const {section, grid, runs} of groups) {
      const matches = [];
      for (const run of runs) {
        run.card.hidden = !!(
          (environment && run.card.dataset.environment !== environment) ||
          (tag && !run.tags.includes(tag)) ||
          !words.every(word => run.search.includes(word))
        );
        if (!run.card.hidden) matches.push(run);
      }
      section.hidden = !matches.length;
      if (section.hidden) continue;
      matches.sort(compare);
      for (const run of matches) grid.append(run.card);
      section.querySelector("h2 span").textContent = matches.length;
      visible.push({section, first: matches[0]});
      total += matches.length;
    }
    visible.sort((a, b) => compare(a.first, b.first));
    for (const group of visible) list.append(group.section);
    count.textContent = total + (total === 1 ? " publication" : " publications");
    reset.hidden = !fields.some(field => field.value);
    empty.hidden = total !== 0;
  }

  function restore() {
    const params = new URLSearchParams(location.search);
    for (const field of fields) {
      field.value = params.get(field.name) || "";
      if (field.selectedIndex === -1) field.selectedIndex = 0;
    }
    render();
  }

  function update(replace) {
    const url = new URL(location.href);
    for (const {name, value} of fields) {
      if (value) url.searchParams.set(name, value);
      else url.searchParams.delete(name);
    }
    if (replace) history.replaceState(history.state, "", url);
    else history.pushState(null, "", url);
    render();
  }

  query.addEventListener("input", () => update(true));
  filters.addEventListener("change", event => {
    if (event.target !== query) update(false);
  });
  reset.addEventListener("click", () => {
    for (const field of fields) field.value = "";
    update(false);
    query.focus();
  });
  window.addEventListener("popstate", restore);
  window.addEventListener("pageshow", restore);
  restore();
  filters.hidden = false;

  async function copy(value) {
    if (navigator.clipboard) {
      await navigator.clipboard.writeText(value);
      return;
    }
    // Clipboard API is unavailable on plain HTTP previews over the LAN.
    const input = document.createElement("textarea");
    const previous = document.activeElement;
    input.style.cssText = "position:fixed;top:0;opacity:0";
    input.value = value;
    document.body.append(input);
    try {
      input.select();
      if (!document.execCommand("copy")) throw new Error("Copy failed");
    } finally {
      input.remove();
      previous.focus({preventScroll: true});
    }
  }

  const notice = root.querySelector(".registry-notice");
  let timer;
  for (const button of root.querySelectorAll(".run-copy")) {
    button.hidden = false;
    button.addEventListener("click", async () => {
      try {
        await copy(button.dataset.copy);
        notice.textContent = "Copied to clipboard";
      } catch {
        notice.textContent = "Copy failed. Select the value in Technical details.";
      }
      clearTimeout(timer);
      timer = setTimeout(() => { notice.textContent = ""; }, 2500);
    });
  }
})();
