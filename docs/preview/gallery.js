// Display the actual theme values, whenever the reader switches palettes.
const samples = document.querySelectorAll(".swatches > div")
for (const sample of samples) sample.append(document.createElement("span"))
function showColors() {
  for (const sample of samples) {
    sample.lastChild.textContent = getComputedStyle(sample).getPropertyValue("--sample").trim().toUpperCase()
  }
}
new MutationObserver(showColors).observe(document.body, { attributeFilter: ["data-md-color-scheme"] })
showColors()
