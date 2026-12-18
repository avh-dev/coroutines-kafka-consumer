# CKC website

The website uses [Zensical](https://zensical.org/docs/). Run these Bash commands
from the repository root on Linux with `flock` (util-linux), Python 3.11.5 or later
and the standard `venv` module. Python 3.12 is the tested version. The website has no dependency
on Gradle, the experiment lab, its credentials or downloaded evidence.

## Local development

```bash
website/website.sh setup
website/website.sh serve
```

Open <http://127.0.0.1:8000/>. Editing `docs/index.md` rebuilds the page and
reloads the browser. The preview also watches publication directories,
schemas and registry templates. A publication validation error appears in
the terminal. The last valid preview stays available until the next edit.
Use `website/website.sh serve --dev-addr 127.0.0.1:8080` to change the port.

Only one website command can run per checkout. A second command exits
immediately with `Website is busy`. Stop the preview with Ctrl+C before
running setup, building, validating or cleaning.

Setup creates `website/.venv/` and installs the pinned dependencies from
`website/requirements.txt`. It needs access to PyPI. If Python lacks
`ensurepip`, setup downloads a pinned pip wheel and checks its SHA-256 before
running it. No system pip, root access or shell activation is needed.
Set `PYTHON` to select an interpreter on first setup. The script compares
installed package versions with every pin before preview, validation or build.
Repeat setup to restore any missing or mismatched packages.

### Preview from another computer

On a trusted network, bind to all IPv4 interfaces and allow the exact origin
you open in the browser. For example, to open `http://optilab:8000/`, run

```bash
website/website.sh serve --dev-addr 0.0.0.0:8000 --external-origin http://optilab:8000
```

Replace `optilab` with the hostname or IP address you use. Without a matching
origin, Zensical can return HTTP 400 or reject the live reload WebSocket.
The preview server has no authentication. Keep it off the public internet.

## Visual review

With `serve` running, open the [component gallery](http://127.0.0.1:8000/preview/)
and the [wide table](http://127.0.0.1:8000/preview/wide/). Substitute your
preview host and port when reviewing remotely. Zensical treats everything
under `docs/preview/` as a draft, including the gallery CSS and script.
These files are excluded from production.

The initial palette follows the browser's color preference. Use the moon or
sun in the header to switch themes. Review the same page in both themes and
at phone width. Check that long code lines and tables scroll independently
and that links, status labels and captions remain readable.

At phone width, use Tab to reach Navigation and Search. Open each with Enter
or Space and press Escape to return focus to its button. With navigation
closed, Tab and Shift+Tab should skip all links in the drawer.

### Styling a page

- Keep prose in the default article column (up to 40rem including padding).
  For technical comparisons, set `layout: wide` in the Markdown front matter.
  Add `hide: [navigation, toc]` when the table needs the full 76rem grid.
- Use Markdown headings, tables, fenced code, notes, warnings and figures.
  See [the gallery source](../docs/preview/index.md) for button, badge and card markup.
- Change shared colors and component rules in [ckc.css](../docs/assets/stylesheets/ckc.css).
  Iris marks actions and links. Mint, amber and coral accompany explicit
  status text. The gallery reads its swatch values from the theme variables.
- Keep template overrides under `website/templates/`. The header and favicon
  use the same [CKC mark](../docs/assets/images/ckc.svg). Preserve the gap
  between the sphere and the outer C. The negative space forms a second C.

The site serves Latin variable WOFF2 fonts locally. The source packages are
[`@fontsource-variable/inter` 5.3.2](https://www.npmjs.com/package/@fontsource-variable/inter/v/5.3.2)
for prose and [`@fontsource-variable/jetbrains-mono` 5.3.1](https://www.npmjs.com/package/@fontsource-variable/jetbrains-mono/v/5.3.1)
for code. Their SIL Open Font Licenses are included in `docs/assets/fonts/`.

## Navigation and URLs

Edit `project.nav` in [zensical.toml](../zensical.toml) to change the header,
mobile menu, section sidebars and footer. Put the section overview first
so the header and footer link to it. Use level-two and level-three headings
for the page contents. Zensical indexes page text and headings for search.
Keep local previews out of search with `search: {exclude: true}` in front matter.

Use lowercase English paths with hyphens between words and a trailing slash
for pages. Link to Markdown source files with relative paths. For links that
other pages rely on, keep heading IDs stable when renaming a heading.

| Source | Public path |
| --- | --- |
| `docs/index.md` | `/` |
| `docs/documentation/index.md` | `/documentation/` |
| `website/registry_templates/index.md.j2` | `/experiments/` |
| `docs/experiments/<id>/analysis.md` | `/experiments/<id>/` |
| `docs/experiments/<id>/report/report.md` | `/experiments/<id>/report/` |

Link to the generated catalog as `experiments/index.md` from `docs/index.md`.
Reserve `/api/` for the generated API reference. Add it to the navigation
when the reference is available.

Set a distinct title and description in each page's front matter. The homepage
uses the project name for social previews. When the domain is ready, set
`project.site_url` for canonical URLs and configure the host to serve
`/404.html` with HTTP status 404 for missing pages.

## Experiment publications

The [publication contract](schemas/README.md) defines the editorial metadata,
run facts, optional materials and identifiers for one published experiment.
See the [example directories](examples/publications/) for both environments.
With `serve`, open the [sample catalog](http://127.0.0.1:8000/preview/experiments/)
to try the filters, analysis pages, reports and checksum downloads. The archive
URLs and measurements are illustrative. This catalog has its own JSON index
at `/preview/experiments.json`. Its pages stay out of site search. Only
`serve` generates these files, so they never enter a production build.

Add one directory per run under `docs/experiments/<publication-id>/`.
Run `website/website.sh validate` from the repository root. The command
checks the metadata, publication identities, dates, target workloads,
article, optional report and local images. Fix errors in the named source
file. For example, `targets[1].workload.phases[1].start_percent` refers to
the second phase of the second target. No manual index or navigation edit
is needed.

The [registry generator](scripts/registry.py) reads only the publication
tree, schemas and [Jinja templates](registry_templates/). It returns a map
of relative paths to generated text or local assets. The
[preparation step](scripts/prepare_docs.py) combines this output with the
other pages under `build/website/docs/` before Zensical runs. Use the Bash
entry point for builds and previews so this step always runs.

The generated [catalog template](registry_templates/index.md.j2) lists
runs by category. Cards, links, checksums and expandable details work without
JavaScript. With JavaScript, the catalog searches titles, summaries, tags and
IDs, filters by environment and tag, and sorts by publication date. The first
matching publication in each category determines category order. Share a
filtered view by copying its URL, for example
`/experiments/?environment=aws&tag=CPU&q=scaling&sort=oldest`.

The JSON index at `/experiments.json` lists all runs by descending publication
date, then ascending publication ID. Its version 1 object contains
`schema_version`, sorted distinct `categories` and `tags`, and `publications`.
Each record combines both metadata files with article and report URLs,
environment and duration labels, target count, per-target load durations
in seconds, related publication IDs and download details. An empty registry
still produces the catalog and an index with three empty arrays.

### Write an experiment analysis

Start `analysis.md` with the study itself. Use level-two Markdown headings for
sections and deeper headings for subsections. The site supplies the title,
summary, key findings, contents, materials, run details and related runs.
The publication URL is based on `publication_id`, so changing the title keeps
the same link.

For a captioned image with an enlarged view, use a linked image inside a
figure. Put two of these figures in `<div class="analysis-figures">` to place
them side by side where space permits. The link opens the original image
when JavaScript is unavailable.

```html
<figure class="analysis-figure">
  <a href="assets/latency.png"><img src="assets/latency.png" alt="P99 latency during the run"></a>
  <figcaption>Latency during the traffic ramp.</figcaption>
</figure>
```

See the [sample analysis](examples/publications/scaling-on-aws-20261210/analysis.md)
for a comparison table, code block and paired figures.

#### Adaptive illustrations

A standalone Markdown image can refer to a logical asset directory with a
trailing slash. Supply alternative text and a quoted caption once.
Keep the declaration on its own line. Adjacent inline text, links or images
cause validation to fail.

```markdown
![Message throughput and replica count](assets/hpa-throughput/ "Throughput during the ramp.")
```

Put any nonempty subset of these variants in that directory.

| Filename stem | Intended presentation |
| --- | --- |
| `desktop-light` | Wide illustration, light theme |
| `desktop-dark` | Wide illustration, dark theme |
| `mobile-light` | Narrow illustration, light theme |
| `mobile-dark` | Narrow illustration, dark theme |
| `light` | Light theme at either width |
| `dark` | Dark theme at either width |

Use one `.png` or `.svg` per stem, with no other files in the logical
directory. The generator validates image contents and dimensions and copies
the referenced variants. An ordinary image path such as `assets/chart.png`
continues to work as before. Use the website setup command to install the
pinned Pillow dependency if updating an existing environment.

The browser selects the mobile variant below 560 CSS pixels of available
figure width. It prefers the exact size and theme, then the generic variant
for that theme, then the other size in the same theme. It repeats that
sequence in the opposite theme when necessary. Only the selected image is
requested. Its dimensions reserve space before loading. Without JavaScript,
the desktop-light selection (including fallbacks) is displayed.

The image follows the active site palette and available width. When the
selected file changes, the viewer returns to its fitted scale and the original
link points to the new variant. Use ordinary blank-separated declarations
inside an HTML grid with Markdown parsing enabled to place two figures
side by side.

```markdown
<div class="analysis-figures" markdown="1">

![Recovery time](assets/recovery-time/ "Recovery after a spike.")

![Peak heap](assets/peak-heap/ "Memory usage during the spike.")

</div>
```

The [synthetic queue capacity analysis](examples/publications/queue-capacity-20261214/analysis.md)
demonstrates four variants, a light/dark pair and a single SVG fallback.
Review it in `/preview/experiments/queue-capacity-20261214/` during `serve`.
The synthetic assets stay out of production.

The same inline viewer enhances images on analysis and report pages. Click
or tap an image to enlarge it around the selected point. The 260 ms transition
is instant when reduced motion is requested. Drag with the mouse, use native touch
scrolling, scrollbars or keyboard navigation inside the zoomed area. Tap the
image again or press Escape to reset. Focus an image and use Enter or Space
to toggle zoom around the image center. The viewer also resets when it leaves the viewport. Open the
original using the browser's context menu or Ctrl/Cmd-click. Existing
Markdown images and figures need no viewer-specific markup. PNG zoom considers
device pixel density, while SVG remains vector.
Use clean Grafana panels for the source images. The viewer provides its own
stationary, theme-aware border and padding outside the scrolling image, with
less padding on narrow screens.

The optional browser regression script can check a production build directly
from its files using an environment with Playwright and Chromium:

```bash
python3 website/tests/browser/test_illustrations.py --site-dir build/website/site
```

### Add a generated technical report

Copy the generated `report.md` and its referenced `assets/` into the
publication's `report/` directory, preserving relative paths. The site
keeps the original source and assets intact. During staging, it replaces the
generator's standalone comparison stylesheet with page-scoped, theme-aware
styles and wraps its HTML tables in scroll regions. It also nests legacy
timeline and measurement-window headings under Results. Markdown headings
provide the report's table of contents. The same template supports older
reports with Markdown headers and newer reports with HTML headers.

`report-model.yaml` stays in the evidence bundle. The website renders the
prepared Markdown and copies referenced images without regenerating the report.

For each available archive the generator writes
`/experiments/<publication-id>/<kind>.sha256`, where `kind` is `evidence` or
`audit`. Each file contains the recorded hash, two spaces and the archive
basename for use with `sha256sum -c`. Download the checksum and archive
into the same directory to verify them. Building the site never downloads
archives or contacts the lab.

After `website/website.sh setup`, run the offline tests with

```bash
website/.venv/bin/python -m unittest discover -s website/tests -v
```

## Production build

For an isolated build or a sparse checkout in CI, include `docs/`, `website/`,
`zensical.toml` and `demo/infra/shared/experiment_report/theme.py` at their
repository-relative paths. The shared Python file supplies the palette for
SVG diagrams in technical reports.

```bash
website/website.sh validate
website/website.sh build
```

Both commands check installed dependencies, run Zensical in strict mode and
require a generated home page. A warning such as a broken Markdown link fails
the command. Use `validate` for a check without replacing the production site.
`build` performs the same checks and places the static files in
`build/website/site/`. If the replacement fails, the script restores the
previous site. Publish only the contents of `build/website/site/`.

To inspect the production files locally, run
`python3 -m http.server 8000 --bind 127.0.0.1 --directory build/website/site`.

`website/website.sh clean` removes only `build/website/`. It preserves the
virtual environment and the generator's cache in the repository root.

## Source layout

| Path | Purpose |
| --- | --- |
| `zensical.toml` | Site configuration, output path and source exclusions |
| `docs/index.md` | Website entry point |
| `docs/images/` | Shared illustrations for pages |
| `website/website.sh` | Bash entry point |
| `website/scripts/` | Build and environment helpers |
| `website/schemas/` | Publication contract and JSON Schemas |
| `website/examples/publications/` | Synthetic publication examples |
| `website/registry_templates/` | Catalog, analysis and report Markdown templates |
| `website/tests/` | Offline website tests |
| `build/website/docs/` | Combined Markdown and assets generated for Zensical |
| `build/website/work/` | Generated preview and validation files |
| `build/website/site/` | Last successful production build |
| `.cache/` | Zensical's local incremental build cache |

Zensical processes staged pages even outside the navigation. Keep
repository-only content in the exclusions in `zensical.toml`. The legacy
`docs/Experiments/` registry stays outside staging. Only generated pages,
referenced assets, the index and checksums from publications are staged.

Keep public styles, scripts and graphics under
`docs/assets/{stylesheets,javascripts,images}/`. Edit the sources in Git.
The next preview or build replaces generated files.
