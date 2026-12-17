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
reloads the browser. Use `website/website.sh serve --dev-addr 127.0.0.1:8080`
to change the port.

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
| `docs/experiments.md` | `/experiments/` |

Keep `/experiments/` when the experiment catalog replaces the current overview.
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
These synthetic examples are excluded from the site.

After `website/website.sh setup`, check the schemas and examples offline with

```bash
website/.venv/bin/python -m unittest discover -s website/tests -v
```

## Production build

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
| `website/tests/` | Offline website tests |
| `build/website/work/` | Generated preview and validation files |
| `build/website/site/` | Last successful production build |
| `.cache/` | Zensical's local incremental build cache |

Zensical processes files under `docs/` by default, including pages outside
the navigation. Keep repository-only content in the exclusions in
`zensical.toml`. These currently cover `docs/design/`, the legacy
`docs/Experiments/` registry and the old Micrometer screenshots.

Keep schemas in `website/schemas/` and public styles, scripts and graphics under
`docs/assets/{stylesheets,javascript,images}/` so Zensical watches and copies
them directly. When adding `docs/experiments/index.md`, replace
`docs/experiments.md` in the same change to avoid two sources for one URL.
