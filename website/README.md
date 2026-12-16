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
| `build/website/work/` | Generated preview and validation files |
| `build/website/site/` | Last successful production build |
| `.cache/` | Zensical's local incremental build cache |

Zensical processes files under `docs/` by default, including pages outside
the navigation. Keep repository-only content in the exclusions in
`zensical.toml`. These currently cover `docs/design/`, the legacy
`docs/Experiments/` registry and the old Micrometer screenshots.

As the site grows, put theme overrides in `website/templates/`, schemas in
`website/schemas/` and public styles, scripts and graphics under
`docs/assets/{stylesheets,javascript,images}/` so Zensical watches and copies
them directly. Reserve `docs/experiments/` for publication sources.
