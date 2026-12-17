"""Adapt generated report Markdown for the website without editing its source."""

import re


# The report generator emits its standalone stylesheet on a single line.
# The website styles the same report classes with theme colors.
_STYLESHEET = re.compile(r"<style>table\.comparison\{[^\n]*</style>[ \t]*")
_TABLE = re.compile(r'(?m)^<table\b[^>]*>.*?</table>[ \t]*$', re.DOTALL)
_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})(.*)")


def prepare_report(body: str, *, evidence_url: str | None = None) -> str:
    """Adapt standalone styles, wide tables and the legacy report-model link."""
    output = []
    prose = []
    fence = ""

    def flush_prose() -> None:
        text = "\n".join(prose)
        output.extend(_TABLE.sub(
            lambda match: '<div class="report-table-scroll" role="region" '
                          'aria-label="Scrollable report table" tabindex="0">\n'
                          + match[0] + '\n</div>', text
        ).split("\n"))
        prose.clear()

    for line in body.split("\n"):
        match = _FENCE.fullmatch(line)
        if fence:
            output.append(line)
            if match and match[1].startswith(fence) and not match[2].strip():
                fence = ""
        elif match:
            flush_prose()
            fence = match[1]
            output.append(line)
        elif _STYLESHEET.fullmatch(line):
            prose.append("")
        elif line.rstrip() == "[Report model](report-model.yaml)":
            if evidence_url:
                prose.append(f"`report-model.yaml` is available in the [Evidence Bundle]({evidence_url}).")
            else:
                prose.append("`report-model.yaml` is unavailable because this run has no Evidence Bundle.")
        else:
            prose.append(line)
    flush_prose()
    return "\n".join(output)
