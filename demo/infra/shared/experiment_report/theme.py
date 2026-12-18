from __future__ import annotations

import re


PANEL_BACKGROUND = "#f8fafc"
PANEL_BORDER = "#64748b"
PANEL_RADIUS = 14
PANEL_BORDER_WIDTH = 1.5
PLOT_BACKGROUND = "white"
PLOT_GRID = "#e5e7eb"
TEXT_PRIMARY = "#1f2937"
TEXT_SECONDARY = "#475569"


TOPIC_PALETTE = {
    "order.events.v1": ("#bfdbfe", "#60a5fa", "#1e3a8a"),
    "batch.events.v1": ("#ddd6fe", "#a78bfa", "#4c1d95"),
    "cauldron.events.v1": ("#ccfbf1", "#2dd4bf", "#134e4a"),
}
FALLBACK_TOPIC_PALETTE = ("#fde68a", "#fbbf24", "#78350f")
TOPIC_LINE_COLORS = {
    "order.events.v1": "#2563eb",
    "batch.events.v1": "#7c3aed",
    "cauldron.events.v1": "#0f766e",
}


def topic_palette(topic: object) -> tuple[str, str, str]:
    return TOPIC_PALETTE.get(str(topic), FALLBACK_TOPIC_PALETTE)


def topic_line_color(topic: str) -> str:
    return TOPIC_LINE_COLORS.get(topic, FALLBACK_TOPIC_PALETTE[2])


PALETTE = ["#2563eb", "#7c3aed", "#0891b2", "#059669", "#d97706", "#dc2626", "#4f46e5", "#64748b"]
ACTION_COLORS = {
    "scale": "#4f46e5",
    "sequence": "#7c3aed",
    "delay": "#64748b",
    "delete": "#dc2626",
    "crash": "#dc2626",
    "restart": "#2563eb",
    "degradation": "#d97706",
    "network": "#7c3aed",
    "outage": "#b91c1c",
    "measurement": "#16a34a",
    "diagnostic": "#0891b2",
    "network-counters": "#059669",
    "chaos": "#64748b",
}

PROCESSED_FILL = "#e3f3e8"
ABOVE_SLA_FILL = "#e79494"
PUBLISHED = "#1d4ed8"
PROCESSED = "#047857"
REPLICAS = "#9a4a14"
E2E_TARGET = "#b91c1c"

CHAOS = "#a21caf"
CHAOS_COLORS = {
    "Applied": CHAOS, "Recovered": "#047857", "Failed": "#b91c1c",
    "Unconfirmed": "#64748b",
}


# The original report colors are the light palette. Keep their presentation
# attributes intact so historical reports and non-CSS SVG renderers still work.
# Group dark equivalents by visual purpose and preserve the hue of each series.
DARK_COLORS = {
    # Text, outlines, grid and neutral surfaces.
    "#1f2937": "#e4e8f0", "#374151": "#d4dbe8", "#475569": "#a9b6c8",
    "#4b5563": "#b3bfd0", "#6b7280": "#a3aec0", "#64748b": "#a0aec0",
    "#94a3b8": "#68778d", "#cbd5e1": "#617087", "#e5e7eb": "#343e50",
    "#f8fafc": "#242b39", "#fafafa": "#252b35", "#f3f4f6": "#30394a",
    # Lines, event markers and topic colors.
    "#2563eb": "#75a7ff", "#1d4ed8": "#86b4ff", "#326ce5": "#79a7fd",
    "#1e3a8a": "#a6c5ff", "#60a5fa": "#78b7ff", "#93c5fd": "#648fb8",
    "#4f46e5": "#a5a6ff", "#7c3aed": "#bd9cff", "#8b5cf6": "#b79aff",
    "#a78bfa": "#a68bef", "#4c1d95": "#d1baff", "#a21caf": "#ed93f2",
    "#0891b2": "#55cfe4", "#0284c7": "#6ac9fa", "#2496ed": "#70c0ff",
    "#0f766e": "#5bd5c5", "#134e4a": "#8be2d2", "#2dd4bf": "#53dbc8",
    "#047857": "#54d4a0", "#059669": "#4dd7ad", "#16a34a": "#68d990",
    "#10b981": "#4ed9a6", "#49bda5": "#8be4d0",
    "#9a4a14": "#f2ad78", "#d97706": "#f6b85d", "#f59e0b": "#f5ba56",
    "#fbbf24": "#f4cb70", "#78350f": "#f5c382", "#c2410c": "#ffb17a",
    "#fdba74": "#b88150", "#e6522c": "#ff9b80", "#f46800": "#ffa56b",
    "#ed7100": "#ffad65", "#dc2626": "#ff8585", "#b91c1c": "#ff8b89",
    "#dc382d": "#fa8b83", "#ff4438": "#ff948a", "#231f20": "#d4dbe8",
    "#232f3e": "#8495ae",
    # Tinted areas, infrastructure cards and metric source badges.
    "#bfdbfe": "#304c75", "#dbeafe": "#284364", "#eff6ff": "#243b58",
    "#ddd6fe": "#473967", "#ede9fe": "#38304f", "#ccfbf1": "#244e4b",
    "#e0f2fe": "#254658", "#f0f9ff": "#253b4e", "#dcfce7": "#244c3a",
    "#e3f3e8": "#28513e", "#e79494": "#a94e55", "#fee2e2": "#542e38",
    "#fde68a": "#5a462a", "#fef3c7": "#473b29", "#fff7ed": "#493525",
    "#fffbeb": "#413a2a",
    # Earlier report versions used these extra shades.
    "#1e3a5f": "#abc8ee", "#edf4fc": "#243b58", "#b5c8e3": "#617b9d",
    "#f0f5f9": "#242b39", "#7e22ce": "#bd9cff", "#dbe5f0": "#3b4b60",
    "#e2e8f0": "#344154",
}


def themed_svg(document: str) -> str:
    """Add the shared palette to a generated SVG, preserving its light markup.

    This is also the adapter for saved reports. Only report-renderer documents
    carry the identifying text stylesheet; arbitrary author SVGs are untouched.
    """
    marker = '<style id="ckc-report-color-theme">'
    if marker in document or 'text{font-family:-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;' not in document:
        return document
    rules = [':root { background-color: #1c222d; }']
    for color, dark in DARK_COLORS.items():
        for paint in ("fill", "stroke"):
            # Zero specificity preserves the cascade of the original text styles.
            rules.append(f':where([{paint}="{color}"]:not([data-icon-role] *)) {{{paint}:{dark}}}')
    rules.extend((
        ':where([fill="white"]:not([data-icon-role] *),[fill="#ffffff"]:not([data-icon-role] *)) {fill:#19202b}',
        ':where([stroke="white"]:not([data-icon-role] *)) {stroke:#19202b}',
        # The Kafka mark is monochrome; other embedded service assets keep their brand colors.
        '[data-asset="kafka"] image,[data-asset="apache-kafka"] image {filter:brightness(0) invert(0.9)}',
    ))
    # The renderer also defines paint in text and badge classes. Reproduce
    # those declarations in their original cascade order, without changing fonts.
    for stylesheet in re.findall(r'<style(?:\s[^>]*)?>(.*?)</style>', document, re.DOTALL):
        for selector, declarations in re.findall(r'([^{}]+)\{([^{}]+)\}', stylesheet):
            paints = []
            for name, color in re.findall(r'(?:^|;)\s*(fill|stroke)\s*:\s*(#[0-9a-fA-F]{6})\s*(?=;|$)', declarations):
                if color.lower() in DARK_COLORS:
                    paints.append(f'{name}:{DARK_COLORS[color.lower()]}')
            if paints:
                rules.append(f'{selector.strip()} {{{";".join(paints)}}}')
    stylesheet = '\n'.join((marker, '@media screen and (prefers-color-scheme: dark) {', *rules, '}', '</style>'))
    return document.replace('</svg>', stylesheet + '\n</svg>', 1)
