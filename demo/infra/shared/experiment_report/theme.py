from __future__ import annotations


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
