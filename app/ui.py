"""Serve the bundled operator panel from /docs.

The panel is a single static HTML file (app/docs.html) with inline CSS/JS, so
it renders with no internet access and no third-party assets.
"""
from __future__ import annotations

from pathlib import Path

_TEMPLATE = (Path(__file__).with_name("docs.html")).read_text(encoding="utf-8")


def render_docs(*, site: str, role: str, peer: str | None) -> str:
    label = "旧库 / 控制端" if role == "old" else "新库 / 接收端"
    return (
        _TEMPLATE.replace("{{ site }}", site)
        .replace("{{ role }}", role)
        .replace("{{ role_label }}", label)
        .replace("{{ peer }}", peer or "(未配置)")
    )
