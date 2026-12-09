"""
web/charts.py: small server-rendered SVG line charts (no JavaScript needed).
"""

from markupsafe import Markup, escape

import lb


def line_chart(points, *, width=360, height=150, color="#d9ae5a", label=""):
    """points: list of (date, value). Returns an SVG Markup string."""
    if not points:
        return Markup('<p class="faint">No data yet.</p>')
    pad_l, pad_r, pad_t, pad_b = 58, 8, 10, 26
    w, h = width - pad_l - pad_r, height - pad_t - pad_b
    values = [v for _, v in points]
    lo, hi = min(values), max(values)
    if hi == lo:
        hi = lo + 1
    span = hi - lo
    lo_axis = max(0, lo - span * 0.08)
    hi_axis = hi + span * 0.08
    n = len(points)

    def x(i):
        return pad_l + (w * i / (n - 1) if n > 1 else w / 2)

    def y(v):
        return pad_t + h - (v - lo_axis) / (hi_axis - lo_axis) * h

    path = " ".join(f"{'M' if i == 0 else 'L'}{x(i):.1f},{y(v):.1f}" for i, (_, v) in enumerate(points))
    area = f"{path} L{x(n - 1):.1f},{pad_t + h:.1f} L{x(0):.1f},{pad_t + h:.1f} Z"
    grid = []
    for k in range(3):
        v = lo_axis + (hi_axis - lo_axis) * k / 2
        gy = y(v)
        grid.append(f'<line x1="{pad_l}" x2="{pad_l + w}" y1="{gy:.1f}" y2="{gy:.1f}" stroke="#2e2920"/>'
                    f'<text x="{pad_l - 8}" y="{gy + 4:.1f}" text-anchor="end">{escape(lb.fmt(int(v)))}</text>')
    ticks = []
    idxs = sorted({0, n - 1, (n - 1) // 2}) if n > 2 else list(range(n))
    for i in idxs:
        d = points[i][0]
        anchor = "start" if i == 0 and n > 1 else ("end" if i == n - 1 and n > 1 else "middle")
        ticks.append(f'<text x="{x(i):.1f}" y="{height - 6}" text-anchor="{anchor}">{d.strftime("%d %b")}</text>')
    dots = "".join(
        f'<circle cx="{x(i):.1f}" cy="{y(v):.1f}" r="2.5" fill="{color}"><title>{d.isoformat()}: {v:,}</title></circle>'
        for i, (d, v) in enumerate(points))
    gid = f"g{abs(hash((label, n, hi))) % 10**8}"
    svg = (
        f'<svg class="chart" viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">'
        f'<defs><linearGradient id="{gid}" x1="0" x2="0" y1="0" y2="1">'
        f'<stop offset="0" stop-color="{color}" stop-opacity=".28"/><stop offset="1" stop-color="{color}" stop-opacity="0"/>'
        f'</linearGradient></defs>'
        f'{"".join(grid)}{"".join(ticks)}'
        f'<path d="{area}" fill="url(#{gid})"/>'
        f'<path d="{path}" fill="none" stroke="{color}" stroke-width="2" stroke-linejoin="round"/>{dots}</svg>'
    )
    return Markup(svg)


def duel_chart(rows, *, width=560, height=190, us="#f6d58c", them="#e5675a", label=""):
    """rows: list of (date, ours, theirs). Two lines on one axis, ours gold and theirs red."""
    if not rows:
        return Markup('<p class="faint">No data yet.</p>')
    pad_l, pad_r, pad_t, pad_b = 62, 10, 12, 26
    w, h = width - pad_l - pad_r, height - pad_t - pad_b
    hi = max(max(a, b) for _, a, b in rows) or 1
    hi_axis = hi * 1.08
    n = len(rows)

    def x(i):
        return pad_l + (w * i / (n - 1) if n > 1 else w / 2)

    def y(v):
        return pad_t + h - v / hi_axis * h

    grid = []
    for k in range(3):
        v = hi_axis * k / 2
        grid.append(f'<line x1="{pad_l}" x2="{pad_l + w}" y1="{y(v):.1f}" y2="{y(v):.1f}" stroke="#2e2920"/>'
                    f'<text x="{pad_l - 8}" y="{y(v) + 4:.1f}" text-anchor="end">{escape(lb.fmt(int(v)))}</text>')
    ticks = []
    for i in (sorted({0, n - 1, (n - 1) // 2}) if n > 2 else range(n)):
        anchor = "start" if i == 0 and n > 1 else ("end" if i == n - 1 and n > 1 else "middle")
        ticks.append(f'<text x="{x(i):.1f}" y="{height - 6}" text-anchor="{anchor}">{rows[i][0].strftime("%d %b")}</text>')
    lines = []
    for idx, color in ((2, them), (1, us)):   # ours drawn last, on top
        pts = " ".join(f"{'M' if i == 0 else 'L'}{x(i):.1f},{y(r[idx]):.1f}" for i, r in enumerate(rows))
        dots = "".join(f'<circle cx="{x(i):.1f}" cy="{y(r[idx]):.1f}" r="2.8" fill="{color}">'
                       f'<title>{r[0].isoformat()}: {r[idx]:,}</title></circle>' for i, r in enumerate(rows))
        lines.append(f'<path d="{pts}" fill="none" stroke="{color}" stroke-width="2.2" stroke-linejoin="round"/>{dots}')
    return Markup(
        f'<svg class="chart" viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">'
        f'{"".join(grid)}{"".join(ticks)}{"".join(lines)}</svg>')
