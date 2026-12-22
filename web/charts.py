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
    flat = max(1, hi // 50)            # a level that hardly moves still gets three different labels
    if hi - lo < flat:
        lo, hi = max(0, lo - flat // 2), hi + flat // 2 + 1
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
        f'<circle cx="{x(i):.1f}" cy="{y(v):.1f}" r="2.5" fill="{color}"><title>{d:%d %b}: {v:,}</title></circle>'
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
                       f'<title>{r[0]:%d %b}: {r[idx]:,}</title></circle>' for i, r in enumerate(rows))
        lines.append(f'<path d="{pts}" fill="none" stroke="{color}" stroke-width="2.2" stroke-linejoin="round"/>{dots}')
    return Markup(
        f'<svg class="chart" viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">'
        f'{"".join(grid)}{"".join(ticks)}{"".join(lines)}</svg>')


def bar_chart(points, *, width=360, height=150, color="#e0702e", label="", highlight="#f6d58c"):
    """points: list of (date, gain). One bar per day; the best day is lit. Returns SVG Markup."""
    if not points:
        return Markup('<p class="faint">Needs two days of data.</p>')
    pad_l, pad_r, pad_t, pad_b = 58, 8, 10, 26
    w, h = width - pad_l - pad_r, height - pad_t - pad_b
    hi = max(v for _, v in points) or 1
    n = len(points)
    slot = w / n
    bw = max(2.0, min(slot * 0.62, 26))
    best = max(range(n), key=lambda i: points[i][1])
    grid = []
    for k in range(3):
        v = hi * k / 2
        gy = pad_t + h - v / hi * h
        grid.append(f'<line x1="{pad_l}" x2="{pad_l + w}" y1="{gy:.1f}" y2="{gy:.1f}" stroke="#2e2920"/>'
                    f'<text x="{pad_l - 8}" y="{gy + 4:.1f}" text-anchor="end">{escape(lb.fmt(int(v)))}</text>')
    bars, ticks = [], []
    for i, (d, v) in enumerate(points):
        cx = pad_l + slot * (i + .5)
        bh = max(1.5, v / hi * h) if v else 1.5
        fill = highlight if i == best and v else color
        bars.append(f'<rect class="cbar" x="{cx - bw / 2:.1f}" y="{pad_t + h - bh:.1f}" width="{bw:.1f}" '
                    f'height="{bh:.1f}" rx="2" fill="{fill}" style="animation-delay:{min(i * .03, .6):.2f}s">'
                    f'<title>{d:%d %b}: +{v:,}</title></rect>')
    idxs = sorted({0, n - 1, (n - 1) // 2}) if n > 2 else list(range(n))
    for i in idxs:
        ticks.append(f'<text x="{pad_l + slot * (i + .5):.1f}" y="{height - 6}" text-anchor="middle">'
                     f'{points[i][0].strftime("%d %b")}</text>')
    return Markup(f'<svg class="chart" viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">'
                  f'{"".join(grid)}{"".join(ticks)}{"".join(bars)}</svg>')


def duel_bars(a, b, *, width=560, height=170, ca="#f6d58c", cb="#8fbbe6", label=""):
    """a, b: lists of (date, gain) for two players. Paired bars per day on one axis."""
    days = sorted({d for d, _ in a} | {d for d, _ in b})
    if not days:
        return Markup('<p class="faint">Needs two days of data.</p>')
    va, vb = dict(a), dict(b)
    pad_l, pad_r, pad_t, pad_b = 58, 8, 10, 26
    w, h = width - pad_l - pad_r, height - pad_t - pad_b
    hi = max([va.get(d, 0) for d in days] + [vb.get(d, 0) for d in days]) or 1
    n = len(days)
    slot = w / n
    bw = max(2.0, min(slot * 0.34, 16))
    grid = []
    for k in range(3):
        v = hi * k / 2
        gy = pad_t + h - v / hi * h
        grid.append(f'<line x1="{pad_l}" x2="{pad_l + w}" y1="{gy:.1f}" y2="{gy:.1f}" stroke="#2e2920"/>'
                    f'<text x="{pad_l - 8}" y="{gy + 4:.1f}" text-anchor="end">{escape(lb.fmt(int(v)))}</text>')
    bars = []
    for i, d in enumerate(days):
        cx = pad_l + slot * (i + .5)
        for off, vals, color in ((-1, va, ca), (1, vb, cb)):
            v = vals.get(d)
            if v is None:
                continue
            bh = max(1.5, v / hi * h) if v else 1.5
            x0 = cx - bw - 1 if off < 0 else cx + 1
            bars.append(f'<rect class="cbar" x="{x0:.1f}" y="{pad_t + h - bh:.1f}" width="{bw:.1f}" '
                        f'height="{bh:.1f}" rx="2" fill="{color}" style="animation-delay:{min(i * .03, .6):.2f}s">'
                        f'<title>{d:%d %b}: +{v:,}</title></rect>')
    ticks = [f'<text x="{pad_l + slot * (i + .5):.1f}" y="{height - 6}" text-anchor="middle">'
             f'{days[i].strftime("%d %b")}</text>'
             for i in (sorted({0, n - 1, (n - 1) // 2}) if n > 2 else range(n))]
    return Markup(f'<svg class="chart" viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">'
                  f'{"".join(grid)}{"".join(ticks)}{"".join(bars)}</svg>')


def with_phone(make, points, *, width, **kw):
    """The chart at its desktop width, plus a 360-wide copy that phones show instead
    (a wide chart shrunk onto a phone screen leaves its labels unreadable)."""
    return Markup(f'<div class="chart-desk">{make(points, width=width, **kw)}</div>'
                  f'<div class="chart-phone">{make(points, width=360, **kw)}</div>')
