/* "Copy for Discord" on a player page: draws the stats in the button's data-card as a picture
   (plain canvas, 1200 x 630) and puts it on the clipboard. Discord shows it at about half size,
   so no text here goes below 26px. */
(function () {
  var W = 1200, H = 630, FONT = '"Mona Sans", system-ui, sans-serif';
  var INK = "#0b0907", LINE = "rgba(217,174,90,.22)", LINE_HI = "rgba(217,174,90,.55)",
      GOLD = "#d9ae5a", GOLD_HI = "#f6d58c", TEXT = "#f1e9d8", MUTED = "#c3b8a2", GOOD = "#8fcf82", MOON = "#8fbbe6";

  function image(src) {
    return new Promise(function (ok, fail) { var i = new Image(); i.onload = function () { ok(i); }; i.onerror = fail; i.src = src; });
  }
  /* o: size, weight, wide (the site's wide headline cut), color, align, max (shrinks to fit). Returns the width. */
  function text(g, s, x, y, o) {
    var size = o.size;
    function font() { g.font = (o.weight || 500) + (o.wide ? " expanded " : " ") + size + "px " + FONT; }
    font();
    while (o.max && size > 18 && g.measureText(s).width > o.max) { size--; font(); }
    g.fillStyle = o.color || TEXT; g.textAlign = o.align || "left";
    g.fillText(s, x, y, o.max);
    return g.measureText(s).width;
  }
  function shape(g, points) {
    g.beginPath(); points.forEach(function (p) { g.lineTo(p[0], p[1]); }); g.closePath();
  }
  function fade(g, y, h, from, to) {
    var l = g.createLinearGradient(0, y, 0, y + h); l.addColorStop(0, from); l.addColorStop(1, to); return l;
  }
  function panel(g, x, y, w, h, line) {
    var c = 14, r = x + w, b = y + h;
    shape(g, [[x + c, y], [r - c, y], [r, y + c], [r, b - c], [r - c, b], [x + c, b], [x, b - c], [x, y + c]]);
    g.fillStyle = "rgba(20,16,11,.82)"; g.fill(); g.lineWidth = 2; g.strokeStyle = line; g.stroke();
  }
  function shield(g, x, y, w, h, tag, moon) {
    [0, 5].forEach(function (i) {
      var l = x + i, t = y + i, sw = w - 2 * i, sh = h - 2 * i;
      shape(g, [[l + sw / 2, t], [l + sw, t + sh * .14], [l + sw, t + sh * .64], [l + sw / 2, t + sh], [l, t + sh * .64], [l, t + sh * .14]]);
      g.fillStyle = i ? "#1c160f" : moon ? fade(g, y, h, "#cfe5ff", "#4f7fb0") : fade(g, y, h, GOLD_HI, "#9b7432"); g.fill();
    });
    text(g, tag, x + w / 2, y + h * .55, { size: 44, weight: 650, wide: 1, color: moon ? MOON : GOLD_HI, align: "center", max: w * .8 });
  }
  /* A gold block for the top 10, gold text below that, like on the page */
  function rank(g, n, right, y) {
    var s = "#" + n, o = { size: 32, weight: 650, wide: 1, color: GOLD_HI, align: "right" };
    if (n <= 10) {
      g.font = "650 expanded 32px " + FONT;
      var w = g.measureText(s).width + 24;
      g.fillStyle = fade(g, y - 32, 42, GOLD_HI, GOLD); g.fillRect(right - w, y - 32, w, 42);
      o.color = INK; right -= 12;
    }
    text(g, s, right, y, o);
  }

  function draw(g, p, backdrop, crest) {
    var bh = W * backdrop.height / backdrop.width;
    g.drawImage(backdrop, 0, (H - bh) * .2, W, bh);
    g.fillStyle = fade(g, 0, H, "rgba(11,9,7,.25)", "rgba(11,9,7,.8)"); g.fillRect(0, 0, W, H);

    panel(g, 32, 32, 368, H - 64, LINE_HI);
    shield(g, 128, 62, 176, 202, p.tag, p.team === "Moon");
    text(g, p.name, 216, 332, { size: 44, weight: 650, wide: 1, align: "center", max: 320 });
    text(g, p.server + (p.team ? " · Team " + p.team : ""), 216, 374, { size: 26, color: MUTED, align: "center", max: 320 });
    g.fillStyle = LINE; g.fillRect(72, 408, 288, 2);
    text(g, p.power, 216, 484, { size: 60, weight: 700, wide: 1, color: GOLD_HI, align: "center", max: 320 });
    text(g, "highest power", 216, 524, { size: 26, color: MUTED, align: "center" });
    text(g, p.power_now + " now", 216, 564, { size: 26, align: "center" });

    p.stats.forEach(function (s, i) {
      var x = 424 + (i % 2) * 378, y = 32 + (i > 1 ? 258 : 0);
      panel(g, x, y, 366, 246, LINE);
      text(g, s.label, x + 28, y + 56, { size: 28, color: MUTED });
      if (s.rank) rank(g, s.rank, x + 340, y + 58);
      text(g, s.value, x + 28, y + 148, { size: 66, weight: 650, wide: 1, max: 310 });
      if (s.week) {
        var w = text(g, "+" + s.week, x + 28, y + 206, { size: 28, weight: 600, color: GOOD });
        text(g, "last 7 days", x + 40 + w, y + 206, { size: 26, color: MUTED });
      }
    });

    text(g, p.season + " · " + p.date, 428, 592, { size: 28, weight: 600 });
    var left = W - 36 - text(g, location.host, W - 36, 592, { size: 26, weight: 550, color: GOLD_HI, align: "right" }) - 40;
    g.beginPath(); g.arc(left, 583, 26, 0, 7); g.lineWidth = 4; g.strokeStyle = LINE_HI; g.stroke();
    g.clip(); g.drawImage(crest, left - 26, 557, 52, 52);
  }

  function picture(p) {
    var fonts = ["500", "600", "650 expanded", "700 expanded"].map(function (f) { return document.fonts.load(f + ' 40px "Mona Sans"'); });
    return Promise.all([image("/static/backdrop.jpg"), image("/static/crest-still.jpg"), Promise.allSettled(fonts)]).then(function (a) {
      var c = document.createElement("canvas"); c.width = W; c.height = H;
      draw(c.getContext("2d"), p, a[0], a[1]);
      return new Promise(function (ok, fail) { c.toBlob(function (b) { b ? ok(b) : fail(); }, "image/png"); });
    });
  }

  document.addEventListener("click", function (e) {
    var b = e.target.closest && e.target.closest("[data-card]");
    if (!b || b.disabled) return;
    var label = b.textContent, p = JSON.parse(b.dataset.card), png = picture(p);
    function done(t) { b.textContent = t; setTimeout(function () { b.textContent = label; b.disabled = false; }, 1800); }
    b.disabled = true;
    /* The promise goes in as it is: Safari only allows copying when write() runs right inside the click. */
    var copied;
    try { copied = navigator.clipboard.write([new ClipboardItem({ "image/png": png })]); } catch (err) { copied = Promise.reject(err); }
    copied.then(function () { done("Copied"); }, function () {
      /* No picture clipboard here (some in-app browsers): save the file instead */
      return png.then(function (blob) {
        var a = document.createElement("a"); a.href = URL.createObjectURL(blob); a.download = "nvr-stats-" + p.id + ".png"; a.click();
        setTimeout(function () { URL.revokeObjectURL(a.href); }, 10000);
        done("Saved as picture");
      });
    }).catch(function () { done("Didn't work"); });
  });
})();
