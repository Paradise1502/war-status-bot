/* "Copy for Discord" on a player page: draws the stats in the button's data-card as a picture
   (plain canvas, 1200 x 630) and puts it on the clipboard. Discord shows it at about half size,
   so no text here goes below 26px. The numbers come ready to print from insights._discord_card. */
(function () {
  var W = 1200, H = 630, FONT = '"Mona Sans", system-ui, sans-serif';
  var INK = "#0b0907", LINE = "rgba(217,174,90,.22)", LINE_HI = "rgba(217,174,90,.55)",
      GOLD = "#d9ae5a", GOLD_HI = "#f6d58c", TEXT = "#f1e9d8", MUTED = "#c3b8a2";
  /* Troop types: colour (checked for colour-blind viewers) and icon, on a 24 x 24 grid */
  var TROOPS = {
    infantry: ["#c58a1c", "M12 2 L20 5 V12 C20 17 16 20 12 22 C8 20 4 17 4 12 V5 Z"],
    cavalry: ["#c94a3a", "M7.5 21 H4.5 C1.5 12 5 3 12 3 C19 3 22.5 12 19.5 21 H16.5 C18 13 17 7 12 7 C7 7 6 13 7.5 21 Z"],
    archer: ["#3f9d6a", "M5 2 C20 5 20 19 5 22 L4 20.6 C15.5 17.5 15.5 6.5 4 3.4 Z M1 11 H18 V8 L23.5 12 L18 16 V13 H1 Z"],
    magic: ["#5b8fe0", "M12 1 C13 9 15 11 23 12 C15 13 13 15 12 23 C11 15 9 13 1 12 C9 11 11 9 12 1 Z"]
  };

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
  function fade(g, y, h, from, to) {
    var l = g.createLinearGradient(0, y, 0, y + h); l.addColorStop(0, from); l.addColorStop(1, to); return l;
  }
  function panel(g, x, y, w, h) {
    var c = 14, r = x + w, b = y + h;
    g.beginPath();
    [[x + c, y], [r - c, y], [r, y + c], [r, b - c], [r - c, b], [x + c, b], [x, b - c], [x, y + c]].forEach(function (p) { g.lineTo(p[0], p[1]); });
    g.closePath(); g.fillStyle = "rgba(20,16,11,.82)"; g.fill(); g.lineWidth = 2; g.strokeStyle = LINE; g.stroke();
  }
  /* A gold block for the top 10, gold text below that, like on the page. x is the right edge with fromRight. */
  function rank(g, n, x, y, size, fromRight) {
    if (!n) return;
    var o = { size: size, weight: 650, wide: 1, color: GOLD_HI }, pad = n <= 10 ? size * .36 : 0;
    g.font = "650 expanded " + size + "px " + FONT;
    var w = g.measureText("#" + n).width + 2 * pad;
    if (fromRight) x -= w;
    if (pad) { g.fillStyle = fade(g, y - size, size * 1.32, GOLD_HI, GOLD); g.fillRect(x, y - size, w, size * 1.32); o.color = INK; }
    text(g, "#" + n, x + pad, y, o);
  }

  function draw(g, p, backdrop, crest) {
    var bh = W * backdrop.height / backdrop.width;
    g.drawImage(backdrop, 0, (H - bh) * .2, W, bh);
    g.fillStyle = fade(g, 0, H, "rgba(11,9,7,.43)", "rgba(11,9,7,.96)"); g.fillRect(0, 0, W, H);

    text(g, p.name, 48, 88, { size: 54, weight: 650, wide: 1, max: 760 });
    text(g, p.sub, 48, 130, { size: 28, color: MUTED });
    var left = W - 88 - text(g, location.host, W - 48, 87, { size: 26, weight: 550, color: GOLD_HI, align: "right" });
    g.save(); g.beginPath(); g.arc(left, 78, 26, 0, 7); g.lineWidth = 4; g.strokeStyle = LINE_HI; g.stroke();
    g.clip(); g.drawImage(crest, left - 26, 52, 52, 52); g.restore();

    text(g, p.merits.value, 42, 280, { size: 128, weight: 750, wide: 1, color: fade(g, 185, 100, GOLD_HI, GOLD), max: 490 });
    rank(g, p.merits.rank, 68 + text(g, "merits", 48, 336, { size: 36, weight: 600 }), 336, 36);
    p.boxes.forEach(function (b, i) {
      var x = 560 + (i % 2) * 302, y = i > 1 ? 258 : 156;
      panel(g, x, y, 290, 94);
      text(g, b.label, x + 20, y + 36, { size: 26, color: MUTED });
      rank(g, b.rank, x + 272, y + 37, 27, true);
      text(g, b.value, x + 20, y + 78, { size: 38, weight: 650, wide: 1 });
    });

    /* One bar, cut into the troop types. A tiny part still gets 10px, so it can be seen. */
    var parts = p.troops.filter(function (t) { return t.share > 0; }), room = W - 96 - 6 * (parts.length - 1), at = 48;
    var widths = parts.map(function (t) { return Math.max(10, t.share / 100 * room); });
    var scale = room / widths.reduce(function (a, b) { return a + b; }, 0);
    if (!parts.length) { g.fillStyle = LINE; g.fillRect(48, 378, W - 96, 40); }
    parts.forEach(function (t, i) { g.fillStyle = TROOPS[t.key][0]; g.fillRect(at, 378, widths[i] * scale, 40); at += widths[i] * scale + 6; });

    p.troops.forEach(function (t, i) {
      var x = 48 + i * 282, look = TROOPS[t.key];
      g.save(); g.translate(x, 451); g.scale(34 / 24, 34 / 24); g.fillStyle = look[0]; g.fill(new Path2D(look[1])); g.restore();
      var w = text(g, t.name, x + 46, 479, { size: 30, weight: 600 });
      if (t.share > 0) text(g, t.share < 1 ? "<1%" : Math.round(t.share) + "%", x + 58 + w, 479, { size: 28, color: MUTED });
      text(g, t.value, x, 542, { size: 50, weight: 650, wide: 1, max: 262 });
      rank(g, t.rank, x, 592, 32);
    });
  }

  function picture(p) {
    var fonts = ["500", "600", "650 expanded", "750 expanded"].map(function (f) { return document.fonts.load(f + ' 40px "Mona Sans"'); });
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
