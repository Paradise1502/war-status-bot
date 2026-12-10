/* NVR Stats: all page scripts. Kept in one file so the Content-Security-Policy
   can refuse every inline script. */
/* Embers rising behind every page. Off under reduced motion, paused in hidden tabs. */
(function () {
  var c = document.getElementById("embers");
  if (!c || !c.getContext || matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  var ctx = c.getContext("2d"), w, h, dpr = Math.min(devicePixelRatio || 1, 2), sparks = [], raf;
  function size() { w = c.width = innerWidth * dpr; h = c.height = innerHeight * dpr; c.style.width = innerWidth + "px"; c.style.height = innerHeight + "px"; }
  function spawn(anywhere) {
    return { x: Math.random() * w, y: anywhere ? Math.random() * h : h + 10 * dpr,
             r: (Math.random() * 1.6 + .5) * dpr, vy: (Math.random() * .45 + .15) * dpr,
             sway: Math.random() * 6.28, life: Math.random() * .6 + .4 };
  }
  function frame() {
    ctx.clearRect(0, 0, w, h);
    ctx.globalCompositeOperation = "lighter";
    for (var i = 0; i < sparks.length; i++) {
      var s = sparks[i];
      s.y -= s.vy; s.sway += .012; s.x += Math.sin(s.sway) * .25 * dpr;
      if (s.y < -10) { sparks[i] = spawn(false); continue; }
      var fade = Math.min(1, s.y / h * 1.6) * s.life;
      var g = ctx.createRadialGradient(s.x, s.y, 0, s.x, s.y, s.r * 4);
      g.addColorStop(0, "rgba(255,190,110," + (.85 * fade) + ")");
      g.addColorStop(.35, "rgba(240,122,44," + (.35 * fade) + ")");
      g.addColorStop(1, "rgba(240,122,44,0)");
      ctx.fillStyle = g; ctx.beginPath(); ctx.arc(s.x, s.y, s.r * 4, 0, 6.29); ctx.fill();
    }
    raf = requestAnimationFrame(frame);
  }
  size(); for (var i = 0; i < 46; i++) sparks.push(spawn(true));
  addEventListener("resize", size);
  document.addEventListener("visibilitychange", function () {
    cancelAnimationFrame(raf);
    if (!document.hidden) raf = requestAnimationFrame(frame);
  });
  raf = requestAnimationFrame(frame);
})();
/* The crest video stands still for people who turn off animations */
if (matchMedia("(prefers-reduced-motion: reduce)").matches)
  document.querySelectorAll("video.crest").forEach(function (v) { v.removeAttribute("autoplay"); v.pause(); });
/* Big numbers count up once on load */
(function () {
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  document.querySelectorAll("[data-count]").forEach(function (el) {
    var m = el.textContent.trim().match(/^([+-]?\$?)([\d,]*\.?\d+)(.*)$/);
    if (!m) return;
    var raw = m[2], target = parseFloat(raw.replace(/,/g, "")), dec = (raw.split(".")[1] || "").length,
        comma = raw.indexOf(",") >= 0, t0 = null;
    function show(v) {
      var s = comma ? v.toLocaleString("en-US", { minimumFractionDigits: dec, maximumFractionDigits: dec }) : v.toFixed(dec);
      el.textContent = m[1] + s + m[3];
    }
    function step(t) {
      if (t0 === null) t0 = t;
      var p = Math.min(1, (t - t0) / 900);
      show(target * (1 - Math.pow(1 - p, 3)));
      if (p < 1) requestAnimationFrame(step); else el.textContent = m[0];
    }
    show(0); requestAnimationFrame(step);
  });
})();
/* Player search: type a name or lord ID, pick a result. data-search="go" opens the
   player page; data-search="add" adds the ID to the field named in data-target. */
/* Phones: the tabs and the board list are sideways strips; bring the current one into view. */
function showCurrent(root) {
  root.querySelectorAll(".topbar-inner, .boards, .seg").forEach(function (strip) {
    var on = strip.querySelector("[aria-current]");
    if (!on || strip.scrollWidth <= strip.clientWidth) return;
    var s = strip.getBoundingClientRect(), r = on.getBoundingClientRect();
    strip.scrollLeft += r.left - s.left - (s.width - r.width) / 2;
  });
}
showCurrent(document);
function initSearch(root) { root.querySelectorAll("[data-search]").forEach(function (box) {
  var input = box.querySelector("input"), list = box.querySelector(".search-results"), timer, items = [], pos = -1;
  var season = input.dataset.season || new URLSearchParams(location.search).get("season") || "";
  function pick(it) {
    if (box.dataset.search === "set") {
      var target = document.querySelector(box.dataset.target);
      target.value = it.lord_id; input.value = it.name || ""; close();
      if (target.form) target.form.submit();
    } else if (box.dataset.search === "add") {
      var field = document.querySelector(box.dataset.target), ids = field.value.split(/[\s,;]+/).filter(Boolean);
      if (ids.indexOf(it.lord_id) < 0) ids.push(it.lord_id);
      field.value = ids.join(", "); input.value = ""; close(); field.dispatchEvent(new Event("change"));
    } else {
      location.href = "/player/" + it.lord_id + (season ? "?season=" + encodeURIComponent(season) : "");
    }
  }
  function close() { list.hidden = true; pos = -1; }
  function draw() {
    list.innerHTML = "";
    items.forEach(function (it, i) {
      var li = document.createElement("li"); li.setAttribute("role", "option");
      if (i === pos) li.className = "on";
      var tag = it.alliance ? "<span class=\"tag\"></span>" : "";
      li.innerHTML = tag + "<b></b><small></small>";
      if (it.alliance) li.querySelector(".tag").textContent = it.alliance;
      li.querySelector("b").textContent = it.name;
      li.querySelector("small").textContent = it.lord_id + (it.server ? " · " + it.server : "");
      li.addEventListener("mousedown", function (e) { e.preventDefault(); pick(it); });
      list.appendChild(li);
    });
    if (!items.length && input.value.trim().length >= 2) {
      var li = document.createElement("li"); li.className = "none"; li.textContent = "No player found"; list.appendChild(li);
    }
    list.hidden = input.value.trim().length < 2;
  }
  input.addEventListener("input", function () {
    clearTimeout(timer);
    var q = input.value.trim();
    if (q.length < 2) { items = []; close(); return; }
    timer = setTimeout(function () {
      fetch("/api/search?q=" + encodeURIComponent(q) + "&season=" + encodeURIComponent(season))
        .then(function (r) { return r.ok ? r.json() : []; })
        .then(function (res) { if (input.value.trim() === q) { items = res; pos = res.length ? 0 : -1; draw(); } });
    }, 180);
  });
  input.addEventListener("keydown", function (e) {
    if (e.key === "ArrowDown" && items.length) { pos = (pos + 1) % items.length; draw(); e.preventDefault(); }
    else if (e.key === "ArrowUp" && items.length) { pos = (pos - 1 + items.length) % items.length; draw(); e.preventDefault(); }
    else if (e.key === "Enter") {
      e.preventDefault();
      if (pos >= 0 && items[pos]) pick(items[pos]);
      else if (/^\d{4,12}$/.test(input.value.trim())) pick({ lord_id: input.value.trim() });
    } else if (e.key === "Escape") { close(); }
  });
  input.addEventListener("blur", function () { setTimeout(close, 120); });
  input.addEventListener("focus", function () { if (items.length) draw(); });
}); }
initSearch(document);
/* Filter forms apply as soon as a choice changes: no Show button to press.
   Custom dates wait until a From date is picked; typed text waits for its button. */
document.querySelectorAll("form[data-live]").forEach(function (f) {
  f.addEventListener("change", function (e) {
    var t = e.target;
    if (t.tagName === "TEXTAREA" || t.type === "text" || t.type === "search") return;
    if (t.matches("[data-window]") && t.value === "custom") return;
    if (t.type === "date" && !(f.querySelector("[name=from]") || {}).value) return;
    document.body.classList.add("loading");
    f.submit();
  });
});
window.addEventListener("pageshow", function () { document.body.classList.remove("loading"); });
/* "Copy for Discord": put a button's data-copy text on the clipboard */
document.addEventListener("click", function (e) {
  var b = e.target.closest && e.target.closest("[data-copy]");
  if (b) {
    var done = function () { var t = b.textContent; b.textContent = "Copied"; setTimeout(function () { b.textContent = t; }, 1500); };
    if (navigator.clipboard) navigator.clipboard.writeText(b.dataset.copy).then(done);
  }
});
/* Season pickers that apply right away */
document.querySelectorAll("[data-autosubmit]").forEach(function (s) {
  s.addEventListener("change", function () { s.form.submit(); });
});
/* Saved groups live in this browser (localStorage), one list per person's browser. */
function initGroups() {
  var KEY = "nvr-progress-groups", bar = document.querySelector("[data-groups]");
  if (!bar) return;
  var listEl = bar.querySelector("[data-group-list]"), empty = bar.querySelector("[data-group-empty]");
  function load() { try { return JSON.parse(localStorage.getItem(KEY)) || []; } catch (e) { return []; } }
  function save(g) { localStorage.setItem(KEY, JSON.stringify(g)); draw(); }
  function draw() {
    var groups = load(); listEl.innerHTML = ""; empty.hidden = groups.length > 0;
    groups.forEach(function (g, i) {
      var chip = document.createElement("span"); chip.className = "gchip";
      var a = document.createElement("a"); a.setAttribute("data-prefetch", ""); a.textContent = g.name + " (" + g.ids.length + ")";
      var params = new URLSearchParams(location.search); params.set("ids", g.ids.join(",")); params.delete("format");
      a.href = "/progress?" + params.toString();
      var x = document.createElement("button"); x.type = "button"; x.textContent = "×"; x.title = "Delete " + g.name;
      x.setAttribute("aria-label", "Delete group " + g.name);
      x.addEventListener("click", function () { var all = load(); all.splice(i, 1); save(all); });
      chip.appendChild(a); chip.appendChild(x); listEl.appendChild(chip);
    });
  }
  var btn = bar.querySelector("[data-save-group]");
  if (btn) btn.addEventListener("click", function () {
    var name = (window.prompt("Name for this group (e.g. Officers, Rally squad):") || "").trim();
    if (!name) return;
    var ids = btn.dataset.ids.split(",").filter(Boolean), all = load().filter(function (g) { return g.name !== name; });
    all.push({ name: name.slice(0, 30), ids: ids }); save(all);
  });
  draw();
}
initGroups();
/* Show the date fields only for "Custom dates" */
document.querySelectorAll("[data-window]").forEach(function (sel) {
  sel.addEventListener("change", function () {
    document.querySelectorAll("[data-custom]").forEach(function (el) { el.hidden = sel.value !== "custom"; });
  });
});
/* Forms that ask before they submit (data-confirm="question") */
document.querySelectorAll("form[data-confirm]").forEach(function (f) {
  f.addEventListener("submit", function (e) { if (!confirm(f.dataset.confirm)) e.preventDefault(); });
});
/* Leaderboards, Zones, Sun vs Moon and Progress switch in place: picking a board or a filter fetches the new page and
   swaps only the [data-swap] area, so the page does not reload, the entrance animations
   do not replay and the embers keep going. Hovering a board starts loading it early. */
(function () {
  var area = document.querySelector("[data-swap]");
  if (!area || !window.fetch || !window.DOMParser || !history.pushState) return;
  var pages = {}, order = [], seq = 0;
  function get(url) {
    if (!pages[url]) {
      pages[url] = fetch(url, { credentials: "same-origin", headers: { "X-Requested-With": "swap" } })
        .then(function (r) {
          if (!r.ok || r.redirected) throw new Error("status " + r.status);
          return r.text();
        });
      pages[url].catch(function () { delete pages[url]; });
      order.push(url);
      if (order.length > 40) delete pages[order.shift()];
    }
    return pages[url];
  }
  function go(url, push) {
    var mine = ++seq;
    document.body.classList.add("loading");
    get(url).then(function (html) {
      if (mine !== seq) return;
      var doc = new DOMParser().parseFromString(html, "text/html"), next = doc.querySelector("[data-swap]");
      if (!next) throw new Error("no swap area");
      next.querySelectorAll("[data-enter]").forEach(function (el) { el.removeAttribute("data-enter"); });
      area.innerHTML = next.innerHTML;
      initSearch(area); initGroups(); showCurrent(area);
      document.title = doc.title;
      if (push) history.pushState({ swap: true }, "", url);
      document.body.classList.remove("loading");
    }).catch(function () { location.href = url; });
  }
  function formUrl(f) {
    var params = new URLSearchParams();
    new FormData(f).forEach(function (v, k) { if (v !== "") params.append(k, v); });
    return (f.getAttribute("action") || location.pathname) + "?" + params.toString();
  }
  area.addEventListener("click", function (e) {
    var a = e.target.closest("a[data-prefetch]");
    if (!a || e.ctrlKey || e.metaKey || e.shiftKey || e.button !== 0) return;
    e.preventDefault();
    go(a.href, true);
  });
  ["mouseover", "focusin"].forEach(function (type) {
    area.addEventListener(type, function (e) {
      var a = e.target.closest && e.target.closest("a[data-prefetch]");
      if (a && !a.matches("[aria-current]")) get(a.href);
    });
  });
  /* Filters: the live-form handler above is bound to the first form only, so the
     swapped-in form is handled here (capture runs first and stops the full submit). */
  area.addEventListener("change", function (e) {
    var t = e.target, f = t.form;
    if (!f || !f.matches("[data-live]")) return;
    e.stopPropagation();
    if (t.matches("[data-window]")) {
      area.querySelectorAll("[data-custom]").forEach(function (el) { el.hidden = t.value !== "custom"; });
      if (t.value === "custom") return;
    }
    if (t.tagName === "TEXTAREA" || t.type === "text" || t.type === "search") return;
    if (t.type === "date" && !(f.querySelector("[name=from]") || {}).value) return;
    go(formUrl(f), true);
  }, true);
  area.addEventListener("submit", function (e) {
    var f = e.target;
    if (!f.matches("[data-live]")) return;
    e.preventDefault();
    go(formUrl(f), true);
  });
  history.replaceState({ swap: true }, "", location.href);
  addEventListener("popstate", function (e) { if (e.state && e.state.swap) go(location.href, false); });
})();
