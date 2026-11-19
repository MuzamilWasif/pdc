// CrawlX front-end helpers (no framework).
(function () {
  // Apply the saved theme before first paint.
  try { const t = localStorage.getItem("crawlx-theme"); if (t) document.documentElement.dataset.theme = t; } catch (e) {}
})();

const CX = {
  palette: ["#6366f1", "#f59e0b", "#10b981", "#ec4899", "#06b6d4", "#ef4444", "#8b5cf6", "#84cc16",
            "#f97316", "#14b8a6", "#3b82f6", "#e11d48", "#a3a3a3", "#0ea5e9", "#d946ef", "#22c55e"],
  css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); },
  num(v, d = 0) { return (v ?? 0).toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d }); },
  esc(s) { return String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])); },
  hostColor(host) {
    let h = 0; for (const ch of String(host)) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
    return CX.palette[h % CX.palette.length];
  },
  isDark() {
    const t = document.documentElement.dataset.theme;
    return t ? t === "dark" : window.matchMedia("(prefers-color-scheme: dark)").matches;
  },
  chartDefaults() {
    if (!window.Chart) return;
    Chart.defaults.color = CX.css("--muted");
    Chart.defaults.borderColor = CX.css("--border");
    Chart.defaults.font.family = CX.css("--font") || "system-ui";
    Chart.defaults.animation = false;
    Chart.defaults.maintainAspectRatio = false;
    Chart.defaults.plugins.legend.labels.usePointStyle = true;
    Chart.defaults.plugins.legend.labels.boxWidth = 8;
    Chart.defaults.elements.line.borderWidth = 2.2;
    Chart.defaults.elements.line.tension = 0.25;
    Chart.defaults.elements.bar.borderRadius = 5;
  },
  chart(id, config) {
    const el = document.getElementById(id);
    if (!el || !window.Chart) return null;
    return new Chart(el, config);
  },
  toggleTheme() {
    const next = CX.isDark() ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem("crawlx-theme", next); } catch (e) {}
    location.reload();   // charts read colours at creation time
  },
  countUp(root = document) {
    root.querySelectorAll("[data-count]").forEach(el => {
      const target = parseFloat(el.dataset.count) || 0, dec = parseInt(el.dataset.dec || "0", 10);
      const suffix = el.dataset.suffix || "", t0 = performance.now(), dur = 900;
      const step = now => {
        const k = Math.min(1, (now - t0) / dur), e = 1 - Math.pow(1 - k, 3);
        el.textContent = CX.num(target * e, dec) + suffix;
        if (k < 1) requestAnimationFrame(step);
      };
      requestAnimationFrame(step);
    });
  },
  // Search-as-you-type suggestions.
  autocomplete(input) {
    if (!input) return;
    const box = document.createElement("div");
    box.className = "ac";
    input.parentElement.appendChild(box);
    let items = [], sel = -1, timer = null, last = "";
    const close = () => { box.classList.remove("open"); sel = -1; };
    const draw = () => {
      box.innerHTML = items.map((it, i) => it.type === "page"
        ? `<a href="/pages/${it.id}" class="${i === sel ? "sel" : ""}"><span class="k">page</span>${CX.esc(it.text)}<span class="h">${CX.esc(it.host)}</span></a>`
        : `<a href="/search?q=${encodeURIComponent(it.text)}" class="${i === sel ? "sel" : ""}"><span class="k">search</span><b>${CX.esc(it.text)}</b></a>`).join("");
      box.classList.toggle("open", items.length > 0);
    };
    input.setAttribute("autocomplete", "off");
    input.addEventListener("input", () => {
      clearTimeout(timer);
      const q = input.value.trim();
      if (q.length < 2) { items = []; close(); return; }
      timer = setTimeout(async () => {
        if (q === last) return; last = q;
        try { items = await (await fetch("/api/suggest?q=" + encodeURIComponent(q))).json(); } catch (e) { items = []; }
        sel = -1; draw();
      }, 120);
    });
    input.addEventListener("keydown", e => {
      if (!box.classList.contains("open")) return;
      if (e.key === "ArrowDown") { sel = Math.min(items.length - 1, sel + 1); draw(); e.preventDefault(); }
      else if (e.key === "ArrowUp") { sel = Math.max(-1, sel - 1); draw(); e.preventDefault(); }
      else if (e.key === "Enter" && sel >= 0) { e.preventDefault(); box.querySelectorAll("a")[sel].click(); }
      else if (e.key === "Escape") close();
    });
    input.addEventListener("blur", () => setTimeout(close, 150));
  },
  // Animated "web of pages" background for the hero.
  heroNet(canvas) {
    if (!canvas || window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    const ctx = canvas.getContext("2d");
    let w, h, pts = [];
    const resize = () => {
      const r = canvas.getBoundingClientRect(), dpr = window.devicePixelRatio || 1;
      w = r.width; h = r.height; canvas.width = w * dpr; canvas.height = h * dpr; ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      const n = Math.round(Math.min(70, w * h / 9000));
      pts = Array.from({ length: n }, () => ({ x: Math.random() * w, y: Math.random() * h, vx: (Math.random() - .5) * .35, vy: (Math.random() - .5) * .35 }));
    };
    resize(); window.addEventListener("resize", resize);
    const tick = () => {
      ctx.clearRect(0, 0, w, h);
      for (const p of pts) { p.x += p.vx; p.y += p.vy; if (p.x < 0 || p.x > w) p.vx *= -1; if (p.y < 0 || p.y > h) p.vy *= -1; }
      for (let i = 0; i < pts.length; i++) for (let j = i + 1; j < pts.length; j++) {
        const a = pts[i], b = pts[j], d = Math.hypot(a.x - b.x, a.y - b.y);
        if (d < 120) { ctx.strokeStyle = `rgba(255,255,255,${(1 - d / 120) * .35})`; ctx.beginPath(); ctx.moveTo(a.x, a.y); ctx.lineTo(b.x, b.y); ctx.stroke(); }
      }
      ctx.fillStyle = "rgba(255,255,255,.8)";
      for (const p of pts) { ctx.beginPath(); ctx.arc(p.x, p.y, 1.8, 0, 6.3); ctx.fill(); }
      requestAnimationFrame(tick);
    };
    tick();
  },
};

document.addEventListener("DOMContentLoaded", () => {
  CX.chartDefaults();
  CX.countUp();
  document.querySelectorAll("[data-autocomplete]").forEach(CX.autocomplete);
  const tb = document.getElementById("theme-btn");
  if (tb) tb.addEventListener("click", CX.toggleTheme);
});
