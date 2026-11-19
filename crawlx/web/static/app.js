// Small helpers shared by the CrawlX pages.
const CX = {
  palette: ["#3554d1", "#e0703a", "#1d8a52", "#a33ea1", "#c99a06", "#1f8fa8", "#c0392b", "#6b5b95",
            "#2e7d32", "#8d6e63", "#5c6bc0", "#00897b", "#d81b60", "#7cb342", "#f4511e", "#546e7a"],
  css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); },
  num(v, d = 0) { return (v ?? 0).toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d }); },
  esc(s) { return String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])); },
  chartDefaults() {
    if (!window.Chart) return;
    Chart.defaults.color = CX.css("--muted");
    Chart.defaults.borderColor = CX.css("--border");
    Chart.defaults.font.family = "system-ui, -apple-system, Segoe UI, Roboto, sans-serif";
    Chart.defaults.animation = false;
    Chart.defaults.maintainAspectRatio = false;
  },
  chart(id, config) {
    const el = document.getElementById(id);
    if (!el || !window.Chart) return null;
    return new Chart(el, config);
  },
};
document.addEventListener("DOMContentLoaded", () => CX.chartDefaults());
