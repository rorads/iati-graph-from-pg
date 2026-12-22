export const $ = (s, r = document) => r.querySelector(s);
/** Build an element. Text always goes in as text nodes: titles and names are other people's data. */
export function el(tag, attrs = {}, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) k.startsWith("on") ? n.addEventListener(k.slice(2), v) : v != null && n.setAttribute(k, v);
  n.append(...kids.flat().filter(k => k != null && k !== false && k !== "")); return n;
}
export const usd = v => { const a = Math.abs(v); return a >= 1e12 ? `$${(v / 1e12).toFixed(1)}tn` : a >= 1e9 ? `$${(v / 1e9).toFixed(a >= 1e11 ? 0 : 1)}bn` : a >= 1e6 ? `$${(v / 1e6).toFixed(a >= 1e8 ? 0 : 1)}m` : `$${Math.round(v).toLocaleString("en-GB")}`; };
export const pct = (v, d) => v == null ? "none" : v <= 0 ? "0%" : v > 0 && v < .1 && d == null ? "<0.1%" : `${v.toFixed(d ?? (v < 10 ? 1 : 0))}%`;
export const dportal = id => `https://d-portal.org/ctrack.html#view=act&aid=${encodeURIComponent(id)}`;
export const calm = matchMedia("(prefers-reduced-motion: reduce)").matches;
