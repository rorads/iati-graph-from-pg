import { $, usd, pct, calm, el } from "./util.js";
const N = 1000, PILES = ["unknown", "nameonly", "offmap", "unjoined", "followed"];
export function gates(A) {
  const root = $("#gates"), cv = $("canvas", root), cx = cv.getContext("2d"), sel = $("#who");
  const tot = k => A.endings[k]?.pct || 0;
  const all = { name: "All of it", usd: A.usd, unknown: tot("nobody") + tot("redacted"), nameonly: tot("nameonly"), offmap: tot("offmap") + tot("internal"), unjoined: tot("unjoined"), followed: tot("followed") };
  const sets = [all, ...A.donors.filter(d => d.usd > 1e9).map(d => ({ name: d.name, usd: d.usd, unknown: (d.nobody || 0) + (d.redacted || 0), nameonly: d.nameonly || 0, offmap: (d.offmap || 0) + (d.internal || 0), unjoined: d.unjoined || 0, followed: d.followed || 0 }))];
  sel.append(...sets.map((s, i) => el("option", { value: i }, i ? s.name : "Everyone")));
  const dots = Array.from({ length: N }, (_, i) => ({ i, x: 0, y: 0, tx: 0, ty: 0, sx: 0, sy: 0, d: 0, pile: "all" }));
  let cur = all, step = 6, raf = 0, W = 0, H = 0, started = false;
  const css = k => getComputedStyle(document.documentElement).getPropertyValue(k).trim();
  // whole-dot shares that add up to exactly N
  const share = s => { const raw = PILES.map(p => Math.max(0, s[p]) / 100 * N), sum = raw.reduce((a, b) => a + b, 0) || 1, f = raw.map(v => v / sum * N), n = f.map(Math.floor); let left = N - n.reduce((a, b) => a + b, 0); f.map((v, i) => [v - n[i], i]).sort((a, b) => b[0] - a[0]).forEach(([, i]) => { if (left-- > 0) n[i]++; }); return n; };
  function layout() {
    const w = $("[data-pile=all]", root).clientWidth; step = w > 420 ? 8 : 6.4; const cols = Math.floor(w / step), n = share(cur);
    $("[data-pile=all]", root).style.height = Math.ceil(N / cols) * step + "px";
    PILES.forEach((p, k) => $(`[data-pile=${p}]`, root).style.height = Math.max(22, Math.ceil(n[k] / cols) * step) + "px");
    const R = root.getBoundingClientRect(), dpr = Math.min(devicePixelRatio || 1, 2); W = R.width; H = root.clientHeight; cv.width = W * dpr; cv.height = H * dpr; cx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const at = (p, j, count) => { const b = $(`[data-pile=${p}]`, root).getBoundingClientRect(), rows = Math.ceil(count / cols); return [b.left - R.left + (j % cols) * step + step / 2, b.top - R.top + (b.height - rows * step) / 2 + Math.floor(j / cols) * step + step / 2]; };
    let i = 0; PILES.forEach((p, k) => { for (let j = 0; j < n[k]; j++, i++) { const d = dots[i]; d.pile = p; [d.tx, d.ty] = at(p, j, n[k]); } });
    for (const d of dots) [d.gx, d.gy] = at("all", d.i, N);
  }
  function paint(t) {
    cx.clearRect(0, 0, W, H); const r = step * .36, ghost = css("--ghost"), col = { unknown: css("--cold"), nameonly: css("--cold"), offmap: css("--cold"), unjoined: css("--fix"), followed: css("--go") };
    const batch = (list, fill, X, Y) => { cx.fillStyle = fill; cx.beginPath(); for (const d of list) { const x = X(d), y = Y(d); cx.moveTo(x + r, y); cx.arc(x, y, r, 0, 7); } cx.fill(); };
    batch(dots, ghost, d => d.gx, d => d.gy);
    for (const p of PILES) batch(dots.filter(d => d.pile === p), col[p], d => d.x, d => d.y);
  }
  function go(fromTop) {
    cancelAnimationFrame(raf); for (const d of dots) { d.sx = fromTop ? d.gx : d.x; d.sy = fromTop ? d.gy : d.y; d.d = fromTop ? PILES.indexOf(d.pile) * 260 + Math.random() * 500 : Math.random() * 250; }
    if (calm) { for (const d of dots) { d.x = d.tx; d.y = d.ty; } return paint(); }
    const t0 = performance.now(), dur = 750;
    const tick = now => { let busy = false; for (const d of dots) { const u = Math.min(1, Math.max(0, (now - t0 - d.d) / dur)), e = 1 - (1 - u) ** 3; d.x = d.sx + (d.tx - d.sx) * e; d.y = d.sy + (d.ty - d.sy) * e; if (u < 1) busy = true; } paint(); if (busy) raf = requestAnimationFrame(tick); };
    raf = requestAnimationFrame(tick);
  }
  function text() {
    $("#g-title").textContent = cur === all ? "All of it" : cur.name; $("#g-total").textContent = usd(cur.usd);
    for (const p of PILES) { const v = $(`[data-pile=${p}]`, root).nextElementSibling; $("b", v).textContent = pct(cur[p]); $("span", v).textContent = usd(cur.usd * cur[p] / 100); }
    const j = cur.unjoined + cur.followed, share = j ? cur.followed / j * 100 : 0;
    $("#g-verdict").textContent = cur === all ? `${pct(cur.followed)} of the money can be followed to the next organisation's own record. Even where that organisation publishes too, it's ${pct(share)}.`
      : j < 1 ? `Almost none of this money goes to organisations that publish IATI data themselves, so there is nothing to join to.` : `${cur.name}: ${pct(cur.followed)} can be followed one step. Of the money paid to organisations that also publish, ${pct(share)} is joined up.`;
  }
  sel.addEventListener("change", () => { cur = sets[+sel.value]; text(); layout(); go(false); });
  let w0 = 0; new ResizeObserver(() => { if (Math.abs(root.clientWidth - w0) < 2) return; w0 = root.clientWidth; layout(); if (started) { for (const d of dots) { d.x = d.tx; d.y = d.ty; } paint(); } }).observe(root);
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => paint());
  text(); layout(); w0 = root.clientWidth; started = true; go(true);
}
