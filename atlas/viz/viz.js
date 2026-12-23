// Zoomable dots: 1,000 dots for all of IATI, then one dot per activity that joins up with another organisation's.
// #zoom (whole, then by publisher) · #network · #rings · #all (every view, morphing between them)
const $ = s => document.querySelector(s), mode = location.hash.slice(1) || "all";
const el = (t, a = {}, ...k) => { const n = document.createElement(t); for (const [q, v] of Object.entries(a)) q.startsWith("on") ? n.addEventListener(q.slice(2), v) : v != null && n.setAttribute(q, v); n.append(...k.flat().filter(x => x != null && x !== false && x !== "")); return n; };
const num = v => v.toLocaleString("en-GB"), money = m => m >= 1000 ? `$${(m / 1000).toFixed(1)}bn` : m >= 1 ? `$${Math.round(m)}m` : m > 0 ? "under $1m" : "";
const D = await (await fetch("data/core.json")).json(); let T = null; const text = fetch("data/text.json").then(r => r.json()).then(t => T = t);
const bin = (s, A) => { const b = atob(s), u = new Uint8Array(b.length); for (let i = 0; i < b.length; i++) u[i] = b.charCodeAt(i); return new A(u.buffer); };
const N = D.n, org = bin(D.org, Uint16Array), isM = bin(D.model, Uint8Array), hop = bin(D.hop, Uint8Array), LA = bin(D.links.a, Uint16Array), LB = bin(D.links.b, Uint16Array), LK = bin(D.links.k, Uint8Array);
const LAY = {}; for (const [k, [s, u]] of Object.entries(D.pos)) { const q = bin(s, Int16Array), p = new Float32Array(N * 2); let mx = 0, my = 0; for (let i = 0; i < N * 2; i++) p[i] = q[i] * u; for (let i = 0; i < N; i++) { mx = Math.max(mx, Math.abs(p[2 * i])); my = Math.max(my, Math.abs(p[2 * i + 1])); } LAY[k] = { p, mx: mx + 1, my: my + 1 }; } LAY.rings.mx = LAY.rings.my = D.bands[D.bands.length - 1][1];
const adj = Array.from({ length: N }, () => []); { let q = 0; for (let i = 0; i < LA.length; i++) { const p = LK[i] === 2 ? D.links.p[q++] : 0; adj[LA[i]].push([LB[i], 1, i, p]); adj[LB[i]].push([LA[i], -1, i, p]); } }
const deg = adj.map(a => a.length);
const cv = $("canvas"), cx = cv.getContext("2d"), stage = $("#stage"), calm = matchMedia("(prefers-reduced-motion: reduce)").matches;
let W = 0, H = 0, view = null, cam = { x: 0, y: 0, k: 1 }, home = { x: 0, y: 0, k: 1 }, sel = -1, trail = null, pick = -1, unit = "activities", useML = true, C = {}, raf = 0, busy = false;
const shown = i => useML || !isM[i], linkOn = i => useML || LK[i] !== 2;
const colours = () => { const s = getComputedStyle(document.documentElement); for (const k of ["bg", "fg", "muted", "go", "fix", "g1", "g2", "rule", "panel"]) C[k] = s.getPropertyValue("--" + k).trim(); };

// ---- the 1,000 dots
const share = parts => { const n = parts.slice(0, -1).map(p => Math.round(p * 1000)); return [...n, 1000 - n.reduce((a, b) => a + b, 0)]; }; // whatever is left over is grey
function gridCounts() { const t = D.total, a = unit === "money" ? [D.followed_pct / 100, D.model_pct / 100, 0] : [D.states.declared / t, D.states.model / t, D.inhouse / t]; return share([...a, 1 - a.reduce((x, y) => x + y, 0)]); }
let grid = [];
function layGrid() {
  const n = gridCounts(), pad = 22, bot = 74, w = W - 2 * pad, h = H - pad - bot, cols = Math.max(10, Math.round(Math.sqrt(1000 * w / h))), rows = Math.ceil(1000 / cols), s = Math.min(w / cols, h / rows), ox = (W - s * cols) / 2, oy = pad + (h - s * rows) / 2;
  const cells = Array.from({ length: 1000 }, (_, i) => ({ x: ox + (i % cols + .5) * s, y: oy + (Math.floor(i / cols) + .5) * s })), mx = ox + s * cols / 2, my = oy + s * rows / 2;
  // coloured dots sit together in the middle, so zooming in has somewhere to go
  cells.sort((a, b) => (Math.hypot(a.x - mx, a.y - my) - Math.hypot(b.x - mx, b.y - my)) || a.x - b.x); let i = 0; n.forEach((m, k) => { for (let j = 0; j < m; j++) { cells[i].k = k; i++; } }); grid = cells; grid.s = s; grid.n = n;
}
const parent = () => { const g = grid.filter(d => d.k === 0), m = grid.filter(d => d.k === 1); let a = 0, b = 0; return i => isM[i] ? m[b++ % m.length] : g[a++ % g.length]; };

// ---- drawing
const sx = x => (x - cam.x) * cam.k + W / 2, sy = y => (y - cam.y) * cam.k + H / 2 + offY(); const offY = () => 0;
function dots(list, col, r, X, Y) { cx.fillStyle = col; if (r < 1.5) { const d = Math.max(1.5, 2 * r); for (const i of list) { const x = X(i), y = Y(i); if (x > -9 && y > -9 && x < W + 9 && y < H + 9) cx.fillRect(x - d / 2, y - d / 2, d, d); } return; } cx.beginPath(); for (const i of list) { const x = X(i), y = Y(i); if (x < -r || y < -r || x > W + r || y > H + r) continue; cx.moveTo(x + r, y); cx.arc(x, y, r, 0, 6.2832); } cx.fill(); }
const GO = [], FX = []; for (let i = 0; i < N; i++) (isM[i] ? FX : GO).push(i);
const isl = (() => { // label each big island by its best-connected publisher
  const id = new Int32Array(N).fill(-1), out = []; for (let i = 0; i < N; i++) if (id[i] < 0) { const st = [i], m = []; id[i] = out.length; while (st.length) { const v = st.pop(); m.push(v); for (const [w] of adj[v]) if (id[w] < 0) { id[w] = out.length; st.push(w); } } out.push(m); }
  const p = LAY.network.p; return out.filter(m => m.length > 24).sort((a, b) => b.length - a.length).slice(0, 60).map(m => { const c = {}; let x = 0, y = 0; for (const v of m) { c[org[v]] = (c[org[v]] || 0) + deg[v]; x += p[2 * v]; y += p[2 * v + 1]; } const o = +Object.entries(c).sort((a, b) => b[1] - a[1])[0][0]; return { x: x / m.length, y: y / m.length, r: Math.sqrt(m.length), t: D.orgs[o][0], n: m.length }; }); })();
function label(t, x, y, size, boxes, strong) {
  cx.font = `${strong ? 650 : 560} ${size}px system-ui,sans-serif`; const words = t.length > 34 ? t.slice(0, 32) + "…" : t, lines = []; let cur = ""; for (const w of words.split(" ")) { if ((cur + " " + w).trim().length > 16 && cur) { lines.push(cur); cur = w; } else cur = (cur + " " + w).trim(); } lines.push(cur);
  const w = Math.max(...lines.map(l => cx.measureText(l).width)), h = lines.length * size * 1.15; if (x < 0 || y < 0 || x > W || y > H) return false; x = Math.max(w / 2 + 6, Math.min(W - w / 2 - 6, x)); const b = [x - w / 2 - 3, y - h / 2 - 2, x + w / 2 + 3, y + h / 2 + 2]; if (boxes.some(q => b[0] < q[2] && b[2] > q[0] && b[1] < q[3] && b[3] > q[1])) return false; boxes.push(b);
  cx.textAlign = "center"; cx.textBaseline = "middle"; cx.lineJoin = "round"; cx.lineWidth = 4; cx.strokeStyle = C.bg; cx.fillStyle = C.fg; lines.forEach((l, i) => { const yy = y - h / 2 + size * 1.15 * (i + .5); cx.strokeText(l, x, yy); cx.fillText(l, x, yy); }); return true;
}
function stroke(ids, col, w, al, p) { cx.globalAlpha = al; cx.strokeStyle = col; cx.lineWidth = w; cx.beginPath(); for (const i of ids) { const a = LA[i], b = LB[i], x1 = sx(p[2 * a]), y1 = sy(p[2 * a + 1]), x2 = sx(p[2 * b]), y2 = sy(p[2 * b + 1]); if (Math.max(x1, x2) < 0 || Math.min(x1, x2) > W || Math.max(y1, y2) < 0 || Math.min(y1, y2) > H) continue; cx.moveTo(x1, y1); cx.lineTo(x2, y2); } cx.stroke(); cx.globalAlpha = 1; }
const byK = [[], [], []]; for (let i = 0; i < LA.length; i++) byK[LK[i]].push(i);
function draw() {
  cx.clearRect(0, 0, W, H);
  if (view === "grid") { const cols = [C.go, C.fix, C.g1, C.g2]; for (let k = 3; k >= 0; k--) { cx.fillStyle = cols[k]; cx.beginPath(); for (const d of grid) if (d.k === k) { cx.moveTo(d.x + grid.s * .37, d.y); cx.arc(d.x, d.y, grid.s * .37, 0, 6.2832); } cx.fill(); } return; }
  const p = LAY[view].p, X = i => sx(p[2 * i]), Y = i => sy(p[2 * i + 1]), r = Math.min(13, cam.k * (view === "network" ? .34 : .43)), boxes = [], dim = trail || pick >= 0, big = W > 560;
  if (view === "rings") { cx.strokeStyle = C.rule; cx.lineWidth = 1; for (const [a] of D.bands.slice(1)) { cx.beginPath(); cx.arc(sx(0), sy(0), (a - 1.6) * cam.k, 0, 6.2832); cx.stroke(); } }
  if (view === "network") { stroke(byK[0], C.muted, 1, dim ? .08 : .3, p); stroke(byK[1], C.go, Math.max(.6, Math.min(2, cam.k * .08)), dim ? .08 : .45, p); if (useML) stroke(byK[2], C.fix, Math.max(.8, Math.min(2.4, cam.k * .1)), dim ? .1 : .75, p); }
  cx.globalAlpha = dim ? .16 : 1; dots(GO, C.go, r, X, Y); if (useML) dots(FX, C.fix, r, X, Y); cx.globalAlpha = 1;
  if (pick >= 0) { const m = []; for (let i = 0; i < N; i++) if (org[i] === pick && shown(i)) m.push(i); dots(m.filter(i => !isM[i]), C.go, Math.max(r, 2.2), X, Y); dots(m.filter(i => isM[i]), C.fix, Math.max(r, 2.2), X, Y); }
  if (trail) { stroke(trail.links.filter(i => LK[i] !== 2), C.go, 2.2, .9, p); stroke(trail.links.filter(i => LK[i] === 2), C.fix, 2.2, .95, p); const R = Math.max(r, 4); dots(trail.nodes.filter(i => !isM[i]), C.go, R, X, Y); dots(trail.nodes.filter(i => isM[i]), C.fix, R, X, Y); cx.lineWidth = 3; cx.strokeStyle = C.fg; cx.beginPath(); cx.arc(X(sel), Y(sel), R + 4, 0, 6.2832); cx.stroke();
    label(D.orgs[org[sel]][0], X(sel), Y(sel) - R - 16, 13, boxes, true); for (const i of trail.nodes.slice(1, 9)) label(D.orgs[org[i]][0], X(i), Y(i) - R - 12, 11.5, boxes); return; }
  if (cam.k > 44) { for (let i = 0; i < N; i++) { if (!shown(i) || pick >= 0 && org[i] !== pick) continue; const x = X(i), y = Y(i); if (x > 0 && y > 0 && x < W && y < H) label(view === "publisher" ? (T ? T.t[i].slice(0, 32) : "") || "" : D.orgs[org[i]][0], x, y + r + 12, 11, boxes); } return; }
  if (view === "publisher") for (const [t, , n, x, y, q] of D.orgs) { const R = q * cam.k; if (R < (big ? 21 : 17)) { if (R < 12) break; continue; } if (R < Math.max(W, H) * .75) label(t, sx(x), sy(y), Math.min(15, Math.max(10.5, R * .24)), boxes, true); }
  if (view === "network" && pick < 0) for (const q of isl) if (q.r * cam.k > (big ? 30 : 26)) label(q.t, sx(q.x), sy(q.y), Math.min(14, Math.max(10.5, q.r * cam.k * .13)), boxes, true);
  if (view === "rings") { const R = (D.bands[D.bands.length - 1][1] + 2) * cam.k, x0 = sx(0), y0 = sy(0); D.wedges.slice(0, big ? 12 : 6).forEach(([t, a]) => label(t, x0 + Math.cos(a) * (R - (big ? 4 : 14)), y0 + Math.sin(a) * (R - 2), big ? 12 : 10.5, boxes, true)); if (pick < 0) D.bands.forEach(([a, b, n], h) => { if ((b - a) * cam.k > 11) label(h ? `${h} hand-off${h > 1 ? "s" : ""}` : "Funders", x0, y0 + (h ? (a + b) / 2 : 0) * cam.k, 11, boxes); }); }
}
const later = () => { cancelAnimationFrame(raf); raf = requestAnimationFrame(draw); };

// ---- moving between views
const ease = u => u < .5 ? 4 * u * u * u : 1 - (-2 * u + 2) ** 3 / 2;
function fit(v) { const L = LAY[v], m = v === "rings" ? (W > 560 ? 34 : 14) : 14; return { x: 0, y: 0, k: Math.min((W - 2 * m) / (2 * L.mx), (H - 2 * m) / (2 * L.my)) }; }
function morph(to, ms = 1300) {
  const from = view, n = N, ax = new Float32Array(n), ay = new Float32Array(n); clear(false); tidy(true);
  if (from === "grid") { const pf = parent(); for (let i = 0; i < n; i++) { const d = pf(i), t = i * 2.4, r = Math.sqrt((i % 900) / 900) * grid.s * .33; ax[i] = d.x + Math.cos(t) * r; ay[i] = d.y + Math.sin(t) * r; } } else if (from) { const p = LAY[from].p; for (let i = 0; i < n; i++) { ax[i] = sx(p[2 * i]); ay[i] = sy(p[2 * i + 1]); } }
  view = to; tabs(); if (to === "grid") { layGrid(); cam = home = { x: 0, y: 0, k: 1 }; } else { home = fit(to); cam = { ...home }; }
  if (!from || calm) { tidy(); return draw(); }
  const bx = new Float32Array(n), by = new Float32Array(n); if (to === "grid") { const pf = parent(); for (let i = 0; i < n; i++) { const d = pf(i); bx[i] = d.x; by[i] = d.y; } } else { const p = LAY[to].p; for (let i = 0; i < n; i++) { bx[i] = sx(p[2 * i]); by[i] = sy(p[2 * i + 1]); } }
  const t0 = performance.now(), r1 = Math.min(13, cam.k * .43), g = from === "grid" || to === "grid"; busy = true; cancelAnimationFrame(raf);
  const tick = now => {
    const u = Math.min(1, (now - t0) / ms), e = ease(u); cx.clearRect(0, 0, W, H);
    if (g) { const q = from === "grid" ? e : 1 - e, z = 1 + q * 7; cx.globalAlpha = Math.max(0, 1 - q * 1.7); for (const k of [2, 3]) { cx.fillStyle = k === 2 ? C.g1 : C.g2; cx.beginPath(); for (const d of grid) if (d.k === k) { const x = (d.x - W / 2) * z + W / 2, y = (d.y - H / 2) * z + H / 2, r = grid.s * .37 * Math.min(z, 3); if (x < -r || y < -r || x > W + r || y > H + r) continue; cx.moveTo(x + r, y); cx.arc(x, y, r, 0, 6.2832); } cx.fill(); } cx.globalAlpha = 1; }
    const X = i => ax[i] + (bx[i] - ax[i]) * e, Y = i => ay[i] + (by[i] - ay[i]) * e; dots(GO, C.go, Math.max(.8, Math.min(1.4, r1)), X, Y); if (useML) dots(FX, C.fix, Math.max(.8, Math.min(1.4, r1)), X, Y);
    if (u < 1) raf = requestAnimationFrame(tick); else { busy = false; tidy(); draw(); }
  }; raf = requestAnimationFrame(tick);
}
function fly(to, ms = 650) { to.k = Math.max(home.k * .8, Math.min(120, to.k)); if (calm) { cam = to; touch(); return draw(); } const a = { ...cam }, t0 = performance.now(); cancelAnimationFrame(raf); const go = now => { const u = Math.min(1, (now - t0) / ms), e = ease(u), k = a.k * (to.k / a.k) ** e, f = Math.abs(to.k / a.k - 1) < .01 ? e : (1 / a.k - 1 / k) / (1 / a.k - 1 / to.k); cam = { x: a.x + (to.x - a.x) * f, y: a.y + (to.y - a.y) * f, k }; draw(); if (u < 1) raf = requestAnimationFrame(go); else touch(); }; raf = requestAnimationFrame(go); }
const zoomed = () => view !== "grid" && cam.k > home.k * 1.06;
/** A finger scrolls the page at the whole view, and moves the map only once you have zoomed in. */
function touch() { cv.style.touchAction = zoomed() ? "none" : "pan-y"; $("#home").hidden = !zoomed(); }

// ---- words
const ringN = () => { const b = Array(9).fill(0); for (let i = 0; i < N; i++) if (shown(i)) b[hop[i]]++; return b; };
const CAP = {
  grid: () => unit === "money" ? `<b>All $${(D.usd / 1e12).toFixed(1)} trillion</b> in payments since 2018. Each dot is a thousandth of it. The green money can be followed to the next organisation; the orange is what the model adds.` : `<b>All ${num(D.total)} activities</b> in IATI. Each dot is about ${Math.round(D.total / 1000)} of them. Green ones join up with another organisation's record; orange ones do if you count links the model found.`,
  publisher: () => `<b>${num(useML ? N : D.states.declared)} activities</b>, one dot each: everything that joins up, grouped by publisher. Tap a group to go in, then tap a dot.`,
  network: () => `The same activities with <b>every link drawn</b>. Most sit in small islands: ${num(useML ? D.islands[0] : D.islands[2])} of them, the largest with ${num(useML ? D.islands[1] : D.islands[3])} activities. Tap to zoom in, then tap a dot.`,
  rings: () => `Each ring is <b>one more hand-off</b> from the first known funder, and each slice is a funder. ${(b => `${num(b[1])} activities are one step out, ${num(b[2])} two, ${num(b[3])} three, ${b.slice(4).reduce((x, y) => x + y, 0)} further.`)(ringN())}` };
const KEY = { grid: () => { const n = grid.n; return unit === "money" ? [["go", `Can be followed: ${n[0]}`], ["fix", `Found by the model: ${n[1]}`], ["g2", `Can't be followed: ${n[2] + n[3]}`]] : [["go", `Joins another organisation's: ${n[0]}`], ["fix", `Found by the model: ${n[1]}`], ["g1", `Only joins its own publisher's: ${n[2]}`], ["g2", `No links at all: ${n[3]}`]]; }, other: () => [["go", "Link declared by a publisher"], ...(useML ? [["fix", "Link found by the model"]] : [])] };
function tidy(hide) {
  $("#cap").innerHTML = CAP[view]?.() || ""; $("#key").replaceChildren(...(view === "grid" ? KEY.grid() : KEY.other()).map(([c, t]) => el("span", {}, el("i", { style: `background:var(--${c})` }), t))); const g = view === "grid";
  $("#z").hidden = g || hide; $("#pub").hidden = g; $("#mlw").hidden = g; $("#unit").hidden = !g; $("#go").hidden = !g || hide; $("#go").textContent = `Zoom in on the ${grid.n ? grid.n[0] + grid.n[1] : ""} coloured dots`; touch(); if (hide) $("#home").hidden = true;
}
const NAMES = { grid: "All of IATI", publisher: "By publisher", network: "Network", rings: "Hand-offs" }, VIEWS = { zoom: ["grid", "publisher"], network: ["network"], rings: ["rings"], all: ["grid", "publisher", "network", "rings"] }[mode] || ["grid", "publisher", "network", "rings"];
function tabs() { $("#tabs").hidden = VIEWS.length < 2; $("#tabs").replaceChildren(...VIEWS.map(v => el("button", { "aria-pressed": v === view, onclick: () => v !== view && !busy && morph(v) }, mode === "zoom" && v === "publisher" ? "What joins up" : NAMES[v]))); $("#unit").replaceChildren(...["activities", "money"].map(u => el("button", { "aria-pressed": u === unit, onclick: () => { unit = u; tabs(); layGrid(); tidy(); draw(); } }, u === "money" ? "By money" : "By activity"))); }

// ---- selecting
const dact = id => `https://d-portal.org/ctrack.html#view=act&aid=${encodeURIComponent(id)}`, dpub = id => `https://d-portal.org/ctrack.html?publisher=${encodeURIComponent(id)}#view=main`;
function follow(i) { const nodes = [i], links = new Set(), seen = new Set([i]); for (const way of [1, -1]) { let q = [i]; while (q.length && nodes.length < 400) { const nx = []; for (const v of q) for (const [w, d, l] of adj[v]) if (d === way && linkOn(l)) { links.add(l); if (!seen.has(w)) { seen.add(w); nodes.push(w); nx.push(w); } } q = nx; } } return { nodes, links: [...links] }; }
function clear(redraw = true) { sel = -1; trail = null; pick = -1; $("#card").hidden = true; $("#pub").value = ""; if (redraw) later(); }
const close = () => el("button", { class: "x", "aria-label": "Close", onclick: () => clear() }, "✕");
async function openAct(i, move) {
  await text; sel = i; pick = -1; trail = follow(i); const o = D.orgs[org[i]], near = adj[i].filter(a => linkOn(a[2]) && LK[a[2]] !== 0), side = w => near.filter(a => a[1] === w).sort((a, b) => D.links.usd[b[2]] - D.links.usd[a[2]]);
  const list = (t, a) => a.length ? [el("h3", {}, t), el("ul", {}, a.slice(0, 12).map(([j, , l, p]) => el("li", {}, el("button", { onclick: () => openAct(j, true) }, D.orgs[org[j]][0], el("small", {}, [T.t[j] || T.id[j], money(D.links.usd[l]), LK[l] === 2 && `found by the model, ${Math.round(p * 100)}% likely`].filter(Boolean).join(" · ")))))), a.length > 12 ? el("p", { class: "m" }, `and ${a.length - 12} more`) : ""] : [];
  $("#card").replaceChildren(close(), el("h2", {}, T.t[i] || T.id[i]), el("p", { class: "m" }, [o[0], T.y[i], T.c[i]].filter(Boolean).join(" · ")), el("a", { class: "b", href: dact(T.id[i]), target: "_blank", rel: "noopener" }, "Open on d-portal"), trail.nodes.length > 1 ? el("button", { class: "t", onclick: () => openAct(i, true) }, `Show its trail (${trail.nodes.length >= 400 ? "400+" : trail.nodes.length})`) : "", ...list("Money from", side(-1)), ...list("Money to", side(1))); $("#card").hidden = false; $("#card").scrollTop = 0;
  if (move) { const p = LAY[view].p, xs = trail.nodes.map(j => p[2 * j]), ys = trail.nodes.map(j => p[2 * j + 1]), w = Math.max(...xs) - Math.min(...xs) + 4, h = Math.max(...ys) - Math.min(...ys) + 4, k = Math.min(40, (W - 70) / w, (H * .5 - 46) / h); fly({ x: (Math.max(...xs) + Math.min(...xs)) / 2, y: (Math.max(...ys) + Math.min(...ys)) / 2 + H * .22 / Math.max(k, home.k), k: Math.max(k, home.k) }); } else later();
}
function openPub(o) { sel = -1; trail = null; const [t, id, n, x, y, r] = D.orgs[o]; let m = 0; for (let i = 0; i < N; i++) m += org[i] === o && isM[i];
  $("#card").replaceChildren(close(), el("h2", {}, t), el("p", { class: "m" }, `${num(n)} joined-up activit${n === 1 ? "y" : "ies"}${m ? `, ${num(m)} of them only through the model` : ""}. Tap a dot to open one.`), el("a", { class: "b", href: dpub(id), target: "_blank", rel: "noopener" }, "This publisher on d-portal")); $("#card").hidden = false; $("#pub").value = o;
  if (view === "publisher") { pick = -1; const k = Math.min((W - 30) / (2 * r + 1), (H * .62) / (2 * r + 1)); fly({ x, y: y + H * .15 / Math.min(k, 46), k: Math.min(k, 46) }); } else { pick = o; fly({ ...home }); } }
function openGrey() { $("#card").replaceChildren(close(), el("h2", {}, "The grey dots"), el("p", { class: "m" }, "Publishers with the most activities that don't join up with anyone else's:"), el("ul", {}, D.grey.slice(0, 10).map(([t, id, n]) => el("li", {}, el("a", { href: dpub(id), target: "_blank", rel: "noopener", style: "display:block;padding:.45rem 0;border-top:1px solid var(--rule);font-size:.87rem" }, `${t} · ${num(n)}`))))); $("#card").hidden = false; $("#go").hidden = true; const x = $("#card .x"); x.addEventListener("click", () => $("#go").hidden = false); }
function tap(x, y) {
  if (busy) return; if (view === "grid") { const d = grid.reduce((a, q) => Math.hypot(q.x - x, q.y - y) < Math.hypot(a.x - x, a.y - y) ? q : a); return d.k < 2 || Math.hypot(d.x - W / 2, d.y - H / 2) < grid.s * 4 ? morph(VIEWS[1]) : openGrey(); }
  const p = LAY[view].p, wx = (x - W / 2) / cam.k + cam.x, wy = (y - H / 2) / cam.k + cam.y; let b = -1, bd = 1e9; for (let i = 0; i < N; i++) { if (!shown(i) || pick >= 0 && org[i] !== pick) continue; const q = (p[2 * i] - wx) ** 2 + (p[2 * i + 1] - wy) ** 2; if (q < bd) { bd = q; b = i; } } const px = Math.sqrt(bd) * cam.k;
  if (view === "publisher" && cam.k < 9 && !trail) { const o = D.orgs.findIndex(q => Math.hypot(q[3] - wx, q[4] - wy) < q[5] + 12 / cam.k); return o >= 0 ? openPub(o) : clear(); }
  if (cam.k < 8 && pick < 0 && !trail) return px < 40 ? fly({ x: wx, y: wy, k: Math.max(13, cam.k * 2.2) }) : clear();
  if (px < 24) openAct(b); else clear();
}

// ---- pointers
const P = new Map(); let start = null, moved = 0, pinch = null; const at = e => { const b = cv.getBoundingClientRect(); return [e.clientX - b.left, e.clientY - b.top]; };
const zoomAt = (x, y, f) => { const k = Math.max(home.k * .8, Math.min(120, cam.k * f)), wx = (x - W / 2) / cam.k + cam.x, wy = (y - H / 2) / cam.k + cam.y; cam = { k, x: wx - (x - W / 2) / k, y: wy - (y - H / 2) / k }; touch(); later(); };
cv.addEventListener("pointerdown", e => { P.set(e.pointerId, at(e)); moved = P.size > 1 ? 99 : 0; start = at(e); if (P.size === 2) { const [a, b] = [...P.values()]; pinch = Math.hypot(a[0] - b[0], a[1] - b[1]); } if (e.pointerType === "mouse" || zoomed()) cv.setPointerCapture(e.pointerId); });
cv.addEventListener("pointermove", e => { if (!P.has(e.pointerId) || busy || view === "grid") return; const o = P.get(e.pointerId), n = at(e); P.set(e.pointerId, n); if (P.size === 2) { const [a, b] = [...P.values()], d = Math.hypot(a[0] - b[0], a[1] - b[1]); zoomAt((a[0] + b[0]) / 2, (a[1] + b[1]) / 2, d / pinch); pinch = d; return; } moved += Math.hypot(n[0] - o[0], n[1] - o[1]); if (moved > 6 && (zoomed() || e.pointerType === "mouse")) { cancelAnimationFrame(raf); cam.x -= (n[0] - o[0]) / cam.k; cam.y -= (n[1] - o[1]) / cam.k; later(); } });
const up = e => { const had = P.delete(e.pointerId); if (e.type === "pointerup" && had && moved < 7 && !P.size) tap(...at(e)); };
cv.addEventListener("pointerup", up); cv.addEventListener("pointercancel", up);
cv.addEventListener("wheel", e => { if (view === "grid" || !(e.ctrlKey || e.metaKey)) return; e.preventDefault(); zoomAt(...at(e), Math.exp(-e.deltaY * .012)); }, { passive: false });
cv.addEventListener("keydown", e => { if (view === "grid") return e.key === "Enter" && morph(VIEWS[1]); const s = 60 / cam.k; ({ "+": () => zoomAt(W / 2, H / 2, 1.5), "=": () => zoomAt(W / 2, H / 2, 1.5), "-": () => zoomAt(W / 2, H / 2, .67), Escape: () => { clear(); fly({ ...home }); }, ArrowLeft: () => { cam.x -= s; later(); }, ArrowRight: () => { cam.x += s; later(); }, ArrowUp: () => { cam.y -= s; later(); }, ArrowDown: () => { cam.y += s; later(); } })[e.key]?.(); if (/Arrow|[+=-]/.test(e.key)) e.preventDefault(); });
document.querySelectorAll("#z button").forEach(b => b.addEventListener("click", () => fly({ ...cam, k: cam.k * +b.dataset.z }, 300)));
$("#home").addEventListener("click", () => { clear(false); fly({ ...home }); }); $("#go").addEventListener("click", () => !busy && morph(VIEWS[1]));
$("#pub").append(...D.orgs.map((o, i) => [o[0], i, o[2]]).sort((a, b) => a[0].localeCompare(b[0])).map(([t, i, n]) => el("option", { value: i }, `${t.slice(0, 48)} (${n})`))); $("#pub").addEventListener("change", e => e.target.value === "" ? clear() : openPub(+e.target.value));
$("#ml").addEventListener("change", e => { useML = e.target.checked; clear(false); tidy(); draw(); });
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { colours(); draw(); });
function size() { const w = stage.clientWidth, h = stage.clientHeight; if (!w || !h || w === W && h === H) return; const z = view && view !== "grid" ? cam.k / home.k : 1; W = w; H = h; const d = Math.min(devicePixelRatio || 1, 2); cv.width = W * d; cv.height = H * d; cx.setTransform(d, 0, 0, d, 0, 0); if (!view) return; if (view === "grid") layGrid(); else { home = fit(view); cam.k = home.k * z; } draw(); }
colours(); tabs(); new ResizeObserver(size).observe(stage); size(); layGrid(); morph(VIEWS[0]); window.__viz = { state: () => ({ view, cam, sel, pick, n: trail?.nodes.length }), LAY, sx, sy };
