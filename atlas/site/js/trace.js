import { $, el, usd, dportal, calm } from "./util.js";
const EX = [["A girls' school project in Uganda", "UG-NGB-0498-GECT-6595"], ["The fund that paid for it", "GB-COH-03580586-GEC-GECT"], ["UNHCR in Sudan, 2024", "?UNHCR operation in Sudan (2024)"], ["USAID health in Zambia", "US-GOV-1-72061123C00003"]];
const END = { followed: "their record is linked", unjoined: "they publish, but nothing joins the records", offmap: "they don't publish to IATI", nameonly: "named, with no identifier", nobody: "no receiver given", redacted: "withheld by the publisher", internal: "stayed in-house" };
const api = async (p, q) => { const r = await fetch(`api/${p}?${new URLSearchParams(q)}`); const d = await r.json().catch(() => ({ error: "The trace service didn't answer. Try again in a moment." })); if (!r.ok) throw new Error(d.error || "Something went wrong."); return d; };
export function trace() {
  const hits = $("#hits"), box = $("#tr"), cols = $("#map .cols"); let seq = 0;
  const say = t => hits.replaceChildren(el("p", { class: "note" }, t));
  async function search(q) {
    const s = ++seq; say("Searching…");
    try { const d = await api("search", { q }); if (s !== seq) return;
      if (!d.results.length) return say("Nothing found. Titles are often in the publisher's own language, so a place or organisation name may work better.");
      hits.replaceChildren(el("ul", { class: "hits" }, ...d.results.map(r => el("li", {}, el("button", { type: "button", onclick: () => { hits.replaceChildren(); show(r.id, true); } }, r.title || r.id, el("small", {}, [r.org, r.y0 && `${r.y0}${r.y1 && r.y1 !== r.y0 ? "–" + r.y1 : ""}`, r.up + r.down ? `${r.up} in, ${r.down} out` : "no links"].filter(Boolean).join(" · ")))))));
    } catch (e) { if (s === seq) say(e.message); }
  }
  async function show(id, focus) {
    const s = ++seq; try { const d = await api("trace", { id }); if (s === seq) draw(d, focus); } catch (e) { if (s === seq) say(e.message); }
  }
  function draw(d, focus) {
    const me = d.nodes.find(n => n.hop === 0), by = new Map(), up = d.nodes.filter(n => n.hop < 0).length, dn = d.nodes.filter(n => n.hop > 0).length; box.hidden = false;
    $("#tr-title").textContent = me.title || me.id;
    $("#tr-sub").replaceChildren(`${me.org}. `, up || dn ? `${up || "No"} linked ${up === 1 ? "activity" : "activities"} upstream, ${dn || "none"} downstream. ` : "No links in either direction: this one is on its own. ", d.truncated ? "Only the largest links are drawn. " : "", el("a", { href: dportal(me.id), target: "_blank", rel: "noopener" }, "Original record on d-portal"));
    for (const n of d.nodes) (by.get(n.hop) || by.set(n.hop, []).get(n.hop)).push(n);
    const refs = new Map();
    cols.replaceChildren(...[...by.keys()].sort((a, b) => a - b).map(h => el("div", { class: "col" }, el("h4", {}, h === 0 ? "This activity" : h < 0 ? `${-h} step${h < -1 ? "s" : ""} up` : `${h} step${h > 1 ? "s" : ""} down`), ...by.get(h).map(n => {
      const b = el("button", { type: "button", class: "node" + (h ? "" : " me"), title: n.title || n.id }, el("b", {}, n.org), el("span", {}, n.title || n.id)); if (h) b.addEventListener("click", () => show(n.id, true)); refs.set(n.id, b); return b; }))));
    wires(d, refs);
    $("#tr-pays").replaceChildren(...(me.pays.length ? [el("h3", { style: "margin-top:1.4rem" }, "Where its own payments went"), el("ul", { class: "pays" }, ...me.pays.map(p => el("li", {}, el("div", {}, p.to || (p.ending === "redacted" ? "Redacted" : p.ending === "nobody" ? "Not stated" : "A receiver without an identifier"), el("small", {}, END[p.ending] || "")), el("div", {}, usd(p.usd)))))] : []));
    const map = $("#map"), m = refs.get(me.id); map.scrollLeft = m.offsetLeft + m.offsetParent.offsetLeft - map.clientWidth / 2 + m.offsetWidth / 2;
    if (focus) { $("#tr-title").focus({ preventScroll: true }); box.scrollIntoView({ behavior: calm ? "auto" : "smooth", block: "start" }); }
    history.replaceState(null, "", `#trace=${encodeURIComponent(me.id)}`);
  }
  let last;
  function wires(d, refs) {
    last = [d, refs]; $("svg", cols)?.remove(); const R = cols.getBoundingClientRect(), NS = "http://www.w3.org/2000/svg", svg = document.createElementNS(NS, "svg"); svg.setAttribute("width", cols.scrollWidth); svg.setAttribute("height", cols.scrollHeight);
    for (const e of d.edges) { const a = refs.get(e.from)?.getBoundingClientRect(), b = refs.get(e.to)?.getBoundingClientRect(); if (!a || !b) continue;
      const x1 = a.right - R.left, y1 = a.top + a.height / 2 - R.top, x2 = b.left - R.left, y2 = b.top + b.height / 2 - R.top; if (x2 <= x1) continue; const m = (x1 + x2) / 2;
      const p = document.createElementNS(NS, "path"); p.setAttribute("d", `M${x1},${y1}C${m},${y1} ${m},${y2} ${x2 - 2},${y2}`); p.setAttribute("fill", "none"); p.setAttribute("stroke", e.predicted ? "var(--fix)" : "var(--go)"); p.setAttribute("stroke-width", e.payer_says && e.receiver_says ? 3 : 2); if (e.predicted) p.setAttribute("stroke-dasharray", "6 5"); svg.append(p);
      const label = e.predicted ? `${Math.round(e.predicted * 100)}% likely` : e.usd ? usd(e.usd) : ""; if (label && d.edges.length < 9) { const t = document.createElementNS(NS, "text"); t.setAttribute("x", m); t.setAttribute("y", (y1 + y2) / 2 - 7); t.setAttribute("text-anchor", "middle"); t.setAttribute("style", "font:11px var(--sans);fill:var(--muted);paint-order:stroke;stroke:var(--panel);stroke-width:4px"); t.textContent = label; svg.append(t); } }
    cols.prepend(svg);
  }
  addEventListener("resize", () => last && wires(...last));
  $("#sform").addEventListener("submit", e => { e.preventDefault(); const q = $("#q").value.trim(); if (q.length > 1) search(q); });
  $("#chips").append(...EX.map(([t, v]) => el("button", { type: "button", onclick: () => { hits.replaceChildren(); v[0] === "?" ? api("search", { q: v.slice(1) }).then(d => d.results[0] && show(d.results[0].id)).catch(e => say(e.message)) : show(v); } }, t)));
  const h = location.hash.match(/^#trace=(.+)/); show(h ? decodeURIComponent(h[1]) : EX[0][1], !!h).then(() => { if (!h) history.replaceState(null, "", location.pathname); });
}
