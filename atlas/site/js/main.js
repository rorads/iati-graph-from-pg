import { gates } from "./gates.js";
import { trace } from "./trace.js";
import { shock } from "./shock.js";
import { $, el, usd, pct, dportal } from "./util.js";
const [A, X] = await Promise.all(["data/atlas.json", "data/exposure.json"].map(u => fetch(u).then(r => { if (!r.ok) throw new Error(u); return r.json(); })));
gates(A); trace(); shock(X);

// the worked relay
$("#relay-list").append(...A.relay.map(r => el("li", {}, el("b", {}, r.org), el("a", { href: dportal(r.id), target: "_blank", rel: "noopener" }, r.title.length > 62 ? r.title.slice(0, 60) + "…" : r.title),
  r.link && el("span", {}, (r.link.usd ? `${usd(r.link.usd)} received` : "Paid in Ugandan shillings") + ", declared by " + (r.link.by_payer && r.link.by_receiver ? "both sides" : r.link.by_payer ? "the payer" : "the receiver")))));

function bars(node, rows, { fmt }) {
  const max = Math.max(...rows.map(r => r.v));
  node.append(...rows.map(r => el("div", { class: "bar" }, el("div", { class: "n" }, r.name, r.sub && el("small", {}, r.sub)),
    el("div", { class: "t" }, el("i", { style: `width:${Math.max(.3, r.v / max * 78)}%` }, el("u", { class: r.cls || "", style: "width:100%" })), el("em", {}, fmt(r.v))))));
}
const num = n => n.toLocaleString("en-GB");
bars($("#hops"), [1, 2, 3, 4, 5].map(h => ({ name: h === 1 ? "1 hand-off" : `${h} hand-offs`, v: A.hops[h], cls: "go" })), { fmt: num });
const box = { "an organisation, not an activity": ["An organisation, not an activity", "nearly all USAID"], "the same activity (itself)": ["This same activity", "the record points at itself"], "unrecognisable": ["Something unrecognisable", "free text, contract numbers, old codes"],
  "another of its own activities": ["Another of the payer's own activities", "useful, but no hand-off"], "an activity nobody has published": ["An activity nobody has published", "well-formed, leads nowhere"], "another organisation's activity": ["Another organisation's activity", "what the box is for"] };
bars($("#boxbars"), Object.entries(A.box).sort((a, b) => b[1].n - a[1].n).map(([k, v]) => ({ name: box[k][0], sub: box[k][1], v: v.n, cls: k === "another organisation's activity" ? "go" : "" })), { fmt: num });

// exam precision against real-life precision
(function curve() {
  const d = A.links.eval.curve, W = 720, H = 300, l = 44, r = 150, t = 14, b = 40, x = v => l + (v - .5) / .45 * (W - l - r), y = v => t + (1 - (v - .4) / .6) * (H - t - b);
  const path = k => d.map((p, i) => `${i ? "L" : "M"}${x(p.th).toFixed(1)},${y(p[k]).toFixed(1)}`).join(""), last = d[d.length - 1];
  const root = $("#curve"); root.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Share of picks that are right, by how sure the model has to be. In the exam 92 to 98 per cent; in real life an estimated 54 to 88 per cent.">
  ${[.4, .6, .8, 1].map(v => `<line x1="${l}" x2="${W - r}" y1="${y(v)}" y2="${y(v)}" stroke="var(--rule)"/><text x="${l - 8}" y="${y(v) + 4}" text-anchor="end">${v * 100}%</text>`).join("")}
  ${[.5, .6, .7, .8, .9].map(v => `<text x="${x(v)}" y="${H - 20}" text-anchor="middle">${v}</text>`).join("")}<text x="${(l + W - r) / 2}" y="${H - 2}" text-anchor="middle">How sure the model has to be before it speaks</text>
  <path d="${path("test_precision")}" fill="none" stroke="var(--cold)" stroke-width="2" stroke-linejoin="round"/><path d="${path("real_precision")}" fill="none" stroke="var(--fix)" stroke-width="2" stroke-linejoin="round"/>
  <circle cx="${x(last.th)}" cy="${y(last.test_precision)}" r="4" fill="var(--cold)"/><circle cx="${x(last.th)}" cy="${y(last.real_precision)}" r="4" fill="var(--fix)"/>
  <text class="lab" x="${x(last.th) + 10}" y="${y(last.test_precision) + 4}">In the exam</text><text class="lab" x="${x(last.th) + 10}" y="${y(last.real_precision) + 4}">In real life (est.)</text>
  <line id="ch" y1="${t}" y2="${H - b}" stroke="var(--muted)" opacity="0"/></svg><div class="tip"></div>`;
  const svg = root.querySelector("svg"), tip = root.querySelector(".tip"), ch = root.querySelector("#ch");
  svg.addEventListener("pointermove", e => {
    const bb = svg.getBoundingClientRect(), v = .5 + ((e.clientX - bb.left) / bb.width * W - l) / (W - l - r) * .45, p = d.reduce((a, q) => Math.abs(q.th - v) < Math.abs(a.th - v) ? q : a);
    ch.setAttribute("x1", x(p.th)); ch.setAttribute("x2", x(p.th)); ch.setAttribute("opacity", ".5");
    tip.replaceChildren(el("div", {}, el("b", {}, pct(p.test_precision * 100, 0)), " right in the exam"), el("div", {}, el("b", {}, pct(p.real_precision * 100, 0)), " right in real life (est.)"), el("div", {}, `${num(p.payments)} payments, ${usd(p.usd)}`));
    tip.style.opacity = 1; tip.style.left = Math.min(x(p.th) / W * bb.width + 12, bb.width - 190) + "px"; tip.style.top = "8px";
  });
  svg.addEventListener("pointerleave", () => { tip.style.opacity = 0; ch.setAttribute("opacity", "0"); });
})();

$("#excards").append(...A.links.examples.map(e => el("div", { class: "card" }, el("p", { class: "who" }, `${e.payer} paid ${usd(e.usd)} for`), el("p", {}, el("a", { href: dportal(e.up), target: "_blank", rel: "noopener" }, e.ut)),
  el("p", { class: "who" }, `${e.receiver} calls it`), el("p", {}, el("a", { href: dportal(e.down), target: "_blank", rel: "noopener" }, e.dt)), el("p", { class: "why" }, `Haiku: ${e.why}`))));

// funder table
(function table() {
  const cols = [["name", "Funder"], ["usd", "Paid out"], ["mix", "Where it goes cold"], ["followed", "Followed"], ["of_linkable", "Of joinable"], ["nobody", "Nobody named"], ["redacted", "Redacted"]];
  let key = "usd", dir = -1, all = false; const head = $("#ftable thead"), body = $("#ftable tbody");
  const seg = d => { const s = el("div", { class: "seg", role: "img", "aria-label": `Followed ${pct(d.followed)}, not joined ${pct(d.unjoined)}` }); for (const [k, c] of [["followed", "go"], ["unjoined", "fix"], ["rest", ""]]) { const v = k === "rest" ? 100 - (d.followed || 0) - (d.unjoined || 0) : d[k] || 0; if (v > .4) s.append(el("u", { class: c, style: `width:${v}%` })); } return s; };
  const draw = () => {
    head.replaceChildren(el("tr", {}, ...cols.map(([k, n]) => k === "mix" ? el("th", {}, n) : el("th", k === key ? { "aria-sort": dir < 0 ? "descending" : "ascending" } : {}, el("button", { onclick: () => { dir = k === key ? -dir : k === "name" ? 1 : -1; key = k; draw(); } }, n)))));
    const v = d => key === "name" ? d.name.toLowerCase() : d[key] ?? -1;
    const rows = [...A.donors].sort((a, b) => (v(a) > v(b) ? 1 : v(a) < v(b) ? -1 : 0) * dir);
    body.replaceChildren(...(all ? rows : rows.slice(0, 25)).map(d => el("tr", {}, el("td", {}, d.name), el("td", {}, usd(d.usd)), el("td", {}, seg(d)), ...["followed", "of_linkable", "nobody", "redacted"].map(k => el("td", {}, d[k] == null ? "–" : pct(d[k]))))));
  }; draw();
  const more = el("button", { class: "btn", type: "button", onclick: () => { all = !all; more.textContent = all ? "Show fewer" : label; draw(); } }), label = `Show all ${A.donors.length} funders`; more.textContent = label; $("#ftable").parentElement.after(more);
  $("#ftable").parentElement.before(el("div", { class: "key" }, el("span", {}, el("i", { class: "go" }), "Followed"), el("span", {}, el("i", { class: "fix" }), "Both publish, not joined"), el("span", {}, el("i"), "Everything else")));
})();
