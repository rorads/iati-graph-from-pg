import { $, el, usd, pct } from "./util.js";
const KIND = { multilateral: "multilateral", intl_ngo: "international NGO", local_civil: "local civil society", recipient_gov: "recipient government", intl_firm: "contractor", local_firm: "local firm", research: "research", generic: "group of partners" };
export function shock(X) {
  const who = $("#f-who"), cut = $("#f-cut"), kind = $("#f-kind"), sort = $("#f-sort"), out = $("#shock-bars");
  who.append(...X.funders.map((f, i) => el("option", { value: i }, f)));
  function draw() {
    const g = +who.value, c = +cut.value / 100; $("#f-cutv").textContent = cut.value + "%";
    const rows = X.orgs.filter(o => (!kind.value || o[1] === kind.value) && o[3][g] > .02 && o[2] > (sort.value === "usd" ? 0 : 2.5e7)).map(o => ({ name: o[0], kind: o[1], usd: o[2] * o[3][g] * c, t: o[3][g] * c, d: Math.min(o[4][g], o[3][g]) * c }))
      .sort((a, b) => sort.value === "usd" ? b.usd - a.usd : sort.value === "hidden" ? (b.t - b.d) - (a.t - a.d) : b.t - a.t).slice(0, 16);
    out.replaceChildren(...rows.map(r => el("div", { class: "bar" }, el("div", { class: "n" }, r.name, el("small", {}, KIND[r.kind] || "")),
      el("div", { class: "t", title: `${pct(r.d * 100)} direct, ${pct((r.t - r.d) * 100)} through others` }, el("i", { style: `width:${r.t * 62}%` }, r.d > 0 && el("u", { class: "fix", style: `flex:${r.d * 1000}` }), r.t - r.d > .004 && el("u", { class: "fix2", style: `flex:${(r.t - r.d) * 1000}` })), el("em", {}, `−${pct(r.t * 100, 0)}  (${usd(r.usd)} a year)`)))));
    if (!rows.length) out.append(el("p", { class: "note" }, "Nobody of this kind shows up in what this funder publishes."));
  }
  for (const n of [who, cut, kind, sort]) n.addEventListener("input", draw); draw();
  const m = Math.max(...X.bands.map(b => Math.abs(b.median)));
  $("#bands").append(...X.bands.map(b => el("div", { class: "bar", style: "grid-template-columns:8.5rem minmax(0,1fr)" }, el("div", { class: "n" }, b.lo === 0 ? "Under 5% US" : b.hi >= 1 ? "Over 60% US" : `${b.lo * 100}% to ${b.hi * 100}%`, el("small", {}, `${b.n} organisations`)),
    el("div", { class: "t" }, el("i", { style: `width:${Math.abs(b.median) / m * 70}%` }, el("u", { class: "fix", style: "width:100%" })), el("em", {}, `−${pct(Math.abs(b.median) * 100, 0)}`)))));
}
