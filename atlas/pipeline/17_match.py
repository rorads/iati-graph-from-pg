"""Worked examples for the "how a match is made" animation: one payment, every candidate with the model's score, both
descriptions, and what Haiku said. Retrains the final model from 08 without touching any of its outputs."""
import json, pathlib, re, sys, collections
src = (pathlib.Path(__file__).parent / "08_linkpred.py").read_text()
src = src[:src.index("res, resn = {}, {}")] + src[src.index("_, inv, cnt = np.unique("):src.index("imp = sorted(zip(")]   # features, training rows, final fit
exec(src)
s14 = (pathlib.Path(__file__).parent / "14_site.py").read_text(); exec(s14[s14.index("SHORT = {"):s14.index("lab = {k:")])
nm = {k: SHORT.get(k) or en(n) for k, n in c.sql("select key, name from orgs").pl().rows()}
S = pl.read_parquet(OUT / "links_scored.parquet"); titles = dict(c.sql("select id, title from acts").pl().rows())
def desc(i):
    t = titles.get(i) or ""; d = (T[i][0] or "")[len(t) + 3:] if T[i][0].startswith(t) else T[i][0]; d = re.sub(r"\s+", " ", d).strip(); return d
def example(u, d=None):
    r = S.filter(pl.col("u") == u).row(0, named=True); ds = shortlist(u, r["r"], r["payer"]); sc = full.predict(feats(u, r["r"], r["payer"], ds)); o = np.argsort(-sc)
    side = lambda i: dict(id=i, title=en(titles.get(i)), y=[(x or "")[:4] for x in A[i][2:4]], cc=sorted(CC.get(i, []))[:4], desc=desc(i)[:700])
    return dict(payer=nm[r["payer"]], receiver=nm[r["r"]], usd=r["usd"], pay=side(u), got=side(r["d"]), top_is_match=ds[o[0]] == r["d"], total=len(byRP[(r["r"], r["payer"])]),
                cands=[[en(titles.get(ds[j]))[:90], round(float(sc[j]), 3)] for j in o], verdict=r["verdict"], why=r["why"], p=round(r["p"], 3))
STOP = set("with from that this their have will which through been were into more than also other they such both under between during project programme program activity activities support para les des pour dans une the and for".split())
def mark(e):
    """Words to light up: for a match, the telling words both records share; for a refusal, the ones Haiku's reason names."""
    w = lambda s: {x.lower() for x in re.findall(r"[A-Za-zÀ-ÿ]{4,}|\d{4}|[A-Z]{2,}", s)} - STOP; p, g = (w(e[k]["title"] + " " + e[k]["desc"]) for k in ("pay", "got"))
    return sorted(p & g) if e["verdict"] == "same" else sorted((p | g) & w(e["why"]) - {"research", "group"})
def cut(t, n=250): t = re.sub(r"^(EN|FR|ES): ", "", t); return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + "…"
if __name__ == "__main__":
    out = []
    for u, tab in (("US-GOV-1-72061123C00003", "A match"), ("47045-BOL-M-UNDP-4", "Two languages"), ("GB-GOV-10-16_137_114", "Haiku says no")):
        e = example(u); e["tab"] = tab
        for k in ("pay", "got"): e[k]["desc"] = cut(e[k]["desc"])
        e["marks"] = mark(e); e["n"] = len(e["cands"]); e["cands"] = [[t, q] for t, q in e["cands"]][:80]; e["cands"] = [e["cands"][i] if i < 3 else [None, q] for i, (t, q) in enumerate(e["cands"])]; out.append(e)
        print(tab, "|", e["payer"], ">", e["receiver"], e["total"], e["n"], e["top_is_match"], e["cands"][:3], e["marks"], "|", e["why"], "\n  ", e["pay"]["desc"], "\n  ", e["got"]["desc"])
    (pathlib.Path(__file__).parents[1] / "site/match/data.json").write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
