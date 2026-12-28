"""Build what the site serves: site/data/*.json (static) and api/trace.sqlite (for the trace Lambda)."""
import json, re, sqlite3, pathlib, numpy as np, polars as pl
from common import connect, OUT
c = connect(); ROOT = pathlib.Path(__file__).parents[1]; SD = ROOT / "site/data"; SD.mkdir(parents=True, exist_ok=True)
F = json.loads((OUT / "facts.json").read_text()); LE = json.loads((OUT / "links_eval.json").read_text()); GS = json.loads((OUT / "graph_stats.json").read_text())
SHORT = {"GB-GOV-10":"UK health department","US-GOV-1":"USAID","US-GOV-11":"US State Department","GB-GOV-1":"UK (FCDO)","DE-1":"Germany (BMZ)","SE-0":"Sweden","XM-DAC-7":"Netherlands","XM-DAC-3-1":"Denmark","NO-BRC-971277882":"Norway (Norad)","CA-3":"Canada",
 "AU-5":"Australia","FR-3":"France (AFD)","XM-DAC-2-10":"Belgium","XM-DAC-21-1":"Ireland","XI-IATI-EC_INTPA":"EU (DG INTPA)","XI-IATI-EC_ECHO":"EU humanitarian aid (ECHO)","47045":"Global Fund","47122":"Gavi","DAC-1601":"Gates Foundation","44000":"World Bank",
 "XI-IATI-WBTF":"World Bank trust funds","XI-IATI-UNPF":"UN pooled funds","XM-DAC-41140":"World Food Programme","XM-DAC-41122":"UNICEF","XM-DAC-41114":"UNDP","XM-DAC-41121":"UNHCR","XM-DAC-928":"World Health Organization","XM-DAC-47066":"IOM","XM-DAC-41301":"FAO",
 "GB-COH-03580586":"PwC","US-EIN-13-5660870":"International Rescue Committee","NL-KVK-72849770":"Dutch Relief Alliance fund","GB-COH-03580586-GEC":"Girls' Education Challenge","XM-OCHA-CERF":"UN emergency fund (CERF)","XM-OCHA-CBPF":"UN country funds (OCHA)","name:PARTNER COUNTRY BASED NGO":"Local NGOs working for UNHCR (unnamed)","name:INTERNATIONAL NGO":"International NGOs working for UNHCR (unnamed)","US-GOV-14":"US Health and Human Services","US-GOV-6":"US Treasury","XI-IATI-IADB":"Inter-American Development Bank"}
def en(s):
    s = re.sub(r"\s+", " ", (s or "").replace("�", "")).strip(); m = re.search(r"\bEN: (.*?)(?=, ?[A-Z]{2}: |$)", s)
    s = m.group(1) if m else re.sub(r", ?[A-Z]{2}: .*$", "", re.sub(r"^[A-Z]{2}: ", "", s)); s = s.replace("comma ", ", ")
    return s.title() if s.isupper() and len(s) > 12 else s
lab = {k: (SHORT.get(k) or en(n), kd, p) for k, n, kd, p in c.sql("select key, name, kind, publishes from org_labels").pl().rows()}
nm = lambda k: lab.get(k, (k, None, False))[0]
for d in F["donors"]: d["name"] = nm(d["key"])
probable = LE["probable"]
A = {i: (t, o, s, e) for i, t, o, s, e in c.sql("select id, title, org, start_date, end_date from acts").pl().rows()}
W = connect().sql("select up, down, usd, said_up, said_down from edges").pl(); ed = {(u, d): (usd, a, b) for u, d, usd, a, b in W.rows()}
# the relay used as the worked example, checked link by link against the edge table
target = "UG-NGB-0498-GECT-6595"; ups = {}
for (u, d) in ed: ups.setdefault(d, []).append(u)
path = [target]
want = ["UG-NGB-5914-9186-GECT-6595", "GB-CHC-1053389-GECT-6595", "GB-COH-03580586-GEC-GECT"]
for w in want: assert (w, path[-1]) in ed, w; path.append(w)
fc = [u for u in ups.get(path[-1], []) if A[u][1] == "GB-GOV-1"]; assert fc; path.append(sorted(fc)[-1]); path = path[::-1]
relay = [dict(id=i, org=nm(A[i][1]), title=en(A[i][0]), link=None if k == 0 else dict(usd=ed[(path[k-1], i)][0], by_payer=ed[(path[k-1], i)][1], by_receiver=ed[(path[k-1], i)][2])) for k, i in enumerate(path)]
L = pl.read_parquet(OUT / "links_scored.parquet")
EX = [("XM-DAC-3-1-286780-35506",), ("US-GOV-1-72061123C00003",), ("47045-BOL-M-UNDP-4",), ("47045-BDI-Z-UNDP-1",), ("XM-DAC-41317-FP130",), ("XI-IATI-EC_ECHO-ECHO/IRQ/BUD/2023/91005",), ("GB-GOV-1-300991-103",), ("NO-BRC-971277882-QZA-22/0076",)]
ex = []
for (u,) in EX:
    r = L.filter((pl.col("u") == u) & (pl.col("p") >= .8)).row(0, named=True)
    ex.append(dict(up=u, down=r["d"], payer=nm(r["payer"]), receiver=nm(r["r"]), ut=en(A[u][0]), dt=en(A[r["d"]][0]), usd=r["usd"], score=round(r["score"], 2), p=round(r["p"], 2), why=r["why"]))
atlas = dict(built=F["dump_date"], n_activities=F["n_activities"], n_publishers=F["n_publishers"], tx_n=F["tx_n"], usd=F["tx_usd"], endings=F["endings"], followed_of_linkable=F["followed_of_linkable_pct"], split=F["followed_split"],
  excl_lenders=F["excl_lenders"], by_year=F["by_year"], box=F["box"], wrong_box=F["usaid_wrong_box"], hops=GS["hops"], origins={k: [(en(a), n) for a, n in v] for k, v in GS["origins"].items()},
  loops=GS["cross_org_loops"], linked_activities=GS["nodes"], donors=F["donors"], relay=relay, links=dict(eval=LE, model={k: F["model"][k] for k in ("n_payments","n_candidates","chance_hit1","baseline_text_hit1","shortlist_recall")}, hit1=F["model"]["by receiving organisation"]["hit1"], examples=ex))
(SD / "atlas.json").write_text(json.dumps(atlas, separators=(",", ":"), default=lambda x: round(float(x), 4)))
# exposure
X = pl.read_parquet(OUT / "exposure_all.parquet"); G = [k[2:] for k in X.columns if k.startswith("t_")]; rows = []
for r in X.filter(pl.col("in_usd") > 4e6).sort("in_usd", descending=True).iter_rows(named=True):
    n, kd, p = lab.get(r["key"], (r["key"], None, False))
    if kd in ("donor_gov", "foundation", None) or (kd == "generic" and r["key"] not in SHORT) or n == r["key"]: continue
    t = [round(r["t_" + g], 3) for g in G]
    if max(t) < .02: continue
    rows.append([n[:80], kd, round(r["in_usd"]), t, [round(r["d_" + g], 3) for g in G]])
z = pl.read_parquet(OUT / "us_check.parquet"); cut = [0, .05, .2, .4, .6, 1.01]
bands = [dict(lo=a, hi=min(b, 1), n=len(q), median=round(float(q["chg"].median()), 3), pts=[[nm(k), round(e, 3), round(h, 3), round(i)] for k, e, h, i in q.select("key", "us_total", "chg", "in_usd").rows()]) for a, b in zip(cut, cut[1:]) for q in [z.filter((pl.col("us_total") >= a) & (pl.col("us_total") < b))]]
(SD / "exposure.json").write_text(json.dumps(dict(funders=G, period="2022 to 2024 average", orgs=rows, bands=bands), separators=(",", ":")))
# downloads: probable links and the donor table
L.filter(pl.col("p") >= .5).select("u", "d", pl.col("payer"), pl.col("r").alias("receiver"), "usd", "score", "verdict", pl.col("p").round(3).alias("probability"), pl.col("why").alias("haiku_reason")).sort("probability", "score", descending=True).write_csv(SD / "predicted_links.csv")
pl.DataFrame(F["donors"]).write_csv(SD / "funders.csv")
print("exposure orgs", len(rows), {f.name: f"{f.stat().st_size/1e3:.0f}KB" for f in SD.iterdir()}); [print(x["org"], "|", x["title"][:70], "|", x["link"]) for x in relay]
# --- trace database
db = ROOT / "api/trace.sqlite"; db.parent.mkdir(exist_ok=True); db.unlink(missing_ok=True); s = sqlite3.connect(db)
s.executescript("""pragma page_size=8192; pragma journal_mode=off; create table org(k integer primary key, name text, kind text, pub int);
create table act(n integer primary key, id text unique, title text, o int, y0 int, y1 int, cc text);
create table edge(u int, d int, usd real, flag int, p real, why text); create table pay(n int, o int, ending text, usd real);""")
keep = {r[0] for r in c.sql("select distinct u from txu union select up from edges union select down from edges").pl().rows()} | set(L.filter(pl.col("p") >= .5)["d"])
cc = {i: ",".join(sorted(x)[:6]) for i, x in c.sql("select id, cc from act_cc").pl().rows()}; ok = {}; an = {}
def oid(k):
    if k not in ok: ok[k] = len(ok) + 1; n, kd, p = lab.get(k, (k or "Unknown publisher", None, False)); s.execute("insert into org values(?,?,?,?)", (ok[k], n[:90], kd, int(bool(p))))
    return ok[k]
yr = lambda d: int(d[:4]) if d and d[:4].isdigit() else None
for i in sorted(filter(None, keep)):
    if i not in A: continue
    t, o, a, b = A[i]; an[i] = len(an) + 1; s.execute("insert into act values(?,?,?,?,?,?,?)", (an[i], i, en(t)[:160], oid(o), yr(a), yr(b), cc.get(i)))
for u, d, usd, a, b in W.rows():
    if u in an and d in an: s.execute("insert into edge values(?,?,?,?,null,null)", (an[u], an[d], round(usd or 0), (1 if a else 0) | (2 if b else 0)))
for u, d, usd, p, w in L.filter(pl.col("p") >= .5).select("u", "d", "usd", "p", "why").rows():
    if u in an and d in an and (u, d) not in ed: s.execute("insert into edge values(?,?,?,4,?,?)", (an[u], an[d], round(usd), round(p, 2), w))
# where each activity's own payments went; unlabelled free-text names stay unnamed (they can be private individuals), redacted stays redacted
P = c.sql("select u, rkey, any_value(rkind) kind, bool_or(rpub) pub, ending, sum(v) usd from txu group by 1,2,5 having sum(v)>0 qualify row_number() over (partition by u order by sum(v) desc)<=6").pl()
for u, k, kd, pub, e, usd in P.rows():
    named = k and k != "redacted" and (pub or (kd not in (None, "generic")))
    if u in an: s.execute("insert into pay values(?,?,?,?)", (an[u], oid(k) if named else None, e, round(usd)))
s.executescript("create index eu on edge(u); create index ed on edge(d); create index pn on pay(n); create virtual table ft using fts5(title, org, id, content='', tokenize='unicode61 remove_diacritics 2', detail=none);")
s.execute("insert into ft(rowid,title,org,id) select a.n, a.title, o.name, a.id from act a join org o on o.k=a.o"); s.execute("insert into ft(ft) values('optimize')"); s.commit(); s.execute("vacuum"); s.close()
print("trace db", len(an), "activities", round(db.stat().st_size / 1e6), "MB")
