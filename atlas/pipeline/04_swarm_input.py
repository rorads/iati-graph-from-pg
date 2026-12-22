"""Build the list of receiving organisations for the Haiku swarm to label (kind, home country, publisher match)."""
import polars as pl, numpy as np, re, json
from common import connect, OUT
from model2vec import StaticModel
c = connect()
df = c.sql("""
 with x as (select coalesce(receiverorg_ref, receiverorg_receiveractivityid) ref, receiverorg_narrative nm, abs(value_usd) v, prefix, _link_activity a from t
    where transactiontype_code in ('3','4') and y between 2018 and 2026 and (receiverorg_ref is not null or receiverorg_narrative is not null)),
 k as (select m.key, x.* from x join org_map m on m.ref is not distinct from x.ref and m.nm is not distinct from x.nm where m.key is not null and m.key<>'redacted'),
 rc as (select _link_activity a, mode(code) cc from recipientcountry group by 1),
 g as (select key, sum(v) usd, count(*) n, mode(nm) nm, mode(k.ref) ref, mode(prefix) payer, mode(cc) cc, count(distinct cc) ncc from k left join rc using(a) group by 1)
 select g.*, o.publishes, o.type from g left join orgs o using(key) order by usd desc nulls last""").pl()
tot = df["usd"].sum(); print(len(df), "orgs", tot / 1e9)
cum = (df["usd"].cum_sum() / tot).to_numpy()
for q in (.8, .9, .95, .98, .99): print(q, int((cum < q).sum()))
from sklearn.feature_extraction.text import TfidfVectorizer
top = df.head(10600)
pubs = c.sql("select key, name from orgs where publishes").pl()
clean = lambda s: re.sub(r"\s+", " ", re.sub(r"^(EN|FR|ES|DE):\s*", "", s or "")).strip()
vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), sublinear_tf=True)
P = vec.fit_transform([clean(n).lower() for n in pubs["name"]]); Q = vec.transform([clean(n).lower() for n in top["nm"]])
S = (Q @ P.T).tocsr(); keys, names = pubs["key"].to_list(), [clean(n) for n in pubs["name"]]
rows = []
for i, r in enumerate(top.iter_rows(named=True)):
    row = S[i]; o = np.argsort(-row.data)[:4]
    cand = [] if r["publishes"] else [(keys[row.indices[j]], names[row.indices[j]], round(float(row.data[j]), 2)) for j in o if row.data[j] > .35]
    rows.append(dict(i=i, key=r["key"], name=clean(r["nm"])[:140], ref=r["ref"], payer=r["payer"], cc=r["cc"], ncc=r["ncc"], usd=r["usd"], n=r["n"],
                     publishes=bool(r["publishes"]), known_type=r["type"], cand=cand))
(OUT / "swarm_orgs.jsonl").write_text("\n".join(json.dumps(r) for r in rows))
print("written", len(rows), "with candidates", sum(bool(r["cand"]) for r in rows), "known type", sum(r["known_type"] is not None for r in rows))
