"""Organisation-level money network and who depends on whom, directly and through intermediaries."""
import json, glob, numpy as np, polars as pl, scipy.sparse as sp, scipy.sparse.linalg as sla
from common import connect, OUT
c = connect(); Y0, Y1 = 2022, 2024
# labels: swarm for receivers, publisher's own type as fallback
rows = [json.loads(l) for l in open(OUT / "swarm_orgs.jsonl")]; lab = {}
for f in glob.glob(str(OUT / "swarm_orgs/*.json")):
    for x in json.load(open(f))["out"]["items"]: r = rows[x["id"]]; lab[r["key"]] = (x["kind"], x["home"], r["name"])
OWN = {"10":"donor_gov","11":"donor_gov","15":"donor_gov","21":"intl_ngo","22":"local_civil","23":"local_civil","24":"local_civil","40":"multilateral","60":"foundation","70":"intl_firm","71":"intl_firm","72":"intl_firm","73":"local_firm","80":"research","30":"multilateral","90":"generic"}
O = {k: (n, t, p) for k, n, t, p in c.sql("select key, name, type, publishes from orgs").pl().rows()}
def kind_of(k, t, p):
    k0 = lab.get(k, (None,))[0]
    if t == "60": return "foundation"
    if p and t in ("10", "11", "15"): return k0 if k0 in ("recipient_gov", "donor_gov", "multilateral", "research", "intl_ngo") else "donor_gov"  # publishers know what they are
    return k0 or OWN.get(t)
L = [(k, n, kind_of(k, t, p), lab.get(k, (0, None))[1], p) for k, (n, t, p) in O.items()]
pl.DataFrame(L, schema=["key","name","kind","home","publishes"], orient="row").write_parquet(OUT / "org_labels.parquet"); c = connect()
# security assistance (State -> Department of Defense, and DoD itself) is not aid; journals are not organisations
F = c.sql(f"""select org a, rkey b, y, sum(v) usd from tx where rkey is not null and rkey not in ('redacted','name:JOURNAL TRANSACTION') and org<>rkey and org<>'US-GOV-7' and rkey<>'US-GOV-7'
   group by 1,2,3 having sum(v)>0""").pl(); F.write_parquet(OUT / "org_flows.parquet")
B = F.filter(pl.col("y").is_between(Y0, Y1)).group_by("a", "b").agg(pl.col("usd").sum() / (Y1 - Y0 + 1))
ids = pl.concat([B["a"], B["b"]]).unique().to_list(); ix = {k: i for i, k in enumerate(ids)}; n = len(ids)
a, b, w = np.array([ix[k] for k in B["a"]]), np.array([ix[k] for k in B["b"]]), B["usd"].to_numpy()
inn, out = np.bincount(b, w, n), np.bincount(a, w, n); kind = {r[0]: r[2] for r in L}
# governments and foundations spend their own money; everyone else spends what came in, topped up by own funds if more went out
# lending banks lend largely borrowed capital, so their payers' shares are not passed on to borrowers
BANKS = {"44000","XM-DAC-46004","XI-IATI-IADB","XM-DAC-46025","XM-DAC-46002","XI-IATI-EBRD","XM-DAC-46007","XM-DAC-41108","XM-DAC-42004","XM-DAC-903","XM-DAC-46015","XM-DAC-46026"}
spend = dict(c.sql(f"select reportingorg_ref, sum(value_usd)/{Y1-Y0+1} from t where transactiontype_code in ('3','4') and y between {Y0} and {Y1} group by 1").pl().rows())
out = np.maximum(out, [max(spend.get(k) or 0, 0) for k in ids])  # include money spent directly, not only passed on
isrc = np.array([kind.get(k) in ("donor_gov", "foundation") for k in ids]); bank = np.array([k in BANKS for k in ids]); pool = np.where(isrc, 1.0, np.maximum(inn, out)); pool[pool == 0] = 1
M = sp.csr_matrix((np.where(isrc[b] | bank[a], 0, w / pool[b]), (b, a)), shape=(n, n))      # share of b's pool that came from a
lu = sla.splu(sp.csc_matrix(sp.eye(n) - .999 * M))
def exposure(srcs):  # share of each organisation's pool that starts with these funders
    e = np.zeros(n); e[[ix[s] for s in srcs if s in ix]] = 1; return lu.solve(e)
US = [k for k in ids if k.startswith("US-GOV")]; DONORS = {"US": US}
tot = exposure(US); m2 = M.copy(); d = np.zeros(n); usi = [ix[s] for s in US]; d = np.asarray(m2[:, usi].sum(axis=1)).ravel()
GROUPS = {"United States": lambda k: k.startswith("US-GOV"), "United Kingdom": lambda k: k.startswith("GB-GOV"), "Germany": lambda k: k in ("DE-1",) or k.startswith("XM-DAC-5-"),
 "European Union": lambda k: k.startswith("XI-IATI-EC_"), "Sweden": lambda k: k == "SE-0", "Netherlands": lambda k: k.startswith("XM-DAC-7"), "Norway": lambda k: k == "NO-BRC-971277882",
 "Canada": lambda k: k in ("CA-3", "CA-4"), "Denmark": lambda k: k == "XM-DAC-3-1", "Australia": lambda k: k == "AU-5", "Belgium": lambda k: k == "XM-DAC-2-10", "Gates Foundation": lambda k: k == "DAC-1601"}
EX = {g: (exposure([k for k in ids if f(k)]), np.asarray(M[:, [ix[k] for k in ids if f(k)]].sum(axis=1)).ravel()) for g, f in GROUPS.items()}
pl.DataFrame({"key": ids, "in_usd": inn, "pool": np.where(isrc, out, pool), **{f"t_{g}": v[0] for g, v in EX.items()}, **{f"d_{g}": v[1] for g, v in EX.items()}}).write_parquet(OUT / "exposure_all.parquet")
print({g: round(float((v[0] * inn).sum() / 1e9), 1) for g, v in EX.items()})
df = pl.DataFrame({"key": ids, "in_usd": inn, "out_usd": out, "us_direct": d, "us_total": tot}).join(pl.DataFrame(L, schema=["key","name","kind","home","publishes"], orient="row"), on="key").filter(~pl.col("key").str.starts_with("US-GOV"))
df.write_parquet(OUT / "us_exposure.parquet")
print(df.filter(pl.col("in_usd") > 2e8).with_columns(hidden=pl.col("us_total") - pl.col("us_direct")).sort("hidden", descending=True).head(15).select("name","kind","in_usd","us_direct","us_total").to_pandas().round(2).to_string(max_colwidth=45))
print(df.filter((pl.col("in_usd") > 2e8)).sort("us_total", descending=True).head(15).select("name","kind","in_usd","us_direct","us_total").to_pandas().round(2).to_string(max_colwidth=45))
# did it come true? receipts from everyone, 2025 against the 2022-24 average, for organisations several payers report on
Y = F.filter((pl.col("y") == 2025)).group_by("b").agg(pl.col("usd").sum().alias("in25")).rename({"b": "key"})
N = B.group_by("b").agg(pl.len().alias("payers")).rename({"b": "key"})
z = df.join(Y, on="key", how="left").join(N, on="key").filter((pl.col("in_usd") > 2e7) & (pl.col("payers") >= 4)).with_columns(chg=pl.col("in25").fill_null(0) / pl.col("in_usd") - 1)
from scipy.stats import spearmanr
print(len(z), "orgs; rank correlation of change 2025 with direct", spearmanr(z["us_direct"], z["chg"]), "total", spearmanr(z["us_total"], z["chg"]))
print(z.with_columns(band=pl.col("us_total").cut([.05, .2, .4, .6])).group_by("band").agg(pl.len(), pl.col("chg").median(), (pl.col("in25").sum() / pl.col("in_usd").sum() - 1).alias("weighted")).sort("band"))
z.write_parquet(OUT / "us_check.parquet")
