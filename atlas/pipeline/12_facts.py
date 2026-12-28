"""Every headline number used on the site and in the post, computed in one place -> facts.json."""
import json, re, numpy as np, polars as pl
from common import connect, save, OUT
c = connect(); F = {}
countries = {r[0].upper() for r in c.sql("select distinct codename from recipientcountry where codename is not null").pl().rows()}
def fix(k, n, kind, pub):
    if pub: return kind
    m = re.sub(r"comma\b.*", "", (n or "").upper()).strip(); m = re.sub(r"^[A-Z]{2}: ", "", m)
    if kind == "generic" and (any(m == x or m == x.split(" (")[0] for x in countries) or m in ("KOSOVO", "PALESTINIAN TERRITORY", "WEST BANK AND GAZA") or re.match(r"(MINISTRY|MINIST[EÈ]RE|MINISTERIO|REP[UÚ]BLICA|REPUBLIC|GOVERNMENT) (OF|DE|DU|DES)\b", m) or m.endswith("SOVEREIGN")): return "recipient_gov"
    return kind
L = c.sql("select * from org_labels").pl(); L = L.with_columns(kind=pl.Series([fix(k, n, d, p) for k, n, d, p in zip(L["key"], L["name"], L["kind"], L["publishes"])])); L.write_parquet(OUT / "org_labels.parquet"); c = connect()
# universe: disbursements since 2018 less currency slips (dropped in 06), security assistance, ledger journals, and the
# World Bank trust-fund feed's copies of projects that are also in the World Bank's own feed
save(c, """select x.*, l.kind rkind, l.home, l.name rname2, case when cat in ('linked','linked_repaired','linked_back') then 'followed' when cat='publisher_unlinked' then 'unjoined'
     when cat='identified' then 'offmap' when cat='named_only' then 'nameonly' when cat='blank' then 'nobody' else cat end ending
  from tx x left join org_labels l on l.key=x.rkey
  where org<>'US-GOV-7' and coalesce(rkey,'')<>'US-GOV-7' and coalesce(rkey,'')<>'name:JOURNAL TRANSACTION' and not (coalesce(rn,'') ilike 'journal transaction%')
   and not (org='XI-IATI-WBTF' and exists (select 1 from acts a where a.id=replace(x.u,'XI-IATI-WBTF-','44000-')))""", "txu")
one = lambda q: c.sql(q).pl().rows()
F["dump_date"] = "2026-12-21"; F["years"] = [2018, 2026]
F["n_activities"], F["n_publishers"] = one("select count(*), count(distinct org) from acts")[0]
F["tx_n"], F["tx_usd"] = one("select count(*), sum(v) from txu")[0]
F["endings"] = {k: dict(n=n, usd=u, pct=100 * u / F["tx_usd"]) for k, n, u in one("select ending, count(*), sum(v) from txu group by 1 order by 3 desc")}
f, un = F["endings"]["followed"]["usd"], F["endings"]["unjoined"]["usd"]; F["followed_of_linkable_pct"] = 100 * f / (f + un)
F["followed_split"] = {k: u for k, u in one("select cat, sum(v) from txu where ending='followed' group by 1")}
F["by_year"] = [dict(y=y, usd=u, followed=a, unjoined=b) for y, u, a, b in one("select y, sum(v), sum(v) filter(ending='followed'), sum(v) filter(ending='unjoined') from txu group by 1 order by 1")]
F["excl_lenders"] = dict(zip(("usd", "followed_pct"), one("select sum(v), 100*sum(v) filter(ending='followed')/sum(v) from txu join org_labels a on a.key=org where a.kind in ('donor_gov','foundation')")[0]))
# what is typed into the receiver-activity-id box
F["box"] = {k: dict(n=n, usd=u) for k, n, u in one("""select case when k.kind in ('exact','tidy','prefix','no_prefix','old_id') and a.org is distinct from b.org then 'another organisation''s activity'
   when k.kind in ('exact','tidy','prefix','no_prefix','old_id') then 'another of its own activities' when k.kind='self' then 'the same activity (itself)' when k.kind='org_id' then 'an organisation, not an activity'
   when k.kind in ('phantom','parent') then 'an activity nobody has published' else 'unrecognisable' end, sum(r.n), sum(r.usd)
   from refs r join ref_kind k on r.me=k.me and r.ref=k.ref and r.field=k.field and r.other_org is not distinct from k.other_org left join acts a on a.id=r.me left join acts b on b.id=k.target where r.field='recv' group by 1 order by 2 desc""")}
F["usaid_wrong_box"] = dict(zip(("n", "usd_spend", "usd_commit"), one("select count(*), sum(value_usd) filter(transactiontype_code='3'), sum(value_usd) filter(transactiontype_code='2') from t where prefix='usaid' and receiverorg_receiveractivityid is not null and receiverorg_ref is null")[0]))
# what moving the column recovers: payments since 2018, and never the redacted ones
F["usaid_wrong_box"]["usd_recovered"] = one("select sum(v) from txu where prefix='usaid' and ro is null and ra is not null and ending<>'redacted'")[0][0]
F["usaid_any_real"] = one("select count(*) from refs r join ref_kind k on r.me=k.me and r.ref=k.ref and r.field=k.field where r.prefix='usaid' and r.field='recv' and k.kind in ('exact','tidy','prefix','no_prefix','old_id')")[0][0]
F["graph"] = {k: v for k, v in json.loads((OUT / "graph_stats.json").read_text()).items() if k != "chains"}
ev = json.loads((OUT / "lp_eval.json").read_text()); F["model"] = ev
d = F["donors"] = []
for r in one("""select x.org, any_value(a.name), any_value(a.kind), sum(v) usd, 100*sum(v) filter(ending='followed')/sum(v), 100*sum(v) filter(ending='followed')/nullif(sum(v) filter(ending in('followed','unjoined')),0),
   100*sum(v) filter(ending='unjoined')/sum(v),100*sum(v) filter(ending='offmap')/sum(v),100*sum(v) filter(ending='nameonly')/sum(v),100*sum(v) filter(ending='nobody')/sum(v),100*sum(v) filter(ending='redacted')/sum(v),100*sum(v) filter(ending='internal')/sum(v),
   100*sum(v) filter(rkind in('local_civil','local_firm'))/sum(v) from txu x left join org_labels a on a.key=x.org group by 1 having sum(v)>2.5e8 order by usd desc"""):
    d.append(dict(zip(("key","name","kind","usd","followed","of_linkable","unjoined","offmap","nameonly","nobody","redacted","internal","local"), [x if not isinstance(x, float) else round(x, 3) for x in r])))
F["kinds"] = {str(k): u for k, u in one("select coalesce(rkind, ending), sum(v) from txu group by 1 order by 2 desc")}
F["kinds_donor_gov"] = {str(k): u for k, u in one("select coalesce(x.rkind, ending), sum(v) from txu x join org_labels a on a.key=org where a.kind='donor_gov' group by 1 order by 2 desc")}
(OUT / "facts.json").write_text(json.dumps(F, indent=1, default=float))
print(json.dumps({k: v for k, v in F.items() if k not in ("donors", "model")}, indent=0, default=float)[:5200])
print(pl.DataFrame(d).filter(pl.col("usd") > 3e9).select("name","usd","followed","of_linkable","unjoined","nobody","redacted","local").sort("of_linkable", descending=True, nulls_last=True).head(22).to_pandas().round(1).to_string(max_colwidth=40))
