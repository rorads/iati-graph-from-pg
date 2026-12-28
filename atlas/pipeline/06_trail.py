"""Where does each dollar's trail go cold?

Unit: outgoing disbursements (IATI transaction type 3), 2018 onwards. For each we ask what the published data lets a
reader do next, using the paying activity's own reference AND anything the receiving side declares back.
"""
import polars as pl
from common import connect, save, OUT
c = connect()
# Implausible values, excluded from every money total (currency slips and duplicates; the activities stay in the graph)
c.execute("create or replace temp view bad as select * from (values ('imdmozambique'),('trustafrica')) v(prefix)")
# Currency slips inside otherwise sound publishers (local currency tagged as euros or dollars): a single payment by an
# NGO, firm or university above $20m and 40x that publisher's own 95th-percentile payment (or 200x its median, where it has few)
c.execute("""create or replace temp table slip as with k as (select _link, t.prefix, iatiidentifier u, transactiondate_isodate d, value_usd v, abs(value_usd) a from t join acts on acts.id=t.iatiidentifier
    where transactiontype_code='3' and y between 2018 and 2026 and value_usd is not null and org_type in ('21','22','23','24','70','71','72','73','80')), q as (select prefix, quantile_cont(a,.95) p95, median(a) med, count(*) n from k group by 1)
  select k.* from k join q using(prefix) where a>2e7 and (a>40*p95 or (n<60 and a>200*med))""")
print("currency slips dropped:"); print(c.sql("select prefix, u, d, round(v/1e6) usd_m from slip order by a desc").df().to_string())
c.sql("select _link, prefix, u, d, v from slip").pl().write_parquet(OUT / "slips.parquet")

# --- activity-to-activity edges, money running up -> down
good = "('exact','tidy','prefix','no_prefix','old_id')"
print("edges", save(c, f"""
 with r as (select r.*, k.kind, k.target from refs r join ref_kind k on r.me=k.me and r.ref=k.ref and r.field=k.field and r.other_org is not distinct from k.other_org
            where k.kind in {good} and k.target<>r.me),
 o as (select case when dir='up' then target else me end up, case when dir='up' then me else target end down,
         dir='down' said_by_up, field in ('prov','recv') in_money, kind<>'exact' repaired, coalesce(usd,0) usd, coalesce(commit_usd,0) cusd, y0, y1 from r)
 select up, down, bool_or(said_by_up) said_up, bool_or(not said_by_up) said_down, bool_or(in_money) in_money, bool_and(repaired) repaired,
   max(usd) usd, max(cusd) commit_usd, min(y0) y0, max(y1) y1, any_value(a.org) up_org, any_value(b.org) down_org
 from o join acts a on a.id=up join acts b on b.id=down group by up,down""", "edges"))
print(c.sql("select up_org=down_org same_org, repaired, count(*) n, sum(usd)/1e9 bn, count(distinct up_org) ups, count(distinct down_org) downs, avg(said_up::int) su, avg(said_down::int) sd, avg((said_up and said_down)::int) both_ends from edges group by 1,2").df())

# programme/component families: parent declared by the same publisher
print("family", save(c, """
 with p as (select iatiidentifier child, ref parent from relatedactivity where type='1' union select ref, iatiidentifier from relatedactivity where type='2')
 select child id, min(parent) parent from p join acts a on a.id=child join acts b on b.id=parent where a.org=b.org and child<>parent group by 1""", "family"))

print("tx", save(c, """
 with x as (
  select t.iatiidentifier u, t.reportingorg_ref org, t.prefix, y, transactiondate_isodate d, value_usd v, receiverorg_ref ro, receiverorg_receiveractivityid ra, receiverorg_narrative rn,
     coalesce(receiverorg_ref, receiverorg_receiveractivityid) oref
  from t where transactiontype_code='3' and y between 2018 and 2026 and value_usd is not null and t.prefix not in (select prefix from bad) and t._link not in (select _link from slip)),
 k as (select distinct me, ref, other_org, kind, target from ref_kind where field='recv'),
 e as (select distinct up, down_org from edges),
 -- fallback: receiver left blank on the transaction, but the activity names an implementing partner
 impl as (select iatiidentifier u, arg_max(key, sc) ikey, arg_max(how, sc) ihow from (
    select p.iatiidentifier, m.key, m.how, p.reportingorg_ref, (case when o.publishes then 2 when m.how='other_ref' then 1 else 0 end)*10 + (p.role='4')::int sc
    from participatingorg p join org_map m on m.ref is not distinct from p.ref and m.nm is not distinct from p.narrative left join orgs o on o.key=m.key
    where p.role in ('4','3') and m.key is not null and m.key<>p.reportingorg_ref) group by 1),
 x2 as (select x.*, coalesce(m.key, impl.ikey) rkey, coalesce(m.how, impl.ihow) how, m.key is null and impl.ikey is not null via_impl
    from x left join org_map m on m.ref is not distinct from x.oref and m.nm is not distinct from x.rn and m.key is not null left join impl on impl.u=x.u),
 j as (select x.*, k.kind, k.target, a.org torg, coalesce(o.publishes,false) rpub, o.name rname, f.parent
  from x2 x left join k on k.me=x.u and k.ref=x.ra and k.other_org is not distinct from x.ro
   left join acts a on a.id=k.target
   left join orgs o on o.key=x.rkey left join family f on f.id=x.u)
 select j.*, case
   when rkey='redacted' then 'redacted'
   when kind in ('exact','tidy','prefix','no_prefix','old_id') and torg is distinct from org and kind='exact' then 'linked'
   when kind in ('tidy','prefix','no_prefix','old_id') and torg is distinct from org then 'linked_repaired'
   when (e1.up is not null or e2.up is not null) and rkey<>org then 'linked_back'
   when rkey=org or (kind in ('exact') and torg=org) then 'internal'
   when rkey is null then 'blank'
   when rpub then 'publisher_unlinked'
   when how='name_only' then 'named_only'
   else 'identified' end cat
 from j left join e e1 on e1.up=j.u and e1.down_org=j.rkey left join e e2 on e2.up=j.parent and e2.down_org=j.rkey""", "tx"))
print(c.sql("select cat, count(*) n, sum(v)/1e9 bn, round(100*sum(v)/sum(sum(v)) over (),1) pct from tx group by 1 order by 3 desc").df())
