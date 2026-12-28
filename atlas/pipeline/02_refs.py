"""Collect the activity-to-activity references in IATI and work out what each one really points at.

Two groups of fields. The first four (recv, prov, part_fund, part_impl) are where IATI asks for the other side of a payment.
The rest are weaker places the same link turns up; they only add links, so one that contradicts the first group is dropped
(`reversed`). Looked at and left out, because they don't say who paid whom: the accountable role and receiver ids on incoming
funds (often the wrong way round), and related activities that are siblings, co-funded or reported by a third party.

A reference is raw text in a field meant to hold another activity's identifier. For each distinct
(raw reference, declaring activity) we try, in order:
  exact       the identifier exists
  self        it is the declaring activity's own identifier
  tidy        exists once case, spaces and punctuation are ignored
  org_id      it is an organisation identifier, not an activity (the wrong field was filled in)
  prefix      exists once a stale or alternative organisation prefix is swapped (learned from the data)
  no_prefix   exists once the counterparty's prefix is added
  old_id      a published activity lists it as another identifier of its own
  parent      no such activity, but published activities sit underneath it (e.g. programme vs component)
  phantom     well-formed, belongs to a known publisher, not published
  unknown     none of the above
  reversed    a weaker field that says the opposite of a stronger one
  same_body   one organisation publishing under two identifiers, not a hand-off
"""
import re, collections
import polars as pl
from common import connect, save, OUT
c = connect()

# one row per activity id, latest version wins (as in the 2025 dbt model)
print("activities", save(c, """
  select iatiidentifier id, any_value(prefix) prefix, any_value(reportingorg_ref) org, any_value(reportingorg_narrative) org_name,
         any_value(reportingorg_type) org_type, any_value(title_narrative) title, any_value(activitystatus_code) status,
         any_value(coalesce(actualstart, plannedstart)) start_date, any_value(coalesce(actualend, plannedend)) end_date,
         any_value(hierarchy) hierarchy, any_value(reportingorg_secondaryreporter) secondary, any_value(collaborationtype_code) collab
  from (select * from activity where iatiidentifier is not null
        qualify row_number() over (partition by iatiidentifier order by lastupdateddatetime desc nulls last, dataset desc)=1)
  group by 1""", "acts"))

# every reference, oriented so money runs up -> down
print("refs", save(c, """
  select 'recv' field, iatiidentifier me, receiverorg_receiveractivityid ref, receiverorg_ref other_org, prefix, count(*) n,
         sum(value_usd) filter (transactiontype_code in ('3','4')) usd, sum(value_usd) filter(transactiontype_code='2') commit_usd,
         min(y) y0, max(y) y1, 'down' dir
    from t where receiverorg_receiveractivityid is not null and transactiontype_code in ('2','3','4') group by all
  union all
  select 'prov', iatiidentifier, providerorg_provideractivityid, providerorg_ref, prefix, count(*),
         sum(value_usd) filter (transactiontype_code='1'), sum(value_usd) filter(transactiontype_code='11'), min(y), max(y), 'up'
    from t where providerorg_provideractivityid is not null and transactiontype_code in ('1','11','13') group by all
  union all
  select 'part_fund', iatiidentifier, activityid, ref, prefix, count(*), null, null, null, null, 'up'
    from participatingorg where activityid is not null and role='1' group by all
  union all
  select 'part_impl', iatiidentifier, activityid, ref, prefix, count(*), null, null, null, null, 'down'
    from participatingorg where activityid is not null and role='4' group by all
  -- weaker fields. No dollar values: a payer named on someone's outgoing payment isn't the size of the hand-off to them.
  union all
  select case when trim(transactiontype_code) in ('2','3','4') then 'prov_out' else 'prov_other' end, iatiidentifier, providerorg_provideractivityid, providerorg_ref, prefix, count(*), null, null, min(y), max(y), 'up'
    from t where providerorg_provideractivityid<>iatiidentifier and coalesce(transactiontype_code,'') not in ('1','11','13') group by all
  union all
  select 'part_ext', iatiidentifier, activityid, ref, prefix, count(*), null, null, null, null, 'up'
    from participatingorg where activityid<>iatiidentifier and role='3' group by all
  union all
  select 'plan_prov', iatiidentifier, providerorg_provideractivityid, providerorg_ref, prefix, count(*), null, null, null, null, 'up'
    from planneddisbursement where providerorg_provideractivityid<>iatiidentifier group by all
  union all
  select 'plan_recv', iatiidentifier, receiverorg_receiveractivityid, receiverorg_ref, prefix, count(*), null, null, null, null, 'down'
    from planneddisbursement where receiverorg_receiveractivityid<>iatiidentifier group by all
  union all  -- parents and children in the same organisation are its own hierarchy: see `family` in 06
  select if(r.type='1','rel_parent','rel_child'), r.iatiidentifier, r.ref, null, r.prefix, count(*), null, null, null, null, if(r.type='1','up','down')
    from relatedactivity r join acts a on a.id=r.iatiidentifier left join acts b on b.id=r.ref
    where r.type in ('1','2') and r.ref<>r.iatiidentifier and (b.id is null or a.org is distinct from b.org) group by all""", "refs"))
STRONG = {"recv", "prov", "part_fund", "part_impl"}
SAME_BODY = [{"XM-DAC-69-1", "FI-3"}]  # Finland's foreign ministry

acts = c.sql("select id, org from acts").pl()
ids = acts["id"].to_list(); org_of = dict(zip(ids, acts["org"].to_list())); idset = set(ids)
norm = lambda s: re.sub(r"[^A-Z0-9]", "", s.upper())
bynorm = collections.defaultdict(list)
for i in ids: bynorm[norm(i)].append(i)

# organisation identifiers: publishers, org files, and anything used as an org ref 5+ times
orgs = {r[0] for r in c.sql("""select distinct org from acts where org is not null union select distinct organisationidentifier from organisation where organisationidentifier is not null
   union select ref from (select receiverorg_ref ref, count(*) n from t group by 1 union all select providerorg_ref, count(*) from t group by 1 union all select ref, count(*) from participatingorg group by 1)
   where ref is not null group by 1 having sum(n)>=5""").fetchall()}
orgnorm = {norm(o) for o in orgs if len(norm(o)) > 3}
pubs = {o for o in acts["org"].unique().to_list() if o}
pubnorm = sorted({norm(p) for p in pubs if len(norm(p)) >= 4}, key=len, reverse=True)
orgre = re.compile(r"^(US-(EIN|GOV|DUNS)-[\d-]+[A-Z]?|XM-DAC-\d+(-\d+)?|XM-OCHA-[A-Z]+\d+|GB-(CHC|COH|GOV|SC|NIC)-?[A-Z]*\d+|[A-Z]{2}-\d{1,2})$", re.I)

# suffix index for learning prefix rewrites: everything after the publisher's own ref
sfx = collections.defaultdict(list)
for i in ids:
    o = org_of[i]
    s = i[len(o):] if o and i.startswith(o) else re.sub(r"^[A-Za-z]{2}-[A-Za-z]+-[A-Za-z0-9]+-", "", i)
    s = norm(s)
    if len(s) >= 5 and re.search(r"\d", s): sfx[s].append(i)

refs = c.sql("select distinct me, ref, other_org, field, dir from refs order by all").pl().rows()
# other identifiers each activity gives itself: old ones, and its number in another system
aka = collections.defaultdict(set)
for i, r in c.sql("select distinct iatiidentifier, ref from otheridentifier where iatiidentifier is not null and length(ref)>=8").pl().rows(): aka[norm(r)].add(i)
def tails(ref):
    parts = re.split(r"[-/ _:]", ref.strip())
    for k in range(1, min(6, len(parts))):
        tail = norm("".join(parts[k:]))
        if len(tail) >= 5 and re.search(r"\d", tail): yield norm("".join(parts[:k])), tail

def first(ref, me):
    r = ref.strip()
    if ref in idset: return ("self", me) if ref == me else ("exact", ref)
    n = norm(r)
    if n == norm(me): return "self", me
    if n in bynorm and len(bynorm[n]) == 1: return "tidy", bynorm[n][0]
    if r in orgs or n in orgnorm or orgre.match(r): return "org_id", None
    return None

# pass 1: learn prefix rewrites (bad prefix -> publisher) from unique suffix hits
votes, distinct = collections.defaultdict(lambda: collections.defaultdict(set)), collections.defaultdict(set)
todo = {r[1] for r in refs if first(r[1], r[0]) is None}
for ref in todo:
    for bad, tail in tails(ref):
        distinct[bad].add(ref)
        hit = sfx.get(tail, [])
        if len(hit) == 1: votes[bad][org_of[hit[0]]].add(ref)
def plausible(bad, org, refset):
    # Short all-digit tails collide by chance across publishers, so those need the same country prefix.
    tl = [t for r in refset for b, t in tails(r) if b == bad]
    weak = sum(t.isdigit() and len(t) < 7 for t in tl) > len(tl) / 2
    return not weak or bad[:2] == org[:2].upper() or bad == "DK1"
rewrite = {}
for bad, v in votes.items():
    o, s = max(v.items(), key=lambda kv: len(kv[1]))
    if len(s) >= 5 and len(s) / sum(len(x) for x in v.values()) >= .8 and plausible(bad, o, s): rewrite[bad] = (o, len(s), len(distinct[bad]))
print("learned prefix rewrites:", len(rewrite)); print(sorted(((b, *r) for b, r in rewrite.items()), key=lambda x: -x[2])[:25])

children = collections.defaultdict(int)
for i in ids:
    parts = re.split(r"(?=[-/])", i)
    for k in range(2, len(parts)): children[norm("".join(parts[:k]))] += 1

def second(ref, other):
    for bad, tail in tails(ref):
        if bad in rewrite:
            hit = [i for i in sfx.get(tail, []) if org_of[i] == rewrite[bad][0]]
            if len(hit) == 1: return "prefix", hit[0]
    if other:
        h = bynorm.get(norm(other + ref))
        if h and len(h) == 1: return "no_prefix", h[0]
    n = norm(ref)
    if len(aka.get(n, ())) == 1 and (i := next(iter(aka[n]))) in idset: return "old_id", i
    hit = sfx.get(n, [])
    if len(hit) == 1 and len(n) >= 6 and other and org_of[hit[0]] == other: return "no_prefix", hit[0]
    for m in [n] + [norm(rewrite[b][0]) + t for b, t in tails(ref) if b in rewrite]:
        if children.get(m) and any(m.startswith(p) and len(m) > len(p) + 3 for p in pubnorm): return "parent", m
    if any(n.startswith(p) for p in pubnorm): return "phantom", None
    return "unknown", None

cache, rows = {}, []
for me, ref, other, field, dir_ in refs:
    a = first(ref, me)
    if a is None:
        k = (ref, other)
        if k not in cache: cache[k] = second(ref, other)
        a = cache[k]
        if a[1] == me: a = ("self", me)
    rows.append((me, ref, other, field, a[0], a[1], dir_))
GOOD = {"exact", "tidy", "prefix", "no_prefix", "old_id"}; pair = lambda r: (r[5], r[0]) if r[6] == "up" else (r[0], r[5])
said = {pair(r) for r in rows if r[3] in STRONG and r[4] in GOOD}
def check(r):
    if r[4] not in GOOD or r[0] not in org_of: return r
    if any({org_of[r[0]], org_of[r[5]]} == b for b in SAME_BODY): return (*r[:4], "same_body", *r[5:])
    if r[3] not in STRONG and pair(r)[::-1] in said: return (*r[:4], "reversed", *r[5:])
    return r
rows = [check(r)[:6] for r in rows]
pl.DataFrame(rows, schema=["me", "ref", "other_org", "field", "kind", "target"], orient="row", infer_schema_length=None).write_parquet(OUT / "ref_kind.parquet")
c = connect()
print(c.sql("""select r.field, k.kind, count(*) pairs, sum(n) n, sum(usd)/1e9 bn, count(distinct r.prefix) pubs from refs r join ref_kind k
   on r.me=k.me and r.ref=k.ref and r.other_org is not distinct from k.other_org and r.field=k.field group by 1,2 order by 1,n desc""").df().to_string())
