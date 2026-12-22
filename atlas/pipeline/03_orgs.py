"""Resolve every provider / receiver / participant to one organisation key.

key = publisher ref if the organisation publishes to IATI, else its best-known identifier, else 'name:<normalised name>'.
Receivers marked as redacted by the publisher are given the single key 'redacted' and are never resolved further.
"""
import re, collections, unicodedata, json, pathlib
import polars as pl
from common import connect, OUT
c = connect()
REDACT = re.compile(r"redact", re.I)
LANG = re.compile(r"^(?:[A-Z]{2}|DEFAULT):\s*")
STOP = {"INC","LTD","LIMITED","LLC","THE","OF","AND","FOR","CO","CORP","CORPORATION","COMPANY","PLC","GMBH","EV","E","V","INCORPORATED","LLP","A","B","S"}
def nname(s):
    if not s: return ""
    s = LANG.sub("", s.split(" DEFAULT:")[0].split(" EN: ")[0].strip())
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper()
    s = re.sub(r"\(.*?\)", " ", s).replace("PROGRAMME", "PROGRAM").replace("ORGANISATION", "ORGANIZATION").replace("CENTRE", "CENTER")
    w = [x for x in re.sub(r"[^A-Z0-9]+", " ", s).split() if x not in STOP]
    return " ".join(w)
nid = lambda s: re.sub(r"[^A-Z0-9]", "", s.upper()) if s else ""

pubs = c.sql("select org, mode(org_name) nm, mode(org_type) ty, count(*) n, mode(prefix) prefix from acts where org is not null and coalesce(secondary,'f')='f' group by 1").pl().rows()
allp = c.sql("select org, mode(org_name) nm, mode(org_type) ty, count(*) n, mode(prefix) prefix from acts where org is not null group by 1").pl().rows()
pub = {r[0]: r for r in allp}
idx = {}
for r in sorted(allp, key=lambda r: r[3]):
    for v in {nid(r[0]), re.sub(r"^XMDAC", "", nid(r[0]))}:
        if len(v) >= 3 or v == nid(r[0]): idx[v] = r[0]
# Same organisation, different code. Hand-checked against the names used with each code.
ALIAS = {"GB-1":"GB-GOV-1","XM-DAC-12-1":"GB-GOV-1","GB-10":"GB-GOV-10","US-1":"US-GOV-11","US-USAGOV":"US-GOV-11","XM-DAC-302-1":"US-GOV-1",
 "XM-DAC-44000":"44000","XM-DAC-44002":"44000","XM-DAC-44001":"44000","44001":"44000","44002":"44000","XM-DAC-47045":"47045","XM-DAC-47122":"47122",
 "XM-DAC-41143":"XM-DAC-928","WHO":"XM-DAC-928","NL-1":"XM-DAC-7","XM-DAC-7-1":"XM-DAC-7","SE-6":"SE-0","XM-DAC-10-6":"SE-0",
 "XI-IATI-EC_DEVCO":"XI-IATI-EC_INTPA","XM-DAC-5-1":"DE-1","XM-DAC-301-1":"CA-3","XM-DAC-301-4":"CA-4","XM-DAC-801-1":"AU-5",
 "XM-DAC-8-5":"NO-BRC-971277882","XM-DAC-1601":"DAC-1601","XM-DAC-41502":"41AAA","XM-DAC-21032":"47066"}
have = set(pub)
ALIAS = {k: v for k, v in ALIAS.items() if v in have or v in idx.values()}
# reality check on what each alias is called in the data
use = c.sql("""with u as (
  select receiverorg_ref ref, receiverorg_narrative nm, value_usd v from t where transactiontype_code in ('3','4')
  union all select receiverorg_receiveractivityid, receiverorg_narrative, value_usd from t where prefix in ('usaid','iadb') and receiverorg_receiveractivityid is not null
  union all select providerorg_ref, providerorg_narrative, value_usd from t where transactiontype_code='1'
  union all select ref, narrative, null from participatingorg)
  select ref, nm, count(*) n, sum(abs(v)) usd from u where not coalesce(nm,'') ilike '%redact%' and (ref is not null or nm is not null) group by 1,2""").pl().rows()
names_for = collections.defaultdict(collections.Counter); refs_for = collections.defaultdict(collections.Counter)
# OECD CRS channel codes that name a category ("Donor country-based NGO"), not an organisation
CATEGORY = re.compile(r"^(XMDAC)?([1-9]\d000|1100[1-4]|1200[1-4]|2[123]50\d|XMDAC41305|41305)$")
def canon(ref):
    if not ref or CATEGORY.match(nid(ref)) and nid(ref) not in ("XMDAC44000", "44000"): return None
    r = ref.strip()
    if r in pub: return r
    if r in ALIAS: return ALIAS[r]
    return idx.get(nid(r))
for ref, nm, n, usd in use:
    k = canon(ref) or (nid(ref) if ref and not CATEGORY.match(nid(ref)) and len(nid(ref)) >= 4 and re.search(r"\d", ref) else None)
    if k and nm:
        names_for[k][nm] += n; refs_for[nname(nm)][k] += n
pubname = {}
for r in allp:
    k = nname(r[1])
    if len(k) >= 3: pubname.setdefault(k, r[0])
def learned(nn):
    ct = refs_for.get(nn)
    if not ct or len(nn) < 5: return None
    (k, n), tot = ct.most_common(1)[0], sum(ct.values())
    return k if n >= 5 and n / tot >= .8 else None
llm = OUT / "llm_org_match.json"
extra = json.loads(llm.read_text()) if llm.exists() else {}

GENERIC = {"", "UNKNOWN", "OTHER", "NOT AVAILABLE", "NA", "N", "MULTIPLE", "VARIOUS", "UNSPECIFIED", "TO BE CONFIRMED", "NONE", "NULL", "NAN", "DONOR GOVERNMENT", "GOVERNMENTAL", "UNITED NATIONS", "UNDISCLOSED", "CONFIDENTIAL"}
def resolve(ref, nm):
    if nm and REDACT.search(nm): return "redacted", "redacted"
    k = canon(ref)
    if k: return k, "publisher_ref"
    nn = nname(nm)
    if nn in pubname and nn not in GENERIC: return pubname[nn], "publisher_name"
    l = learned(nn)
    if nn in extra: return extra[nn], "llm_match"
    if l and l in pub: return l, "learned_name"
    r = nid(ref)
    if CATEGORY.match(r): r = ""
    if len(r) >= 4 and re.search(r"\d", r): return r, "other_ref"
    if l: return l, "learned_name"
    if nn and nn not in GENERIC: return "name:" + nn, "name_only"
    return None, "blank"

pairs = c.sql("""
  select distinct * from (
   select receiverorg_ref ref, receiverorg_narrative nm from t union select providerorg_ref, providerorg_narrative from t
   union select ref, narrative from participatingorg
   union select receiverorg_receiveractivityid, receiverorg_narrative from t where receiverorg_ref is null and receiverorg_receiveractivityid is not null)""").pl().rows()
rows = [(a, b, *resolve(a, b)) for a, b in pairs]
pl.DataFrame(rows, schema=["ref", "nm", "key", "how"], orient="row").write_parquet(OUT / "org_map.parquet")
lab = {}
for ref, nm, k, how in rows:
    if k and k not in pub and k != "redacted" and nm:
        lab.setdefault(k, collections.Counter())[LANG.sub("", nm)] += names_for.get(k, {}).get(nm, 1)
out = [(r[0], LANG.sub("", (r[1] or r[0]).split(" DEFAULT:")[0]).strip(), r[2], r[3], r[4], True) for r in allp]
out += [(k, v.most_common(1)[0][0], None, 0, None, False) for k, v in lab.items()]
pl.DataFrame(out, schema=["key", "name", "type", "n_acts", "prefix", "publishes"], orient="row").write_parquet(OUT / "orgs.parquet")
c = connect()
print(c.sql("select how, count(*) n, count(distinct key) keys from org_map group by 1 order by 2 desc").df())
print("alias check"); 
for a, k in list(ALIAS.items()): print(f"  {a:18s}-> {k:18s} {pub.get(k,[None,'?'])[1]!s:.45} | used as: {[n for n,_ in collections.Counter({nm:n for r,nm,n,_ in use if r==a and nm}).most_common(1)]}")
