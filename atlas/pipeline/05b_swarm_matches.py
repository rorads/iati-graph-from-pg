"""Turn the swarm's publisher matches into name -> publisher rules for 03_orgs.py (then rerun 03 onwards)."""
import json, glob, importlib.util, sys, re
from common import OUT
src = open("pipeline/03_orgs.py").read(); ns = {}; exec(src[src.index("import re"):src.index("pubs = c.sql")].replace("from common import connect, OUT\nc = connect()", ""), ns); nname = ns["nname"]
rows = [json.loads(l) for l in open(OUT / "swarm_orgs.jsonl")]; out, show = {}, []
for f in glob.glob(str(OUT / "swarm_orgs/*.json")):
    for x in json.load(open(f))["out"]["items"]:
        r = rows[x["id"]]
        if not (0 <= x["match"] < len(r["cand"])) or not x["sure"] or x["kind"] == "generic": continue
        k, name, sc = r["cand"][x["match"]]; nn = nname(r["name"])
        # ministries share names across countries ("Ministry of Economy and Finance"), so those need a near-exact match
        if len(nn) < 4 or (x["kind"] in ("recipient_gov", "donor_gov") and (sc < .7 or nn.startswith(("MINISTRY", "MINISTERE", "MINISTERIO"))) and "ENABEL" not in nn and not nn.startswith("FCDO")): continue
        out[nn] = k; show.append((r["usd"] or 0, r["name"], name, sc, x["kind"]))
(OUT / "llm_org_match.json").write_text(json.dumps(out, indent=0))
show.sort(reverse=True); print(len(out), "matches, $bn", sum(s[0] for s in show) / 1e9)
if "-v" in sys.argv: [print(f"{u/1e6:8.0f}m {a[:58]:58s} => {b[:52]:52s} {s} {k}") for u, a, b, s, k in show[:70]]; print("--- lowest similarity"); [print(f"{u/1e6:8.0f}m {a[:58]:58s} => {b[:52]:52s} {s} {k}") for u, a, b, s, k in sorted(show, key=lambda t: t[3])[:30]]
