"""Check the numbers written into site/index.html (and any other file given) against the computed facts."""
import json, sys, re, pathlib
from common import OUT
F = json.loads((OUT / "facts.json").read_text()); L = json.loads((OUT / "links_eval.json").read_text()); M = F["model"]; G = F["graph"]
X = json.loads((pathlib.Path(__file__).parents[1] / "site/data/exposure.json").read_text())
deep = lambda h: sum(v for k, v in G["hops"].items() if int(k) >= h); o4 = dict(map(tuple, G["origins"]["4"]))
uk = sum(v for k, v in o4.items() if k.startswith("UK")); nl = sum(v for k, v in o4.items() if "Netherlands" in k)
box = {k: v["n"] for k, v in F["box"].items()}; f = F["endings"]["followed"]
claims = {
 "total": f"${F['tx_usd']/1e12:.1f} trillion", "followed pct": f"{f['pct']:.1f}%", "joinable pct": f"{F['followed_of_linkable_pct']:.1f}%", "activities": f"{F['n_activities']:,}", "publishers": f"{F['n_publishers']:,}",
 "deep trails": f"{deep(4)} activities", "uk": f"UK ({uk})", "nl": f"Netherlands ({nl})", "box total": f"{round(sum(box.values())/1000):,}k", "wrong box": f"{F['usaid_wrong_box']['n']:,}", "wrong box usd": f"${F['usaid_wrong_box']['usd_recovered']/1e9:.0f} billion",
 "hit@1": f"{100*M['by receiving organisation']['hit1']:.0f}%", "text only": f"{100*M['baseline_text_hit1']:.0f}%", "share with counterpart": f"1 in {1/L['pi']:.1f}", "probable links": f"{L['probable']['n']:,}", "probable usd": f"${L['probable']['usd']/1e9:.1f} billion",
 "probable p": f"{100*L['probable']['mean_p']:.0f}%", "lifted pct": f"{100*(f['usd']+L['probable']['usd'])/F['tx_usd']:.1f}%", "exposure test orgs": str(sum(b['n'] for b in X['bands'])),
 "exam at .5": f"{100*L['curve'][0]['test_precision']:.0f}%", "real at .5": f"{100*L['curve'][0]['real_precision']:.0f}%", "said by receiver": f"{100*F['followed_split']['linked_back']/f['usd']:.0f}%", "govt+foundations followed": f"{F['excl_lenders']['followed_pct']:.1f}%",
 "bands": " ".join(f"{100*b['median']:.0f}%" for b in X["bands"]), "endings": " ".join(f"{k}={v['pct']:.1f}%/{v['usd']/1e9:.0f}bn" for k, v in F["endings"].items())}
for p in sys.argv[1:] or [str(pathlib.Path(__file__).parents[1] / "site/index.html")]:
    t = re.sub(r"<[^>]+>", "", pathlib.Path(p).read_text()); print("\n" + p)
    for k, v in claims.items(): print(f"  {'found  ' if v in t else 'not in text'} {k}: {v}")
