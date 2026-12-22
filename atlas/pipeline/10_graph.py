"""Mine the activity graph: chain lengths, longest cross-organisation relays, loops, hubs."""
import collections, json, numpy as np, polars as pl, igraph as ig
from common import connect, OUT
c = connect()
E = c.sql("select up, down, up_org, down_org, usd, repaired, said_up, said_down from edges").pl()
fam = c.sql("select id, parent from family").pl()
ids = pl.concat([E["up"], E["down"]]).unique().to_list(); ix = {i: k for k, i in enumerate(ids)}
# same row order for the weights below
G = ig.Graph(n=len(ids), edges=[(ix[a], ix[b]) for a, b in zip(E["up"], E["down"])], directed=True)
org = {**dict(zip(E["up"], E["up_org"])), **dict(zip(E["down"], E["down_org"]))}
R = {"nodes": G.vcount(), "edges": G.ecount(), "cross_org_edges": int((E["up_org"] != E["down_org"]).sum())}
wc = G.connected_components("weak"); sz = sorted(wc.sizes(), reverse=True); R["components"] = len(sz); R["largest"] = sz[:5]
scc = [s for s in G.connected_components("strong") if len(s) > 1]; R["loops"] = len(scc); print(R)
print("loops:", collections.Counter(len(s) for s in scc))
cross = [s for s in scc if len({org[ids[v]] for v in s}) > 1]; print("cross-org loops", len(cross)); R["cross_org_loops"] = len(cross)
for s in sorted(cross, key=len, reverse=True)[:8]: print("  ", [ids[v] for v in s][:6])
# break loops by dropping the weakest-evidence edges (no money recorded, then smallest), then find longest paths
# counted in organisations (hops within one publisher are free)
wt = [1 + 5 * bool(im) + 3 * (bool(a) and bool(b)) + np.log10(1 + max(u or 0, 0)) for im, a, b, u in c.sql("select in_money, said_up, said_down, usd from edges").pl().rows()]
drop = G.feedback_arc_set(wt, "ip" if G.vcount() < 100 else "eades"); D = G.copy(); D.delete_edges(drop); R["edges_dropped_for_loops"] = len(drop)
corg = [org[i] for i in ids]; rep = ids
order = D.topological_sorting(); best = np.zeros(D.vcount(), int); prev = np.full(D.vcount(), -1)
for v in order:
    for w in D.successors(v):
        s = best[v] + (corg[v] != corg[w])
        if s > best[w]: best[w], prev[w] = s, v
R["hops"] = {int(k): int(v) for k, v in sorted(collections.Counter(best.tolist()).items())}; print("hand-offs from the first known source:", R["hops"], "dropped", len(drop))
nm = dict(c.sql("select key, name from orgs where publishes").pl().rows()); ti = dict(c.sql("select id, title from acts").pl().rows())
seen, chains = set(), []
for v in np.argsort(-best)[:4000]:
    path, x = [], int(v)
    while x >= 0: path.append(x); x = int(prev[x])
    path = path[::-1]; key = tuple(corg[p] for p in path)
    if key in seen or len(set(key)) < best[v] + 1: continue
    seen.add(key); chains.append((int(best[v]), [(rep[p], corg[p]) for p in path]))
    if len(chains) >= 60: break
for h, p in chains[:14]: print(h, " > ".join(f"{(nm.get(o) or o)[:26]}" for _, o in p), "|", p[-1][0])
json.dump({**R, "chains": [[h, [(i, nm.get(o, o), ti.get(i)) for i, o in p]] for h, p in chains]}, open(OUT / "graph_stats.json", "w"), indent=1)
src = np.arange(D.vcount())
for v in order:
    if prev[v] >= 0: src[v] = src[prev[v]]
o3 = {h: collections.Counter(nm.get(corg[src[v]], corg[src[v]]) for v in range(D.vcount()) if best[v] >= h) for h in (1, 2, 3, 4)}
for h in (2, 3, 4): print("depth >=", h, sum(o3[h].values()), o3[h].most_common(6))
S = json.loads((OUT / "graph_stats.json").read_text()); S["origins"] = {h: v.most_common(12) for h, v in o3.items()}; (OUT / "graph_stats.json").write_text(json.dumps(S, indent=1))
pl.DataFrame({"id": ids, "hops": best, "source": [ids[s] for s in src]}).write_parquet(OUT / "depth.parquet")
