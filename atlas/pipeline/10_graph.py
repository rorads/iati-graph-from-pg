"""Mine the activity graph: chain lengths, longest cross-organisation relays, loops, hubs."""
import collections, json, numpy as np, polars as pl, igraph as ig
from common import connect, OUT
c = connect()
E = c.sql("select up, down, up_org, down_org, usd, repaired, said_up, said_down, in_money from edges order by up, down").pl()
fam = c.sql("select id, parent from family").pl()
ids = pl.concat([E["up"], E["down"]]).unique().sort().to_list(); ix = {i: k for k, i in enumerate(ids)}
# same row order for the weights below
G = ig.Graph(n=len(ids), edges=[(ix[a], ix[b]) for a, b in zip(E["up"], E["down"])], directed=True)
org = {**dict(zip(E["up"], E["up_org"])), **dict(zip(E["down"], E["down_org"]))}
R = {"nodes": G.vcount(), "edges": G.ecount(), "cross_org_edges": int((E["up_org"] != E["down_org"]).sum())}
wc = G.connected_components("weak"); sz = sorted(wc.sizes(), reverse=True); R["components"] = len(sz); R["largest"] = sz[:5]
scc = [s for s in G.connected_components("strong") if len(s) > 1]; R["loops"] = len(scc); print(R)
print("loops:", collections.Counter(len(s) for s in scc))
cross = [s for s in scc if len({org[ids[v]] for v in s}) > 1]; print("cross-org loops", len(cross)); R["cross_org_loops"] = len(cross)
for s in sorted(cross, key=len, reverse=True)[:8]: print("  ", [ids[v] for v in s][:6])
# Longest paths need a graph without loops. Where two activities each claim the other as the source, keep the direction
# with better evidence (money recorded, both sides agreeing, larger); then drop every link still inside a loop. The result
# doesn't depend on row order, and errs towards shorter trails.
U, Dn = [ix[x] for x in E["up"]], [ix[x] for x in E["down"]]
ev = {(u, d): (bool(m), bool(a) and bool(b), float(v or 0), u < d) for u, d, m, a, b, v in zip(U, Dn, E["in_money"], E["said_up"], E["said_down"], E["usd"])}
ty = dict(c.sql("select org, mode(org_type) from acts where org is not null group by 1").pl().rows())
# charities, firms and universities "funding" a government or foundation are fields filled in backwards
backward = {k for k in ev if ty.get(org[ids[k[1]]]) in ("10", "60") and ty.get(org[ids[k[0]]]) in ("21","22","23","24","70","71","72","73","80")}
# likewise a charity or university which, on its own word alone, "pays" an organisation that in fact pays it: some record
# the grant they received and tag the fund manager as the receiver
pays_ = {(org[ids[u]], org[ids[d]]) for u, d in ev}
alone = {(u, d) for u, d, a, b in zip(U, Dn, E["said_up"], E["said_down"]) if a and not b}
backward |= {(u, d) for (u, d) in alone if org[ids[u]] != org[ids[d]] and (org[ids[d]], org[ids[u]]) in pays_
             and ty.get(org[ids[u]]) in ("21","22","23","24","80") and ty.get(org[ids[d]]) in ("70","71","72","73","10","15","60","40")}
R["backward_edges"] = len(backward); print("backwards links dropped:", len(backward))
ev = {k: v for k, v in ev.items() if k not in backward}
keep = [k for k in ev if not ((k[1], k[0]) in ev and ev[(k[1], k[0])] > ev[k])]
D = ig.Graph(n=len(ids), edges=keep, directed=True); mem = D.connected_components("strong").membership
D.delete_edges([e.index for e in D.es if mem[e.source] == mem[e.target]]); R["edges_dropped_for_loops"] = G.ecount() - D.ecount()
corg = [org[i] for i in ids]; rep = ids
# Depth = how many times the money moves on to an organisation not already on the trail, walking back to the furthest
# source. Going back to an organisation the trail has already left doesn't count, so ping-pong records can't inflate it.
pred = [sorted(D.predecessors(v)) for v in range(D.vcount())]; best = np.zeros(D.vcount(), int); trail = {}; capped = 0
for v in range(D.vcount()):
    if not pred[v]: continue
    stack, n, bp = [(v, (v,), frozenset([corg[v]]))], 0, (v,)
    while stack and n < 200000:
        x, path, seen_o = stack.pop(); n += 1
        if len(seen_o) - 1 > best[v] or (len(seen_o) - 1 == best[v] and len(path) < len(bp)): best[v], bp = len(seen_o) - 1, path
        for w in pred[x]:
            if corg[w] == corg[x]: stack.append((w, path + (w,), seen_o))
            elif corg[w] not in seen_o: stack.append((w, path + (w,), seen_o | {corg[w]}))
    capped += bool(stack); trail[v] = bp[::-1]
print("searches cut short:", capped)
R["hops"] = {int(k): int(v) for k, v in sorted(collections.Counter(best.tolist()).items())}; print("hand-offs from the first known source:", R["hops"], "dropped", R["edges_dropped_for_loops"])
nm = dict(c.sql("select key, name from orgs where publishes").pl().rows()); ti = dict(c.sql("select id, title from acts").pl().rows())
seen, chains = set(), []
for v in np.argsort(-best, kind="stable")[:4000]:
    path = [p for i, p in enumerate(trail.get(int(v), (int(v),))) if i == 0 or corg[p] != corg[trail[int(v)][i - 1]]]; key = tuple(corg[p] for p in path)
    if key in seen: continue
    seen.add(key); chains.append((int(best[v]), [(rep[p], corg[p]) for p in path]))
    if len(chains) >= 60: break
for h, p in chains[:14]: print(h, " > ".join(f"{(nm.get(o) or o)[:26]}" for _, o in p), "|", p[-1][0])
json.dump({**R, "chains": [[h, [(i, nm.get(o, o), ti.get(i)) for i, o in p]] for h, p in chains]}, open(OUT / "graph_stats.json", "w"), indent=1)
src = np.array([trail[v][0] if v in trail else v for v in range(D.vcount())])
o3 = {h: collections.Counter(nm.get(corg[src[v]], corg[src[v]]) for v in range(D.vcount()) if best[v] >= h) for h in (1, 2, 3, 4)}
for h in (2, 3, 4): print("depth >=", h, sum(o3[h].values()), o3[h].most_common(6))
S = json.loads((OUT / "graph_stats.json").read_text()); S["origins"] = {h: v.most_common(12) for h, v in o3.items()}; (OUT / "graph_stats.json").write_text(json.dumps(S, indent=1))
json.dump({"kept": [[ids[e.source], ids[e.target]] for e in D.es], "backward": [[ids[u], ids[d]] for u, d in sorted(backward)]}, open(OUT / "clean_edges.json", "w"))
pl.DataFrame({"id": ids, "hops": best, "source": [ids[s] for s in src]}).write_parquet(OUT / "depth.parquet")
