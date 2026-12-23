"""Data for the zoomable dots (site/dots/): every activity that joins up with another organisation's, declared or predicted,
with three precomputed layouts: grouped by publisher, as a network, and as rings of hand-offs.

Writes site/dots/data/core.json (positions, links, publishers; needed at once) and site/dots/data/text.json (titles; fetched later).
"""
import json, math, pathlib, base64, collections, importlib.util, re, numpy as np, polars as pl, igraph as ig
from common import connect, OUT
c = connect(); rng = np.random.default_rng(3); V = pathlib.Path(__file__).parents[1] / "site/dots/data"; V.mkdir(parents=True, exist_ok=True)
src = open(pathlib.Path(__file__).parent / "14_site.py").read(); ns = {"re": re}; exec(src[src.index("SHORT = {"):src.index("lab = {k:")], ns); SHORT, en = ns["SHORT"], ns["en"]
F = json.loads((OUT / "facts.json").read_text())
ML = pl.read_parquet(OUT / "links_scored.parquet").filter(pl.col("p") >= .8).select("u", "d", "usd", "p")
E = c.sql("select up, down, usd, up_org is distinct from down_org cross_org, said_up, said_down from edges order by up, down").pl()
A = {r[0]: r for r in c.sql("select id, org, title, start_date, end_date from acts").pl().rows()}
name = {k: SHORT.get(k) or en(n) for k, n in c.sql("select key, name from orgs").pl().rows()}
cc = {i: ",".join(sorted(x)[:4]) for i, x in c.sql("select id, cc from act_cc").pl().rows()}
decl = set(E.filter(pl.col("cross_org"))["up"]) | set(E.filter(pl.col("cross_org"))["down"]); mod = (set(ML["u"]) | set(ML["d"])) - decl
ids = sorted(i for i in decl | mod if i in A); ix = {i: k for k, i in enumerate(ids)}; n = len(ids); org = [A[i][1] or "?" for i in ids]
# Links as cleaned for the depth count in 10_graph.py: ones filled in backwards are turned round, and links that only make
# loops are left out unless an activity would otherwise have none, so a trail shows who funded whom and not its cousins.
CE = json.loads((OUT / "clean_edges.json").read_text()); kept, back = {tuple(e) for e in CE["kept"]}, {tuple(e) for e in CE["backward"]}
ER = {(u, d): (v or 0, 1 if x else 0) for u, d, v, x, a, b in E.rows() if u in ix and d in ix}; use = {}
for (u, d), q in ER.items():
    if (u, d) in kept: use[(u, d)] = q
for (u, d), q in ER.items():
    if (u, d) in back and (d, u) not in use and (u, d) not in use: use[(d, u)] = q
linked = {i for e in use for i in e}
for (u, d), q in ER.items():
    if (u, d) not in use and (d, u) not in use and (u not in linked or d not in linked): use[(u, d)] = q; linked |= {u, d}
L = [(ix[u], ix[d], k, v, 0) for (u, d), (v, k) in sorted(use.items())]           # kind 1 declared, 0 same publisher
have = {(a, b) for a, b, *_ in L}; L += [(ix[u], ix[d], 2, v, p) for u, d, v, p in ML.rows() if (ix[u], ix[d]) not in have]    # 2 predicted
print(n, "activities;", collections.Counter(l[2] for l in L), "links")

def spiral(m):  # sunflower packing, unit spacing
    k = np.arange(m) + .5; r = np.sqrt(k) * .62; t = k * 2.399963; return np.stack([r * np.cos(t), r * np.sin(t)], 1)
def pack(rad, pad):
    """Front-chain circle packing (Wang et al. 2006, as in d3.packSiblings), biggest first."""
    order = np.argsort(-np.asarray(rad), kind="stable"); N = len(order); R = [float(rad[q]) + pad / 2 for q in order]; X, Y = [0.0] * N, [0.0] * N
    if N > 1: X[0], X[1] = -R[1], R[0]
    if N > 2:
        def place(b, a, k):
            dx, dy = X[b] - X[a], Y[b] - Y[a]; d2 = dx * dx + dy * dy; a2, b2 = (R[a] + R[k]) ** 2, (R[b] + R[k]) ** 2
            if d2:
                if a2 > b2: x = (d2 + b2 - a2) / (2 * d2); y = math.sqrt(max(0, b2 / d2 - x * x)); X[k], Y[k] = X[b] - x * dx - y * dy, Y[b] - x * dy + y * dx
                else: x = (d2 + a2 - b2) / (2 * d2); y = math.sqrt(max(0, a2 / d2 - x * x)); X[k], Y[k] = X[a] + x * dx - y * dy, Y[a] + x * dy + y * dx
            else: X[k], Y[k] = X[a] + R[a] + R[k], Y[a]
        hit = lambda i, j: (lambda dr: dr > 0 and dr * dr > (X[j] - X[i]) ** 2 + (Y[j] - Y[i]) ** 2)(R[i] + R[j] - 1e-6)
        nx, pv = {}, {}
        def score(i): j = nx[i]; ab = R[i] + R[j]; return ((X[i] * R[j] + X[j] * R[i]) / ab) ** 2 + ((Y[i] * R[j] + Y[j] * R[i]) / ab) ** 2
        place(1, 0, 2); a_, b_, c_ = 0, 1, 2; nx[a_] = pv[c_] = b_; nx[b_] = pv[a_] = c_; nx[c_] = pv[b_] = a_; k = 3
        while k < N:
            place(a_, b_, k); j, i = nx[b_], pv[a_]; sj, sk = R[b_], R[a_]; again = False
            while True:
                if sj <= sk:
                    if hit(j, k): b_ = j; nx[a_] = b_; pv[b_] = a_; again = True; break
                    sj += R[j]; j = nx[j]
                else:
                    if hit(i, k): a_ = i; nx[a_] = b_; pv[b_] = a_; again = True; break
                    sk += R[i]; i = pv[i]
                if j == nx[i]: break
            if again: continue
            pv[k], nx[k] = a_, b_; nx[a_] = pv[b_] = k; b_ = k; aa, f = score(a_), nx[b_]
            while f != b_:
                ca = score(f)
                if ca < aa: a_, aa = f, ca
                f = nx[f]
            b_ = nx[a_]; k += 1
    P = np.zeros((N, 2)); P[order] = np.stack([X, Y], 1); return P
# 1. by publisher
bo = collections.defaultdict(list); [bo[o].append(k) for k, o in enumerate(org)]
OL = sorted(bo, key=lambda o: -len(bo[o])); rad = np.array([.62 * math.sqrt(len(bo[o])) + .55 for o in OL]); C = pack(rad, .7); X1 = np.zeros((n, 2))
for q, o in enumerate(OL): m = sorted(bo[o], key=lambda k: (ids[k] in mod, ids[k])); X1[m] = C[q] + spiral(len(m))
# 2. network: lay out each island on its own, then pack the islands
G = ig.Graph(n=n, edges=[(a, b) for a, b, *_ in L]); G.es["weight"] = [1.0 if l[2] else 1.6 for l in L]; comp = [s for s in G.connected_components()]; print("islands", len(comp), "largest", sorted(map(len, comp))[-6:])
D0 = ig.Graph(n=n, edges=[(a, b) for a, b, k, *_ in L if k < 2]); c0 = [len(s) for s in D0.connected_components() if len(s) > 1]; print("without the model: islands", len(c0), "largest", sorted(c0)[-4:])
import random; random.seed(5)
pos, rr = [], []
for s in comp:
    m = len(s)
    if m == 1: P = np.zeros((1, 2))
    elif m == 2: P = np.array([[-.6, 0], [.6, 0]])
    else:
        g = G.induced_subgraph(s); lay = g.layout_kamada_kawai() if m < 60 else g.layout_fruchterman_reingold(niter=1500 if m < 2500 else 900, grid=m > 900, weights="weight")
        P = np.array(lay.coords); P -= P.mean(0)
        el = np.array(g.get_edgelist()); d = np.linalg.norm(P[el[:, 0]] - P[el[:, 1]], axis=1); P *= 1.25 / max(np.median(d), 1e-6)
        rad_ = np.linalg.norm(P, axis=1); cap = max((1.35 if m < 200 else 1.9) * math.sqrt(m), 1.2); lim = np.quantile(rad_, .9 if m > 200 else .97) or 1; P *= min(1.6 if m < 200 else 9, cap / lim)
        rad_ = np.linalg.norm(P, axis=1); far = rad_ > cap; P[far] *= ((cap + (rad_[far] - cap).clip(0, None) ** .5 * .9) / rad_[far]).clip(0, 1)[:, None]
    pos.append(P); rr.append(np.linalg.norm(P, axis=1).max() + (.5 if m > 2 else .35))
C2 = pack(np.array(rr), .4); X2 = np.zeros((n, 2))
for s, P, q in zip(comp, pos, C2): X2[s] = P + q
# 3. rings: distance = hand-offs from the first known funder, angle = which funder
dep = {i: (h, s) for i, h, s in c.sql("select id, hops, source from depth").pl().rows()}; h = np.zeros(n, int); root = list(range(n)); par = {}
for a, b, k, v, p in L:
    if k == 2: par.setdefault(b, a)
for k, i in enumerate(ids):
    if i in dep and i in decl: h[k] = dep[i][0]; root[k] = dep[i][1]
    else: root[k] = i
for _ in range(3):  # activities that only the model links sit one step beyond whoever paid them
    for k, i in enumerate(ids):
        if i in mod and k in par: h[k] = h[par[k]] + 1; root[k] = root[par[k]]
ro = [A[r][1] if isinstance(r, str) and r in A else org[k] for k, r in enumerate(root)]; ro = [x or "?" for x in ro]
cnt = collections.Counter(ro); W = [o for o, _ in cnt.most_common()]; share = np.array([cnt[o] for o in W], float); gap = .012; NOTCH = .44; ang = share / share.sum() * (2 * math.pi - NOTCH - gap * 14); st = {}; t = -math.pi / 2 + NOTCH / 2  # a notch at the top keeps the ring labels off the dots
for j, o in enumerate(W): st[o] = (t, ang[j]); t += ang[j] + (gap if j < 14 else 0)
band = [int((h == q).sum()) for q in range(h.max() + 1)]; print("rings", band); X3 = np.zeros((n, 2)); r0 = 14.0; bands = []
for q, m in enumerate(band):
    r1 = max(math.sqrt(r0 * r0 + m * 1.35 / math.pi), r0 + 7); bands.append((r0, r1)); rows = max(1, int((r1 - r0) / 1.15)); mem = collections.defaultdict(list)
    for k in np.where(h == q)[0]: mem[ro[k]].append(int(k))
    for o, ks in mem.items():
        ks.sort(key=lambda k: (str(root[k]), ids[k])); a0, da = st[o]; need = [max(1, round(len(ks) * 1)),]; 
        for i, k in enumerate(ks):
            col = (i + .5) / len(ks); row = (i * 7) % rows if len(ks) > 3 * rows else i % rows; r = r0 + (row + .5) * (r1 - r0) / rows; X3[k] = r * math.cos(a0 + da * col), r * math.sin(a0 + da * col)
    r0 = r1 + 3.2
def q16(X, centre=True):
    X = X - (X.max(0) + X.min(0)) / 2 if centre else X; S = np.abs(X).max(); k = 32000 / S; return base64.b64encode((X * k).round().astype("<i2").tobytes()).decode(), 1 / k, X.shape
P1, s1, _ = q16(X1); mid1 = (X1.max(0) + X1.min(0)) / 2; P2, s2, _ = q16(X2); P3, s3, _ = q16(X3, False)
b64 = lambda a, t: base64.b64encode(np.asarray(a, t).tobytes()).decode(); oi = {o: q for q, o in enumerate(OL)}
yr = lambda d: d[:4] if d and d[:4].isdigit() else ""
wed = [[name.get(o, o), round(st[o][0] + st[o][1] / 2, 3), round(st[o][1], 3), cnt[o]] for o in W[:14]]
W14 = {o: q for q, o in enumerate(W[:60])}; roots = [name.get(o, o) for o in W[:60]]
FEAT = [("IE-CHY-20009090-BG186", "Five hand-offs, Sierra Leone"), ("UG-NGB-0498-GECT-6595", "Girls' school, Uganda"), ("GB-CHC-202918-BGDC61", "Two funders, Rohingya response"), ("GB-CHC-285776-ZIM522", "Clean water, Zimbabwe"),
  ("KE-NCB-OP.218/051/2008/095/5572-TESCEA", "University teaching, East Africa"), ("US-EIN-13-5660870-SV608", "Last step found by the model, DR Congo"), ("US-EIN-13-2702768-P3255", "Undeclared, Zambia")]
feat = [[ix[i], t] for i, t in FEAT]
tot_state = {"declared": len(decl & set(ids)), "model": len(mod & set(ids))}; inh = len((set(E["up"]) | set(E["down"])) & set(A)) - len(decl & set(ids)) - len((mod & (set(E["up"]) | set(E["down"]))))
# who makes up the grey dots
none = c.sql("select org, count(*) n from acts group by 1 order by 2 desc limit 200").pl().rows(); joined = collections.Counter(org); grey = sorted(((k, m - joined.get(k, 0)) for k, m in none if k), key=lambda t: -t[1])[:14]
core = dict(n=n, total=F["n_activities"], usd=F["tx_usd"], states=tot_state, inhouse=inh, followed_pct=F["endings"]["followed"]["pct"], model_pct=100 * float(ML["usd"].sum()) / F["tx_usd"],
  org=b64([oi[o] for o in org], "<u2"), model=b64([i in mod for i in ids], "u1"), hop=b64(h, "u1"), pos=dict(publisher=[P1, s1], network=[P2, s2], rings=[P3, s3]),
  orgs=[[name.get(o, o), o, len(bo[o]), *[round(float(z), 2) for z in C[q] - mid1], round(float(rad[q]), 2)] for q, o in enumerate(OL)],
  links=dict(a=b64([l[0] for l in L], "<u2"), b=b64([l[1] for l in L], "<u2"), k=b64([l[2] for l in L], "u1"), usd=[round(l[3] / 1e5) / 10 for l in L], p=[round(l[4], 2) for l in L if l[2] == 2]),
  roots=roots, bands=[[round(a, 2), round(b, 2), m] for (a, b), m in zip(bands, band)], wedges=wed, notch=NOTCH, root=b64([W14.get(o, 255) for o in ro], "u1"), featured=feat, grey=[[name.get(k, k), k, m] for k, m in grey], islands=[len(comp), max(map(len, comp)), len(c0), max(c0)])
(V / "core.json").write_text(json.dumps(core, separators=(",", ":")))
(V / "text.json").write_text(json.dumps(dict(id=ids, t=[(lambda t: t if len(t) <= 90 else t[:88].rstrip() + "…")(en(A[i][2])) for i in ids], y=[(yr(A[i][3]) + "–" + yr(A[i][4])).strip("–") for i in ids], c=[cc.get(i, "") for i in ids]), ensure_ascii=False, separators=(",", ":")))
import gzip
for f in V.iterdir(): print(f.name, f.stat().st_size // 1000, "KB,", len(gzip.compress(f.read_bytes())) // 1000, "KB compressed")
