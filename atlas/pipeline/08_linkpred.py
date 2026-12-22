"""Predict missing hand-offs: payment by U (org P) to org R, which of R's activities received it?

Candidates are only R's activities that name P as a funder, for training and prediction alike, so that naming the
funder (which every declared link does by construction) cannot leak into the score.
"""
import re, math, collections, json, numpy as np, polars as pl, lightgbm as lgb
from sklearn.model_selection import GroupKFold
from common import connect, OUT
rng = np.random.default_rng(7); c = connect()
V = np.load(OUT / "act_vec.npy", mmap_mode="r"); vid = {i: k for k, i in enumerate(pl.read_parquet(OUT / "act_vec_ids.parquet")["id"])}
A = {r[0]: r for r in c.sql("select id, org, start_date, end_date, hierarchy from acts").pl().rows()}
T = {r[0]: (r[1], r[2]) for r in c.sql("select id, txt, other_ids from act_text").pl().rows()}
CC = {i: frozenset(x) for i, x in c.sql("select id, cc from act_cc").pl().rows()}
SEC = {i: frozenset(x) for i, x in c.sql("select id, sec from act_sec").pl().rows()}
MI, MO = collections.defaultdict(dict), collections.defaultdict(dict)
for i, f, y, usd, am in c.sql("select * from money_in").pl().rows(): MI[(i, f)][y] = (usd, am)
for i, r, y, usd, am in c.sql("select * from money_out").pl().rows(): MO[(i, r)][y] = (usd, am)
byRP = collections.defaultdict(list)
for i, f in c.sql("select id, funder from act_funder").pl().rows():
    if i in A and A[i][1] != f: byRP[(A[i][1], f)].append(i)
parent = dict(c.sql("select id, parent from family").pl().rows())
yr = lambda s: (int(s[:4]) + (int(s[5:7]) - .5) / 12) if s and re.match(r"\d{4}-\d\d", s) else np.nan
W = re.compile(r"[A-Za-zÀ-ÿ]{4,}|\d{4,}"); toks = lambda s: set(w.lower() for w in W.findall(s[:400]))
df = collections.Counter(); samp = list(T); 
for i in rng.choice(len(samp), 150000, replace=False): df.update(toks(T[samp[i]][0]))
idf = lambda w: math.log(150000 / (1 + df.get(w, 0)))
norm = lambda s: re.sub(r"[^A-Z0-9]", "", s.upper())
def tail(u):
    o = A[u][1] or ""; s = norm(u[len(o):] if u.startswith(o) else u); return s if len(s) >= 6 and re.search(r"\d", s) else None
F = ["cos","idf_ov","idf_frac","mention","cc_jac","cc_hit","cc_missing","sec_jac","d_start","d_end","overlap","amt_exact","amt_year","amt_total","amt_missing","in_years","hier","n_cand","cos_rank","cos_gap","idf_rank"]
def feats(u, r, p, cands):
    k = np.array([vid[d] for d in cands]); cos = V[k] @ V[vid[u]]
    tu = toks(T[u][0]); wu = sum(idf(w) for w in tu) + 1e-6; tl = tail(u)
    us, ue, cu, su, mo = yr(A[u][2]), yr(A[u][3]), CC.get(u, frozenset()), SEC.get(u, frozenset()), MO.get((u, r), {})
    out_tot = sum(v[0] for v in mo.values()); X = np.full((len(cands), len(F)), np.nan, np.float32)
    for j, d in enumerate(cands):
        td = toks(T[d][0]); inter = tu & td; ov = sum(idf(w) for w in inter)
        blob = norm(T[d][0] + " " + T[d][1]) if tl else ""
        cd, sd = CC.get(d, frozenset()), SEC.get(d, frozenset()); ds, de = yr(A[d][2]), yr(A[d][3]); mi = MI.get((d, p), {})
        ex, by = 0, np.nan
        if mo and mi:
            for y, (usd, am) in mo.items():
                for yy in (y, y - 1, y + 1):
                    if yy in mi:
                        for a in am[:40]:
                            if a > 1000 and any(abs(a - b) <= .004 * a for b in mi[yy][1][:40]): ex += 1; break
                if y in mi: q = min(usd, mi[y][0]) / max(usd, mi[y][0]); by = q if by != by else max(by, q)
        itot = sum(v[0] for v in mi.values())
        X[j] = [cos[j], ov, ov / wu, float(bool(tl) and tl in blob), len(cu & cd) / len(cu | cd) if cu and cd else np.nan, float(bool(cu & cd)), float(not cu or not cd),
                len(su & sd) / len(su | sd) if su and sd else np.nan, ds - us, de - ue, min(ue, de) - max(us, ds), ex, by,
                abs(math.log(out_tot / itot)) if out_tot > 0 and itot > 0 else np.nan, float(not mi), len(mi), float(A[d][4] or 0) if str(A[d][4] or "0").isdigit() else 0, len(cands), 0, 0, 0]
    o = np.argsort(-cos); X[o, F.index("cos_rank")] = np.arange(len(o)); X[:, F.index("cos_gap")] = cos.max() - cos
    o = np.argsort(-X[:, 1]); X[o, F.index("idf_rank")] = np.arange(len(o)); return X
RK = [F.index(n) for n in ("cos_rank","cos_gap","idf_rank","n_cand")]
def rerank(X):
    X = X.copy()
    if not len(X): return X
    o = np.argsort(-X[:, 0]); X[o, RK[0]] = np.arange(len(o)); X[:, RK[1]] = X[:, 0].max() - X[:, 0]
    o = np.argsort(-X[:, 1]); X[o, RK[2]] = np.arange(len(o)); X[:, RK[3]] = len(X); return X
K = 80
def shortlist(u, r, p):
    ds = [d for d in byRP.get((r, p), []) if d in vid]
    if len(ds) <= K: return ds
    s = V[np.array([vid[d] for d in ds])] @ V[vid[u]]; cu = CC.get(u)
    if cu: s = s + .35 * np.array([bool(cu & CC.get(d, frozenset())) for d in ds])
    mo = MO.get((u, r))
    return [ds[i] for i in np.argsort(-s)[:K]]
# --- training set: declared cross-organisation links
pos = collections.defaultdict(set)
for u, d, uo, dn in c.sql("select up, down, up_org, down_org from edges where up_org<>down_org and not (up_org='XI-IATI-WBTF' and down_org='44000') and up_org is not null and down_org is not null").pl().rows():
    if d in vid and u in vid and u in A: pos[(u, dn, uo)].add(d)
Xs, ys, g, meta, miss, tot = [], [], [], [], 0, 0
for (u, r, p), D in pos.items():
    ds = shortlist(u, r, p); D2 = D & set(byRP.get((r, p), [])); tot += len(D2); miss += len(D2 - set(ds))
    if len(ds) < 2 or not (D & set(ds)): continue
    Xs.append(feats(u, r, p, ds)); ys.append(np.array([d in D for d in ds], int)); g.append(len(ds)); meta.append((u, r, p, ds))
X, y = np.vstack(Xs), np.concatenate(ys); q = np.repeat(np.arange(len(g)), g)
# the same payments with every true answer taken away: teaches (and later tests) saying "none of these"
N = [rerank(x[yy == 0]) for x, yy in zip(Xs, ys)]; Xn = np.vstack(N); qn = np.repeat(np.arange(len(N)), [len(n) for n in N])
print(f"training payments {len(g):,}; candidates {len(y):,}; positives {y.sum():,}; shortlist recall {1 - miss / max(tot, 1):.3f}; chance hit@1 {np.mean([yy.mean() for yy in ys]):.3f}", flush=True)
par = dict(objective="binary", learning_rate=.05, num_leaves=31, min_child_samples=40, feature_fraction=.8, bagging_fraction=.8, bagging_freq=1, lambda_l2=5, verbose=-1, seed=7)
res, resn = {}, {}
for name, groups in {"by payer-receiver pair": np.array([hash((m[1], m[2])) for m in meta]), "by receiving organisation": np.array([hash(m[1]) for m in meta])}.items():
    oof, oofn = np.zeros(len(y)), np.zeros(len(Xn))
    for tr, te in GroupKFold(5).split(np.zeros(len(g)), groups=groups):
        a, b = np.isin(q, tr), np.isin(q, te)
        # query weights so prolific pairs (one publisher copying thousands of links) don't dominate
        w = 1 / np.sqrt(np.bincount(np.unique(groups, return_inverse=True)[1])[np.unique(groups, return_inverse=True)[1]])[q]
        an, bn = np.isin(qn, tr), np.isin(qn, te); wn = w[np.searchsorted(q, qn)]
        mdl = lgb.train(par, lgb.Dataset(np.vstack([X[a], Xn[an]]), np.concatenate([y[a], np.zeros(an.sum())]), weight=np.concatenate([w[a], wn[an]])), 350)
        oof[b] = mdl.predict(X[b]); oofn[bn] = mdl.predict(Xn[bn])
    res[name] = oof; resn[name] = oofn
# held-out top pick with and without the truth present, for testing the LLM judge
st0 = np.concatenate([[0], np.cumsum(g)]); oo, on = res["by receiving organisation"], resn["by receiving organisation"]; T1 = []
for i, (u, r, p, ds) in enumerate(meta):
    s_, y_ = oo[st0[i]:st0[i+1]], ys[i]; j = int(np.argmax(s_)); T1.append((u, r, p, ds[j], float(s_[j]), int(y_[j]), "present"))
    nd = [d for d, yy in zip(ds, y_) if not yy]; sn = on[qn == i]
    if len(nd): j = int(np.argmax(sn)); T1.append((u, r, p, nd[j], float(sn[j]), 0, "removed"))
pl.DataFrame(T1, schema=["u","r","p","d","score","y","truth"], orient="row").write_parquet(OUT / "judge_test.parquet")
def evaluate(oof, oofn=None):
    rows, st = [], np.concatenate([[0], np.cumsum(g)])
    top = []
    for i in range(len(g)):
        s, yy = oof[st[i]:st[i + 1]], y[st[i]:st[i + 1]]; o = np.argsort(-s)
        neg = oofn[qn == i] if oofn is not None else s[yy == 0]; top.append((s[o[0]], yy[o[0]], neg.max() if len(neg) else 0))
    top = np.array(top)
    for th in (.3, .5, .6, .7, .8, .9):
        m = top[:, 0] >= th; rows.append(dict(threshold=th, coverage=m.mean(), precision=top[m, 1].mean() if m.any() else None, false_alarm_when_truth_removed=(top[:, 2] >= th).mean()))
    return top[:, 1].mean(), rows
ev = {}
for k, o in res.items():
    h, rows = evaluate(o, resn[k]); ev[k] = dict(hit1=h, rows=rows); print(k, "hit@1", round(h, 3)); print(pl.DataFrame(rows))
# baseline: nearest title only
h, _ = evaluate(X[:, 0]); print("text-similarity baseline hit@1", round(h, 3)); ev["baseline_text_hit1"] = h
_, inv, cnt = np.unique([hash((m[1], m[2])) for m in meta], return_inverse=True, return_counts=True); wg = 1 / np.sqrt(cnt[inv])
full = lgb.train(par, lgb.Dataset(np.vstack([X, Xn]), np.concatenate([y, np.zeros(len(Xn))]), weight=np.concatenate([wg[q], wg[qn]])), 350)
imp = sorted(zip(F, full.feature_importance("gain")), key=lambda t: -t[1]); print(imp[:10]); ev["importance"] = [(a, float(b)) for a, b in imp]
ev.update(n_payments=len(g), n_candidates=int(len(y)), n_pos=int(y.sum()), shortlist_recall=1 - miss / max(tot, 1), chance_hit1=float(np.mean([yy.mean() for yy in ys])))
json.dump(ev, open(OUT / "lp_eval.json", "w"), indent=1, default=float)
# --- apply to unlinked payments
todo = c.sql("select u, rkey, org, sum(v) usd from tx where cat='publisher_unlinked' and org<>rkey group by 1,2,3 having sum(v)>0").pl().rows()
out, nocand = [], [0, 0.0]
for u, r, p, usd in todo:
    ds = shortlist(u, r, p) if u in vid else []
    if not ds: nocand[0] += 1; nocand[1] += usd; continue
    x = feats(u, r, p, ds); s = full.predict(x); o = np.argsort(-s)[:3]
    for rk, j in enumerate(o): out.append((u, r, p, usd, rk, ds[j], float(s[j]), len(ds), float(x[j][F.index("mention")]), float(x[j][F.index("amt_exact")]), float(x[j][0])))
print(f"unlinked payments {len(todo):,}; no candidate {nocand[0]:,} (${nocand[1]/1e9:.0f}bn)")
P = pl.DataFrame(out, schema=["u","r","p","usd","rank","d","score","n_cand","mention","amt_exact","cos"], orient="row"); P.write_parquet(OUT / "predicted.parquet")
b = P.filter(pl.col("rank") == 0)
for th in (.5, .6, .7, .8, .9): m = b.filter(pl.col("score") >= th); print(th, len(m), "payments", round(m["usd"].sum() / 1e9, 1), "bn", "mention", int((m["mention"] > 0).sum()), "exact amt", int((m["amt_exact"] > 0).sum()))
