"""Turn (model score, Haiku verdict) into the chance that a predicted link is right, allowing for the fact that most
unlinked payments have no counterpart to find.

Known-answer payments give P(evidence | a true counterpart is published) and, with the truth deleted, P(evidence | none is).
The share of real unlinked payments that do have a counterpart (pi) is then fitted to what the model and judge actually said."""
import json, numpy as np, polars as pl
from common import connect, OUT
T = pl.read_parquet(OUT / "judge_test.parquet"); J = pl.read_parquet(OUT / "judged_test.parquet"); A = pl.read_parquet(OUT / "judged_apply.parquet").filter(pl.col("verdict").is_not_null()).rename({"p": "payer"})
P0 = pl.read_parquet(OUT / "predicted.parquet").filter(pl.col("rank") == 0); N = len(P0)
edges = [.5, .7, .85, 1.0001]; V = ["same", "unsure", "different"]
b = lambda s: np.digitize(s, edges) - 1                                   # -1: below .5, never shown to the judge
def verdict_given(y, k):                                                  # P(verdict | score band, right/wrong pick), smoothed
    m = (J["y"].to_numpy() == y) & (b(J["score"].to_numpy()) == k); v = J["verdict"].to_numpy()[m]; n = np.array([(v == x).sum() for x in V]) + .5; return n / n.sum()
s, y, tr = T["score"].to_numpy(), T["y"].to_numpy(), T["truth"].to_numpy(); B = b(s)
has, no = tr == "present", tr == "removed"
right = np.array([[((B == k) & has & (y == 1)).sum() / has.sum() * q for q in verdict_given(1, k)] for k in range(3)])
wrong = np.array([[((B == k) & has & (y == 0)).sum() / has.sum() * q for q in verdict_given(0, k)] for k in range(3)])
none = np.array([[((B == k) & no).sum() / no.sum() * q for q in verdict_given(0, k)] for k in range(3)])
As, Av = b(A["score"].to_numpy()), A["verdict"].to_numpy()
obs = np.array([[((As == k) & (Av == x)).sum() for x in V] for k in range(3)], float); rest = N - obs.sum()
grid = np.linspace(.002, .6, 600)
ll = [(obs * np.log(p * (right + wrong) + (1 - p) * none)).sum() + rest * np.log(p * (1 - (right + wrong).sum()) + (1 - p) * (1 - none.sum())) for p in grid]
pi = float(grid[int(np.argmax(ll))]); post = pi * right / (pi * (right + wrong) + (1 - pi) * none)
print(f"unlinked payments with candidates {N:,}; estimated share with a counterpart published {pi:.1%}"); print("P(right) by score band x verdict\n", np.round(post, 2)); print("observed\n", obs)
naive = (y[has & (s >= .85)] == 1).mean()
A = A.with_columns(p=pl.Series([float(post[k, V.index(v)]) for k, v in zip(As, Av)])); A.write_parquet(OUT / "links_scored.parquet")
hi, mid = A.filter(pl.col("p") >= .8), A.filter((pl.col("p") >= .5) & (pl.col("p") < .8))
R = dict(n_with_candidates=N, pi=pi, bands=edges[:3], verdicts=V, post=post.tolist(), observed=obs.tolist(), judged=len(A),
  probable=dict(n=len(hi), usd=hi["usd"].sum(), mean_p=hi["p"].mean()), possible=dict(n=len(mid), usd=mid["usd"].sum(), mean_p=mid["p"].mean()),
  expected_right=float(A["p"].sum()), expected_usd=float((A["p"] * A["usd"]).sum()),
  curve=[])
for th in np.arange(.5, .96, .05):
    m = has & (s >= th); f = (no & (s >= th)).sum() / no.sum(); cov = m.sum() / has.sum(); pr = y[m].mean(); real = pi * cov * pr / (pi * cov + (1 - pi) * f)
    d = P0.filter(pl.col("score") >= th); R["curve"].append(dict(th=round(float(th), 2), test_precision=float(pr), real_precision=float(real), false_alarm=float(f), payments=len(d), usd=float(d["usd"].sum())))
(OUT / "links_eval.json").write_text(json.dumps(R, indent=1)); print(json.dumps({k: v for k, v in R.items() if k not in ("post", "observed", "curve")}, indent=0)); print(pl.DataFrame(R["curve"]))
