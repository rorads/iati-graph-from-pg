"""Trace API for the IATI trail atlas. Read-only SQLite, standard library only.

GET /api/search?q=...      activities matching the words, best-linked first
GET /api/trace?id=...      what is upstream and downstream of one activity, up to 5 hand-offs each way
Runs as a Lambda (function URL behind CloudFront) or locally through dev.py.
"""
import json, os, re, sqlite3, time
from urllib.parse import parse_qs

DB = os.environ.get("TRACE_DB") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "trace.sqlite")
MAX_NODES, MAX_HOPS, FAN = 120, 5, 12
_con = None

def con():
    global _con
    if _con is None:
        _con = sqlite3.connect(f"file:{DB}?mode=ro&immutable=1", uri=True, check_same_thread=False)
        _con.row_factory = sqlite3.Row
    return _con

ACT = "select a.n, a.id, a.title, a.y0, a.y1, a.cc, o.name org, o.kind from act a join org o on o.k=a.o where "

def deadline(c, ms):
    """Stop any query that runs too long, so one awkward search cannot run up a bill."""
    end = time.monotonic() + ms / 1000
    c.set_progress_handler(lambda: time.monotonic() > end, 20000)

def search(q):
    c = con(); q = q.strip()[:120]
    if len(q) < 2: return {"results": []}
    deadline(c, 2500)
    hit = c.execute(ACT + "a.id=?", (q,)).fetchone()
    if hit: rows = [hit]
    else:
        words = re.findall(r"\w+", q)[:8]
        if not words: return {"results": []}
        match = " ".join(f'"{w}"' for w in words[:-1]) + f' "{words[-1]}"*'
        try: ids = [r[0] for r in c.execute("select rowid from ft where ft match ? limit 400", (match.strip(),))]
        except sqlite3.OperationalError: ids = []
        if not ids: return {"results": []}
        rows = c.execute(ACT + f"a.n in ({','.join('?' * len(ids))})", ids).fetchall()
    out = []
    for r in rows:
        up = c.execute("select count(*) from edge where d=?", (r["n"],)).fetchone()[0]
        dn = c.execute("select count(*) from edge where u=?", (r["n"],)).fetchone()[0]
        out.append({k: r[k] for k in ("id", "title", "org", "y0", "y1", "cc")} | {"up": up, "down": dn})
    out.sort(key=lambda x: -(min(x["up"], 5) * 2 + min(x["down"], 8)))
    return {"results": out[:20], "more": len(out) > 20}

def trace(aid):
    c = con(); deadline(c, 4000)
    me = c.execute(ACT + "a.id=?", (aid[:300],)).fetchone()
    if not me: return None
    nodes, edges, cut = {me["n"]: 0}, {}, False
    for side, other, step in (("u", "d", 1), ("d", "u", -1)):
        front = [me["n"]]
        for hop in range(1, MAX_HOPS + 1):
            nxt = []
            for n in front:
                rows = c.execute(f"select u,d,usd,flag,p,why from edge where {side}=? order by flag<>4 desc, usd desc limit ?", (n, FAN + 1)).fetchall()
                if len(rows) > FAN: cut = True
                for r in rows[:FAN]:
                    m = r[other]
                    if m not in nodes:
                        if len(nodes) >= MAX_NODES: cut = True; continue
                        nodes[m] = hop * step; nxt.append(m)
                    edges[(r["u"], r["d"])] = r
            front = nxt
            if not front: break
    q = ",".join("?" * len(nodes))
    info = {r["n"]: r for r in c.execute(ACT + f"a.n in ({q})", list(nodes))}
    pays = {}
    for r in c.execute(f"select p.n, o.name, o.kind, p.ending, p.usd from pay p left join org o on o.k=p.o where p.n in ({q}) order by p.usd desc", list(nodes)):
        pays.setdefault(r["n"], []).append({"to": r["name"], "kind": r["kind"], "ending": r["ending"], "usd": r["usd"]})
    # an edge that runs backwards against the layout is a loop; keep it, flagged
    return {"id": me["id"], "truncated": cut,
            "nodes": [{k: i[k] for k in ("id", "title", "org", "kind", "y0", "y1", "cc")} | {"hop": h, "pays": pays.get(n, [])} for n, h in nodes.items() for i in [info[n]]],
            "edges": [{"from": info[u]["id"], "to": info[d]["id"], "usd": r["usd"], "payer_says": bool(r["flag"] & 1), "receiver_says": bool(r["flag"] & 2),
                       "predicted": r["p"], "why": r["why"]} for (u, d), r in edges.items() if u in info and d in info]}

def route(path, qs):
    if path.endswith("/search"): return 200, search(qs.get("q", ""))
    if path.endswith("/trace"):
        r = trace(qs.get("id", "")); return (200, r) if r else (404, {"error": "No activity with that identifier in the atlas."})
    return 404, {"error": "Not found"}

def handler(event, _ctx=None):
    qs = {k: v[0] for k, v in parse_qs(event.get("rawQueryString", "")).items()}
    try: code, body = route(event.get("rawPath", ""), qs)
    except sqlite3.OperationalError: code, body = 503, {"error": "That took too long. Try more specific words."}
    return {"statusCode": code, "headers": {"content-type": "application/json; charset=utf-8", "cache-control": "public, max-age=86400" if code == 200 else "no-store"},
            "body": json.dumps(body, ensure_ascii=False, separators=(",", ":"))}
