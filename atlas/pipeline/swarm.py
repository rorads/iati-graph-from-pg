"""Small helper: run many short Claude calls in parallel through the CLI, resumable, no tools."""
import json, hashlib, subprocess, pathlib, concurrent.futures as cf, tempfile, time
def call(prompt, system, schema, model="claude-haiku-5-5", timeout=400):
    cmd = ["claude", "-p", "--model", model, "--output-format", "json", "--tools", "", "--strict-mcp-config", "--setting-sources", "",
           "--disable-slash-commands", "--no-session-persistence", "--system-prompt", system, "--json-schema", json.dumps(schema)]
    r = subprocess.run(cmd, input=prompt, capture_output=True, text=True, timeout=timeout, cwd=tempfile.gettempdir())
    d = json.loads(r.stdout)
    if d.get("is_error"): raise RuntimeError(str(d.get("result"))[:300])
    out = d.get("structured_output")
    if out is None: out = json.loads(d["result"])
    return out, {"model": list(d.get("modelUsage", {})), "cost": d.get("total_cost_usd"), "s": d.get("duration_ms", 0) / 1000}
def run(jobs, system, schema, cache_dir, workers=8, keyed=False, **kw):
    """jobs: {name: prompt}. Results cached as <cache_dir>/<name>.json."""
    cache = pathlib.Path(cache_dir); cache.mkdir(parents=True, exist_ok=True)
    # a changed prompt gets a new cache entry, so stale answers can't be picked up
    jobs = {f"{k}-{hashlib.sha1((system + p).encode()).hexdigest()[:8]}" if keyed else k: p for k, p in jobs.items()}
    todo = {k: p for k, p in jobs.items() if not (cache / f"{k}.json").exists()}
    print(f"{len(jobs)} jobs, {len(todo)} to run", flush=True); t0 = time.time(); cost = 0; fails = 0
    def one(k):
        for a in range(3):
            try: return k, *call(todo[k], system, schema, **kw)
            except Exception as e: err = e; time.sleep(5 * (a + 1))
        return k, None, {"err": str(err)[:300]}
    if not todo: return list(jobs)
    with cf.ThreadPoolExecutor(workers) as ex:
        for i, f in enumerate(cf.as_completed([ex.submit(one, k) for k in todo]), 1):
            k, out, meta = f.result()
            if out is None: fails += 1; print("FAIL", k, meta, flush=True); continue
            (cache / f"{k}.json").write_text(json.dumps({"out": out, "meta": meta})); cost += meta["cost"] or 0
            if i % 20 == 0 or i == len(todo): print(f"{i}/{len(todo)} {time.time()-t0:.0f}s notional ${cost:.2f} fails {fails} {meta['model']}", flush=True)
    return list(jobs)
