"""Record the film (film.html) for the blog and LinkedIn, frame by frame on a fake clock.

    uv run python dev.py 8765 &
    uv run --with playwright python film/make.py <out-dir> [light|dark]     # trail-*.mp4, trail-*-web.mp4 and posters
"""
import asyncio, os, pathlib, shutil, subprocess, sys, json
from playwright.async_api import async_playwright
OUT = pathlib.Path(sys.argv[1]); FPS = 30; HERE = pathlib.Path(__file__).parent
ids = json.loads((HERE.parent / "site/dots/data/text.json").read_text())["id"]; IDS = {"EAGER": ids.index("IE-CHY-20009090-BG186"), "TESCEA": ids.index("KE-NCB-OP.218/051/2008/095/5572-TESCEA")}
async def record(p, scheme):
    tmp = OUT / f"frames-{scheme}"; shutil.rmtree(tmp, ignore_errors=True); tmp.mkdir(parents=True); b = await p.chromium.launch(channel="chrome")
    c = await b.new_context(viewport={"width": 540, "height": 675}, device_scale_factor=2, color_scheme=scheme); g = await c.new_page(); g.on("pageerror", lambda e: print("ERR", e))
    await g.add_init_script(f"window.IDS={json.dumps(IDS)}"); await g.route("**/film.html", lambda r: r.fulfill(body=(HERE / "film.html").read_text(), content_type="text/html")); await g.clock.install(time=0); await g.goto(os.environ.get("ATLAS_URL", "http://127.0.0.1:8765/") + "film.html")
    for _ in range(100):
        await g.clock.run_for(50); await asyncio.sleep(.05)
        if await g.evaluate("window.film ? film.ready() : false"): break
    await g.clock.run_for(400); end = await g.evaluate("film.END")
    for f in range(int(end * FPS)):
        await g.evaluate(f"film.tick({f / FPS:.4f})"); await g.clock.run_for(33 if f % 3 else 34); await g.screenshot(path=str(tmp / f"{f:04d}.png"))
    await b.close(); full, web = OUT / f"trail-{scheme}.mp4", OUT / f"trail-{scheme}-web.mp4"; enc = ["-c:v", "libx264", "-preset", "slow", "-pix_fmt", "yuv420p", "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709", "-color_range", "tv", "-movflags", "+faststart"]
    for path, vf, crf in ((full, "scale=out_color_matrix=bt709:out_range=tv,format=yuv420p", "20"), (web, "scale=720:-2:out_color_matrix=bt709:out_range=tv,format=yuv420p", "28")):
        subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-framerate", str(FPS), "-i", str(tmp / "%04d.png"), "-vf", vf, "-crf", crf, *enc, str(path)], check=True); print(path, path.stat().st_size // 1000, "KB")
    shutil.copy(tmp / f"{int(14.6 * FPS):04d}.png", OUT / f"poster-{scheme}.png")
async def main():
    async with async_playwright() as p: await asyncio.gather(*(record(p, s) for s in sys.argv[2:] or ("light", "dark")))
asyncio.run(main())
