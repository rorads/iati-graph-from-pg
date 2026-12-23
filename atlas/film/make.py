"""Record the short film of the dots (site/dots) for the blog and LinkedIn, frame by frame on a fake clock.

    uv run python dev.py 8765 &
    uv run --with playwright python film/make.py <out-dir>      # writes trail-light.mp4, trail-dark.mp4 and posters
"""
import asyncio, pathlib, shutil, subprocess, sys, json
from playwright.async_api import async_playwright
OUT = pathlib.Path(sys.argv[1]); FPS = 30; W, H = 540, 675  # drawn at 2x: 1080 x 1350
text = json.loads((pathlib.Path(__file__).parents[1] / "site/dots/data/text.json").read_text())["id"]; at = text.index
EAGER, CAFOD, UVIRA = at("IE-CHY-20009090-BG186"), at("GB-CHC-285776-ZIM522"), at("US-EIN-13-5660870-SV608")
say = lambda a, b="": f"say({json.dumps(a)},{json.dumps(b)});"
tight = lambda i: f"v.openAct({i},false);{{const p=v.LAY.rings.p;v.fly({{x:p[{2*i}],y:p[{2*i+1}],k:13}},650)}}"
SCRIPT = [(0.0, say("All of IATI", "892,739 aid activities as 1,000 dots")),
 (1.0, say("The 2% that join up", "One dot per activity, grouped by publisher") + "v.morph('publisher',1000)"),
 (2.6, say("Every link between them", "Orange ones were found by a model") + "v.morph('network',1000)"),
 (4.0, say("One trail, end to end", "UK aid for girls in Sierra Leone") + f"v.openAct({EAGER},true)"),
 (5.3, say("Each ring is one more hand-off", "The funder is in the middle") + "v.clear(false);v.morph('rings',1000)"),
 (7.2, say("Start at the edge…", "Concern Worldwide, five hand-offs out") + tight(EAGER)),
 (8.2, say("…and follow the money back", "Six organisations, each a separate record") + f"v.openAct({EAGER},true)"),
 (9.6, say("Clean water, Zimbabwe", "UK aid, through a fund manager, to CAFOD") + f"v.openAct({CAFOD},true)"),
 (10.7, say("Emergency relief, DR Congo", "The model found the last step") + f"v.openAct({UVIRA},true)"),
 (11.9, say("Find your own", "iati.rorads.com") + "v.clear(false);v.fly({...v.home()},900)")]
END = 13.3
PAGE = """<!doctype html><meta charset=utf-8><style>:root{color-scheme:light dark}body{margin:0;width:540px;height:675px;overflow:hidden;font-family:system-ui,-apple-system,sans-serif;background:#fbfaf7;color:#1d1e20;display:flex;flex-direction:column}
@media(prefers-color-scheme:dark){body{background:#16171a;color:#dddbd5}#b{color:#9a9ca1!important}}#c{height:104px;padding:20px 26px 0;box-sizing:border-box}#a{font-size:33px;font-weight:720;letter-spacing:-.02em;line-height:1.1}#b{font-size:19px;color:#63666b;margin-top:7px}
iati-dots{flex:1;min-height:0}#u{position:absolute;right:20px;bottom:13px;font-size:15px;font-weight:620;color:#1f8a68}</style><div id=c><div id=a></div><div id=b></div></div><iati-dots film></iati-dots><div id=u>iati.rorads.com</div>
<script>window.say=(a,b)=>{document.getElementById('a').textContent=a;document.getElementById('b').textContent=b;if(a=='Find your own')document.getElementById('b').style.cssText='font-weight:680;font-size:24px;color:#1f8a68!important',document.getElementById('u').remove()}</script><script type=module src="/dots/dots.js"></script>"""
HIDE = "#bar,.key,#fs,#z,#home,#card,#go{display:none!important}#app{height:100%!important;min-height:0!important}#stage{border:0!important;border-radius:0!important}"
async def record(p, scheme):
    tmp = OUT / f"frames-{scheme}"; shutil.rmtree(tmp, ignore_errors=True); tmp.mkdir(parents=True); b = await p.chromium.launch(channel="chrome")
    c = await b.new_context(viewport={"width": W, "height": H}, device_scale_factor=2, color_scheme=scheme); g = await c.new_page(); g.on("pageerror", lambda e: print("ERR", e))
    await g.route("**/film.html", lambda r: r.fulfill(body=PAGE, content_type="text/html")); await g.clock.install(time=0); await g.goto("http://127.0.0.1:8765/film.html")
    for _ in range(60):
        await g.clock.run_for(50); await asyncio.sleep(.05)
        if await g.evaluate("!!document.querySelector('iati-dots').viz"): break
    await g.evaluate(f"(async()=>{{const h=document.querySelector('iati-dots');window.v=h.viz;const s=document.createElement('style');s.textContent={json.dumps(HIDE)};h.shadowRoot.append(s);await v.text()}})()"); await g.clock.run_for(200); await asyncio.sleep(.4); await g.clock.run_for(200)
    todo = list(SCRIPT)
    for f in range(int(END * FPS)):
        while todo and todo[0][0] <= f / FPS + 1e-6: await g.evaluate(todo.pop(0)[1] + ";0"); await asyncio.sleep(.02)
        await g.clock.run_for(33 if f % 3 else 34); await g.screenshot(path=str(tmp / f"{f:04d}.png"))
    await b.close(); mp4 = OUT / f"trail-{scheme}.mp4"
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-framerate", str(FPS), "-i", str(tmp / "%04d.png"), "-c:v", "libx264", "-preset", "slow", "-crf", "21", "-pix_fmt", "yuv420p", "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709", "-vf", "scale=out_color_matrix=bt709:out_range=tv", "-color_range", "tv", "-movflags", "+faststart", str(mp4)], check=True)
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", str(mp4), "-vf", "scale=720:-2", "-c:v", "libx264", "-preset", "slow", "-crf", "27", "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(OUT / f"trail-{scheme}-web.mp4")], check=True)
    shutil.copy(tmp / f"{int(9.5 * FPS):04d}.png", OUT / f"poster-{scheme}.png"); print(mp4, mp4.stat().st_size // 1000, "KB")
async def main():
    async with async_playwright() as p:
        for s in sys.argv[2:] or ("light", "dark"): await record(p, s)
asyncio.run(main())
