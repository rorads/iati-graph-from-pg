"""Pictures for the blog post, and the site's own sharing card (site/og.png), taken from the local site.

    uv run python dev.py 8765 &
    uv run --with playwright python film/figures.py <post-folder>
"""
import asyncio, json, os, pathlib, sys
from playwright.async_api import async_playwright
OUT = pathlib.Path(sys.argv[1]); SITE = pathlib.Path(__file__).parents[1] / "site"; URL = os.environ.get("ATLAS_URL", "http://127.0.0.1:8765/")
A = json.loads((SITE / "data/atlas.json").read_text())
LEDE = f"Of ${A['usd'] / 1e12:.1f} trillion in aid payments published since 2018, {A['endings']['followed']['pct']:.1f}% can be followed to the next organisation's own record."
async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch(channel="chrome")
        for s in ("light", "dark"):
            c = await b.new_context(viewport={"width": 880, "height": 1000}, device_scale_factor=2, color_scheme=s); g = await c.new_page(); await g.goto(URL); await g.wait_for_timeout(3500)
            for sel, n in (("#gates", "gates"), ("#relay-list", "relay"), ("#curve", "curve")): await g.locator(sel).screenshot(path=OUT / f"{n}-{s}.png")
        c = await b.new_context(viewport={"width": 1200, "height": 630}, color_scheme="light"); g = await c.new_page(); await g.goto(URL); await g.wait_for_timeout(3000)
        await g.evaluate("""t => { for (const q of ["header.top", "iati-dots", "#stops h2", "#stops p", "#stops .controls"]) document.querySelector(q)?.remove();
          document.querySelector(".lede").textContent = t; document.querySelector("h1").style.marginTop = "2.2rem"; document.querySelector(".first").style.cssText = "padding-bottom:0;border:0"; document.querySelector("#stops").style.cssText = "padding-top:1.5rem;border:0"; dispatchEvent(new Event("resize")); }""", LEDE)
        await g.wait_for_timeout(800); await g.screenshot(path=OUT / "site-card.png"); await b.close()
asyncio.run(main())
