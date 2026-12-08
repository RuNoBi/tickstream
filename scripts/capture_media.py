"""Record the README/portfolio media: a guided walkthrough video of the dashboard
and a screenshot of each tab. Run against a local dashboard reading prod:

    DBT_TARGET=prod streamlit run dashboard/app.py --server.port 8502
    python scripts/capture_media.py http://localhost:8502 docs/media

Writes walkthrough.webm plus tab-*.png; scripts/make_media.sh turns the video
into the mp4 and gif used in the README and on puttaradol.com.
"""

from __future__ import annotations

import re
import shutil
import sys
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8502"
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/media")
SIZE = {"width": 1440, "height": 900}
HIDE_CHROME = "header[data-testid='stHeader'], [data-testid='stToolbar'] {display: none !important}"


def settle(page: Page, extra: float = 0.6) -> None:
    """Wait until Streamlit has finished rerunning, then a beat for charts to draw."""
    page.wait_for_timeout(300)
    page.wait_for_function("!document.querySelector('[data-testid=\"stStatusWidget\"]')", timeout=120_000)
    page.wait_for_timeout(int(extra * 1000))


def glide(page: Page, dy: int, steps: int = 14, pause: int = 40) -> None:
    """Scroll smoothly so the video reads like a person scrolling."""
    for _ in range(steps):
        page.mouse.wheel(0, dy / steps)
        page.wait_for_timeout(pause)


def tab(page: Page, name: str) -> None:
    page.get_by_role("tab", name=name).click()
    settle(page, 1.2)


def reveal(page: Page, offset: int = 70) -> None:
    """Glide down until the open tab's content starts near the top of the screen."""
    y = page.evaluate("document.querySelector('[data-testid=\"stTabs\"]').getBoundingClientRect().top")
    glide(page, max(0, y - offset), steps=18)


def button(page: Page, text: str) -> None:
    page.locator("button", has_text=re.compile(rf"^\s*{re.escape(text)}\s*$")).first.click()
    settle(page, 0.8)


def top(page: Page) -> None:
    page.evaluate("window.scrollTo({top: 0, behavior: 'instant'})")
    page.wait_for_timeout(300)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    tmp = OUT / "_video"
    with sync_playwright() as p:
        browser = p.chromium.launch()
        # Screenshots first, at 2x for crisp README images.
        shots = browser.new_page(viewport=SIZE, device_scale_factor=2)
        shots.goto(URL, wait_until="networkidle")
        shots.add_style_tag(content=HIDE_CHROME)
        shots.wait_for_selector(".ts-hero", timeout=180_000)
        settle(shots, 2)
        shots.screenshot(path=OUT / "tab-markets.png")
        for name, slug in [("Price & risk", "price"), ("Compare", "compare"), ("Live stream", "live"),
                           ("Pipeline", "pipeline")]:  # fmt: skip
            tab(shots, name)
            top(shots)
            shots.locator("[role='tabpanel']").first.scroll_into_view_if_needed()
            shots.evaluate("window.scrollBy(0, -120)")
            shots.wait_for_timeout(600)
            shots.screenshot(path=OUT / f"tab-{slug}.png")
        shots.close()

        # Then the walkthrough (~60 s).
        ctx = browser.new_context(viewport=SIZE, record_video_dir=str(tmp), record_video_size=SIZE)
        page = ctx.new_page()
        page.goto(URL, wait_until="networkidle")
        page.add_style_tag(content=HIDE_CHROME)
        page.wait_for_selector(".ts-hero", timeout=180_000)
        settle(page, 3.0)
        glide(page, 520)
        page.wait_for_timeout(1800)  # movers + table
        glide(page, 760)
        page.wait_for_timeout(2200)  # heatmap + risk/return
        top(page)
        button(page, "THB")  # whole page switches to baht
        page.wait_for_timeout(1800)
        tab(page, "Price & risk")
        reveal(page)
        page.wait_for_timeout(1500)
        button(page, "3Y")
        reveal(page)
        button(page, "MA 200")
        reveal(page)
        box = page.locator(".js-plotly-plot").first.bounding_box()
        if box:  # sweep the cursor across the candles to show the hover readout
            for i in range(26):
                page.mouse.move(box["x"] + box["width"] * (0.12 + i * 0.03), box["y"] + box["height"] * 0.35)
                page.wait_for_timeout(80)
        page.mouse.move(5, 5)
        page.wait_for_timeout(1000)
        top(page)
        button(page, "USDT")
        tab(page, "Compare")
        reveal(page)
        page.wait_for_timeout(2800)
        tab(page, "Live stream")
        reveal(page)
        page.wait_for_timeout(2500)
        glide(page, 420)
        page.wait_for_timeout(1500)
        tab(page, "Pipeline")
        reveal(page)
        page.wait_for_timeout(1800)
        glide(page, 420)
        page.wait_for_timeout(2500)
        video = page.video
        ctx.close()
        shutil.move(video.path(), OUT / "walkthrough.webm")
        shutil.rmtree(tmp, ignore_errors=True)
        browser.close()
    print("wrote", sorted(p.name for p in OUT.iterdir()), f"at {time.strftime('%H:%M')}")


if __name__ == "__main__":
    main()
