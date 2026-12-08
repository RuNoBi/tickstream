"""Open the public dashboard in a real browser so Streamlit Community Cloud never
puts it to sleep, and wake it if it already is. Fails (and GitHub emails the
owner) if the app doesn't render, so this doubles as an uptime check.

    python scripts/keep_awake.py [url]
"""

from __future__ import annotations

import re
import sys
import time

from playwright.sync_api import TimeoutError as PlaywrightTimeout
from playwright.sync_api import sync_playwright

URL = sys.argv[1] if len(sys.argv) > 1 else "https://tickstream.streamlit.app"


def main() -> int:
    t0 = time.perf_counter()
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 900})
        page.goto(URL, wait_until="domcontentloaded", timeout=90_000)

        woke = False
        wake = page.get_by_role("button", name=re.compile(r"get this app back up", re.I))
        try:
            wake.wait_for(timeout=15_000)
            wake.click()
            woke = True
        except PlaywrightTimeout:
            pass  # awake already

        # The app renders inside an iframe; its header proves the queries ran.
        hero = page.frame_locator("iframe").first.locator(".ts-hero")
        try:
            hero.wait_for(timeout=240_000)
        except PlaywrightTimeout:
            page.screenshot(path="keep-awake-failure.png", full_page=True)
            print(f"FAIL: dashboard did not render within 4 min (woke={woke})")
            return 1
        print(f"OK: dashboard rendered in {time.perf_counter() - t0:.0f}s (was asleep: {woke})")
        browser.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
