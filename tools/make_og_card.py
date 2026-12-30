"""tools/make_og_card.py - render site_src/static/og-card.html to docs/assets/og-card.png (1200 x 630).

Run by hand once when the card design changes; NOT run in CI. Needs a local Chromium or Edge (BROWSER_BIN
overrides the search) and the `websockets` package. The page is opened from disk (tokens.css next to it),
fonts are awaited, then the 1200 x 630 viewport is captured through the DevTools protocol.

Usage: python tools/make_og_card.py [--out docs/assets/og-card.png]
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "site_src", "static", "og-card.html")
OUT = os.path.join(ROOT, "docs", "assets", "og-card.png")
WIDTH, HEIGHT = 1200, 630
MAX_BYTES = 150_000
BROWSERS = [os.environ.get("BROWSER_BIN", ""),
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            shutil.which("chromium") or "", shutil.which("google-chrome") or "", shutil.which("msedge") or ""]


def find_browser():
    for b in BROWSERS:
        if b and os.path.exists(b):
            return b
    sys.exit("make_og_card: no Chromium / Edge found (set BROWSER_BIN)")


def capture(browser, url, port=9339):
    from websockets.sync.client import connect
    prof = tempfile.mkdtemp(prefix="og-card-")
    p = subprocess.Popen([browser, "--headless=new", "--disable-gpu", "--no-first-run", "--hide-scrollbars",
                          f"--remote-debugging-port={port}", f"--user-data-dir={prof}", "about:blank"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(60):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/json/version", timeout=1)
                break
            except OSError:
                time.sleep(0.25)
        tab = json.load(urllib.request.urlopen(urllib.request.Request(
            f"http://127.0.0.1:{port}/json/new?about:blank", method="PUT")))
        with connect(tab["webSocketDebuggerUrl"], max_size=50_000_000) as ws:
            n = [0]

            def call(method, **params):
                n[0] += 1
                ws.send(json.dumps({"id": n[0], "method": method, "params": params}))
                while True:
                    m = json.loads(ws.recv())
                    if m.get("id") == n[0]:
                        if "error" in m:
                            raise RuntimeError(f"{method}: {m['error']}")
                        return m["result"]

            call("Emulation.setDeviceMetricsOverride", width=WIDTH, height=HEIGHT, deviceScaleFactor=1, mobile=False)
            call("Emulation.setEmulatedMedia", features=[{"name": "prefers-color-scheme", "value": "light"}])
            call("Page.navigate", url=url)
            for _ in range(80):
                time.sleep(0.25)
                r = call("Runtime.evaluate", expression="document.readyState", returnByValue=True)
                if r["result"].get("value") == "complete":
                    break
            call("Runtime.evaluate", expression="document.fonts.ready.then(() => true)", awaitPromise=True)
            time.sleep(0.5)
            shot = call("Page.captureScreenshot", format="png",
                        clip={"x": 0, "y": 0, "width": WIDTH, "height": HEIGHT, "scale": 1})
            return base64.b64decode(shot["data"])
    finally:
        p.kill()
        p.wait(timeout=10)
        shutil.rmtree(prof, ignore_errors=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", default=OUT)
    a = ap.parse_args(argv)
    png = capture(find_browser(), pathlib.Path(SRC).as_uri())
    w, h = int.from_bytes(png[16:20], "big"), int.from_bytes(png[20:24], "big")
    if (w, h) != (WIDTH, HEIGHT):
        sys.exit(f"make_og_card: got {w} x {h}, expected {WIDTH} x {HEIGHT}")
    if len(png) > MAX_BYTES:
        sys.exit(f"make_og_card: {len(png)} bytes, over the {MAX_BYTES} limit")
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    tmp = a.out + ".tmp"
    with open(tmp, "wb") as f:
        f.write(png)
    os.replace(tmp, a.out)
    print(f"[make_og_card] {a.out}: {w} x {h}, {len(png)} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
