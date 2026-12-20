# Phase C real-browser evidence

- Chrome: Google Chrome for Testing 160.0.8195.19 (headless, CDP-driven)
- Server: http://127.0.0.1:17655 (real vazi-server, admin token)
- Date: 2026-12-19 22:07 UTC
- Checks: 10/10 passed

- PASS: playground shows connected to live server
- PASS: playground setup rendered Ibrahim/Cairo rows
- PASS: playground rendered money value
- PASS: playground custom SQL executed on live server
- PASS: api explorer catalogue has 13 endpoints
- PASS: api explorer health try-it (HTTP 200 · 2 ms)
- PASS: api explorer POST /v1/query try-it
- PASS: studio overview shows live metrics
- PASS: studio schema explorer shows live table
- PASS: studio query workspace executed live SQL

Screenshots: playground.png, api-explorer.png, studio-overview.png, studio-schema.png, studio-query.png
Reproduce: `VAZI_BROWSER_BASE=<base> VAZI_TOKEN=<admin> python3 tests/browser/browser_test.py`

Note: /opt/meta-chromium/chrome (Muse Browser 158) refuses headless
startup on this VM ("Hatch WebGL domain policy is required for browser
startup"), so the run used Google Chrome for Testing 160.0.8195.19
(puppeteer cache) via CHROME_BIN. The test script itself is stdlib-only
CDP and works with any Chrome/Chromium binary.
