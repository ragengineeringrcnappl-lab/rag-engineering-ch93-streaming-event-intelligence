"""Captures screenshots of the running UI into docs/screenshots/ for the README.

Usage (stack running on http://localhost:8202):
  pip install playwright && python -m playwright install chromium
  python scripts/take_screenshots.py
"""

from pathlib import Path

from playwright.sync_api import sync_playwright

BASE = "http://localhost:8202"
OUT = Path(__file__).resolve().parents[1] / "docs" / "screenshots"


def nav(page, label: str) -> None:
    page.locator(".nav-item", has_text=label).first.click()
    page.wait_for_timeout(900)


def shot(page, name: str) -> None:
    page.wait_for_timeout(1200)
    page.screenshot(path=str(OUT / name), full_page=True)
    print("saved", name)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 900})
        page.goto(BASE)
        page.wait_for_selector(".stat")
        page.wait_for_timeout(1500)
        shot(page, "01-live-operations.png")

        nav(page, "Ask the assistant")
        page.locator("textarea[aria-label='question']").fill("Which routes are affected by the Central station closure right now?")
        page.get_by_role("button", name="Ask", exact=True).click()
        page.wait_for_selector(".answer-head", timeout=20000)
        shot(page, "02-ask-now.png")

        page.locator("select[aria-label='mode']").select_option("as_of")
        page.locator("textarea[aria-label='question']").fill("What did the Central station status show at 08:00?")
        page.locator("input[aria-label='as of']").fill(page.evaluate("() => { const d = new Date(Date.now() - 3600000); d.setMinutes(d.getMinutes() - d.getTimezoneOffset()); return d.toISOString().slice(0, 16); }"))
        page.get_by_role("button", name="Ask", exact=True).click()
        page.wait_for_timeout(2500)
        shot(page, "03-ask-as-of.png")

        nav(page, "Event simulator")
        for label in ["Station closure (trusted)", "Vehicle delay", "Free-text injection in a note", "Spoofed source (gateway token)"]:
            page.get_by_role("button", name=label, exact=True).click()
            page.wait_for_timeout(2600)
        shot(page, "04-event-simulator.png")

        nav(page, "Replay and reconcile")
        page.wait_for_timeout(800)
        page.get_by_role("button", name="Reconcile projection", exact=True).click()
        page.wait_for_timeout(1500)
        shot(page, "05-replay-reconcile.png")

        nav(page, "Dead letters")
        shot(page, "06-dead-letters.png")

        nav(page, "API reference")
        page.wait_for_selector(".api-op", timeout=20000)
        shot(page, "07-api-reference.png")

        nav(page, "About this Project")
        shot(page, "08-kb-about.png")

        nav(page, "Term Glossary")
        shot(page, "09-kb-glossary.png")

        nav(page, "Tools & Frameworks")
        shot(page, "10-kb-tools.png")

        nav(page, "Explain the Code")
        shot(page, "11-kb-code.png")

        nav(page, "Check My Understanding")
        shot(page, "12-check-understanding.png")
        browser.close()


if __name__ == "__main__":
    main()
