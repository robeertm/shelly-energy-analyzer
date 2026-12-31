"""The access token, clicked through like a user does it: set it in the settings, an
already open page of somebody else goes to the login, sign in, change, remove.

WebKit at phone and desktop width. Set SEA_SHOTS to a folder to keep the pictures.
Skipped without playwright or a WebKit build.
"""
import os
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
pytest.importorskip("playwright.sync_api")
from common import ROOT, Server, launch_browser, make_tmp, rm_tree  # noqa: E402

FIELD = '[data-key="ui.live_web_token"]'
SAVE = '#sec-web button[onclick*="saveSection"]'


@pytest.fixture(scope="module")
def tmp():
    t = make_tmp("sea-token-")
    try:
        subprocess.run([sys.executable, str(ROOT / "scripts" / "simulate_dataset.py"), str(t),
                        "--skin", "aurora", "--lang", "en", "--days", "2"], check=True, stdout=subprocess.DEVNULL)
        (t / "config.start").write_bytes((t / "config.json").read_bytes())
        yield t
    finally:
        rm_tree(t)


def _save_token(pg, url, value):
    pg.bring_to_front()  # WebKit draws no frames for a covered page, and clicks wait for them
    pg.goto(url + "/settings#sec-web")
    pg.wait_for_selector(FIELD, state="visible")
    pg.fill(FIELD, value)
    with pg.expect_response(lambda r: r.request.method == "PUT" and r.url.endswith("/api/settings")) as got:
        pg.locator(SAVE).evaluate("e => e.click()")  # the page may still be scrolling to the card
    return got.value.status


@pytest.mark.parametrize("width", [390, 1440])
def test_set_login_change_remove(tmp, width):
    from playwright.sync_api import sync_playwright
    shots = os.environ.get("SEA_SHOTS")
    (tmp / "config.json").write_bytes((tmp / "config.start").read_bytes())
    first, second = "first-" + str(width), "zw\u00f6lf-" + str(width)

    def shot(pg, name):
        if shots:
            Path(shots).mkdir(parents=True, exist_ok=True)
            pg.screenshot(path=str(Path(shots) / f"{name}_{width}.png"))

    with Server(tmp) as s, sync_playwright() as p:
        try:
            b = launch_browser(p, "webkit")
        except Exception as e:
            pytest.skip(f"no webkit: {e}")
        try:
            kw = {"viewport": {"width": width, "height": 844 if width < 600 else 900}}
            if width < 600:
                kw.update(is_mobile=True, has_touch=True)
            owner, guest = b.new_context(**kw).new_page(), b.new_context(**kw).new_page()
            for pg in (owner, guest):
                pg.set_default_timeout(25000)

            # the guest has the live page open while the owner switches the login on
            guest.goto(s.url + "/")
            guest.wait_for_load_state("load")
            assert _save_token(owner, s.url, "   ") == 400
            owner.wait_for_selector("#toast.show.error")
            shot(owner, "settings_blank_token")
            assert _save_token(owner, s.url, first) == 200
            owner.wait_for_function(f"document.querySelector('{FIELD}').value === '***'", polling=250)
            owner.locator(FIELD).evaluate("e => e.scrollIntoView({block: 'center'})")
            shot(owner, "settings_token_set")
            guest.wait_for_url("**/login?next=*", timeout=30000)
            guest.bring_to_front()

            box = [guest.locator(sel).bounding_box() for sel in ("#token", "button")]
            assert all(x["height"] >= 44 and x["x"] >= 0 and x["x"] + x["width"] <= width for x in box)
            assert guest.evaluate("document.documentElement.scrollWidth - innerWidth") <= 0
            shot(guest, "login")
            guest.fill("#token", "wrong")
            guest.click("button")
            guest.wait_for_selector(".err")
            shot(guest, "login_wrong")
            guest.fill("#token", first)
            guest.click("button")
            guest.wait_for_url(s.url + "/")

            # a change signs the guest out again, the owner stays in
            assert _save_token(owner, s.url, second) == 200
            guest.wait_for_url("**/login?next=*", timeout=30000)
            guest.bring_to_front()
            guest.fill("#token", second)
            guest.click("button")
            guest.wait_for_url(s.url + "/")

            # an empty field opens the app for everybody
            assert _save_token(owner, s.url, "") == 200
            stranger = b.new_context(**kw).new_page()
            stranger.goto(s.url + "/settings")
            stranger.wait_for_selector("#nav a.grp", timeout=60000)
            assert "/login" not in stranger.url
        finally:
            b.close()
