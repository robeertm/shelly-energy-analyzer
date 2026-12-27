"""Example addresses must be documentation addresses, and the widget placeholder
in the script must match the replacement in the app context."""
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import webdash  # noqa: E402
from shelly_analyzer.web import app_context  # noqa: E402

SRC = Path(webdash.__file__).resolve().parents[1]


def test_no_private_example_addresses():
    bad = [str(p) for p in SRC.rglob("*") if p.suffix in {".py", ".html", ".js"}
           and "192.168." in p.read_text(errors="ignore")]
    assert bad == []


def test_widget_placeholder_matches_replace():
    ph = 'const SERVER_HOSTS = "192.0.2.50:8765";'
    assert ph in webdash._SCRIPTABLE_WIDGET_JS
    assert ph in Path(app_context.__file__).read_text()
