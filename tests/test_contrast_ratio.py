"""Pins the WCAG ratio helper used by tests/e2e/contrast_audit.py."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "e2e"))
from contrast_audit import ratio, threshold  # noqa: E402


def test_black_on_white_is_21():
    assert round(ratio((0, 0, 0), (255, 255, 255)), 2) == 21.0


def test_known_grey():
    assert round(ratio((119, 119, 119), (255, 255, 255)), 2) == 4.48


def test_large_text_threshold():
    assert threshold(24, 400) == 3.0 and threshold(14, 400) == 4.5
