"""Layout guard (live check after the review round): no card stands alone in the last row of a grid.

The grids pick their column count from the card count on wide screens, a lone last card spans the row on a
phone, and the control page keeps its two-column cards paired (Jobs next to Plots, Export on its own row)."""
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "src" / "shelly_analyzer" / "services" / "webdash.py").read_text(encoding="utf-8")


def _control_template() -> str:
    start = SRC.index("_CONTROL_TEMPLATE = ")
    return SRC[start:]


def test_phone_lone_last_card_spans_row_for_any_child():
    assert ".metric-grid > :last-child:nth-child(odd) {{ grid-column: 1 / -1; }}" in SRC
    # weather cards are plain .card elements inside .nilm-metrics, so the rule may not name the card class
    assert ".nilm-metrics > :last-child:nth-child(odd) {{ grid-column: 1 / -1; }}" in SRC


def test_wide_grids_choose_columns_from_card_count():
    for n, cols in ((5, 5), (3, 3), (6, 3), (9, 3)):
        assert f".metric-grid:has(> :nth-child({n}):last-child)" in SRC
        assert f".nilm-metrics:has(> :nth-child({n}):last-child)" in SRC
    assert "repeat(5,1fr)" in SRC and "repeat(3,1fr)" in SRC


def test_pattern_grid_has_no_lonely_last_card():
    assert ".nilm-pattern-grid > :last-child:nth-child(3n+1) {{ grid-column: 1 / -1; }}" in SRC
    assert ".nilm-pattern-grid > :last-child:nth-child(odd) {{ grid-column: 1 / -1; }}" in SRC


def test_control_page_pairs_cards_and_levels_phone_controls():
    ctl = _control_template()
    order = [m.start() for m in re.finditer(r'<h2>\{web_control_(plots|jobs|export)\}</h2>', ctl)]
    names = re.findall(r'<h2>\{web_control_(plots|jobs|export)\}</h2>', ctl)
    assert names == ["plots", "jobs", "export"], names
    assert order == sorted(order)
    # phone: controls are 44 px including padding (border-box), so a row of field + button has equal bottoms
    assert "{{ box-sizing: border-box; }}" in ctl
    assert "a.navlink {{ padding: 6px 16px; }}" in ctl
    # coarse pointer: 44 px minimum height includes the padding (no 58 px pills)
    assert "min-height:44px; min-width:44px; box-sizing:border-box;" in ctl
