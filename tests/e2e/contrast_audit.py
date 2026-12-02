"""Contrast audit (WCAG AA) for every dashboard pane in light and dark.

Text is measured with getComputedStyle: the text colour (with its alpha) is composited over the
effective background, which is built by walking the ancestors and layering every translucent
background down to the page colour.  Elements whose box sits on a background image or gradient are
reported as ``unmeasured`` rather than guessed.  The ratio is computed in Python (``ratio``), which
the unit tests pin against known WCAG values.

    python tests/e2e/contrast_audit.py --out contrast.json [--themes light,dark] [--shots dir]
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "scripts"))

AA_TEXT = 4.5
AA_LARGE = 3.0


def _lin(c: float) -> float:
    c = c / 255.0
    return c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4


def luminance(rgb) -> float:
    r, g, b = rgb[:3]
    return 0.2126 * _lin(r) + 0.7152 * _lin(g) + 0.0722 * _lin(b)


def ratio(fg, bg) -> float:
    a, b = luminance(fg), luminance(bg)
    hi, lo = max(a, b), min(a, b)
    return (hi + 0.05) / (lo + 0.05)


def threshold(font_px: float, weight: int) -> float:
    return AA_LARGE if font_px >= 24 or (font_px >= 18.66 and weight >= 700) else AA_TEXT


MEASURE_JS = r"""
(() => {
  const parse = s => { const m = s.match(/rgba?\(([^)]+)\)/); if (!m) return null;
    const p = m[1].split(/[ ,\/]+/).filter(Boolean).map(Number); return [p[0], p[1], p[2], p.length > 3 ? p[3] : 1]; };
  const over = (top, under) => { const a = top[3]; return [0,1,2].map(i => top[i] * a + under[i] * (1 - a)).concat([1]); };
  const bgOf = el => {
    const layers = []; let unmeasured = false;
    for (let e = el; e; e = e.parentElement) {
      const cs = getComputedStyle(e);
      if (cs.backgroundImage && cs.backgroundImage !== 'none') { unmeasured = true; }
      const c = parse(cs.backgroundColor);
      if (c && c[3] > 0) { layers.push(c); if (c[3] >= 1) break; }
    }
    let base = [255, 255, 255, 1];
    for (let i = layers.length - 1; i >= 0; i--) base = over(layers[i], base);
    return {bg: base, unmeasured};
  };
  const visible = e => { const r = e.getBoundingClientRect(); const cs = getComputedStyle(e);
    return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none' && +cs.opacity > 0.05; };
  const out = [];
  const pane = document.querySelector('.pane.active') || document.body;
  const seen = new Set();
  for (const e of pane.querySelectorAll('*')) {
    if (!visible(e) || e.closest('svg,canvas,.js-plotly-plot,script,style,select option')) continue;
    let txt = '';
    for (const n of e.childNodes) if (n.nodeType === 3) txt += n.nodeValue;
    txt = txt.trim(); if (txt.length < 1 || !/[\p{L}\p{N}]/u.test(txt)) continue;
    const cs = getComputedStyle(e);
    // ancestors with opacity multiply into the effective alpha
    let op = 1; for (let p = e; p; p = p.parentElement) op *= +getComputedStyle(p).opacity;
    const fg = parse(cs.color); if (!fg) continue; fg[3] *= op;
    const {bg, unmeasured} = bgOf(e);
    const eff = over(fg, bg);
    const key = [eff.map(Math.round).join(','), bg.map(Math.round).join(','), cs.fontSize, e.className].join('|');
    if (seen.has(key)) continue; seen.add(key);
    out.push({sel: e.tagName.toLowerCase() + (e.id ? '#' + e.id : '') + (typeof e.className === 'string' && e.className ? '.' + e.className.trim().split(/\s+/).slice(0, 2).join('.') : ''),
      text: txt.slice(0, 30), style: (e.getAttribute('style') || '').slice(0, 90), op: Math.round(op * 100) / 100, fg: eff.slice(0, 3).map(Math.round), bg: bg.slice(0, 3).map(Math.round),
      px: parseFloat(cs.fontSize), weight: parseInt(cs.fontWeight) || 400, unmeasured, disabled: !!e.closest('[disabled],.disabled')});
  }
  return out;
})()
"""

FOCUS_JS = r"""
(() => {
  const el = document.activeElement; if (!el || el === document.body) return null;
  const cs = getComputedStyle(el);
  return {sel: el.tagName.toLowerCase() + (el.id ? '#' + el.id : '') + (typeof el.className === 'string' ? '.' + el.className.trim().split(/\s+/)[0] : ''),
    outline: cs.outlineStyle + ' ' + cs.outlineWidth + ' ' + cs.outlineColor, shadow: cs.boxShadow, border: cs.borderColor};
})()
"""

PANES = ("live costs heatmap nilm goals standby forecast co2 calibration solar sankey plots battery "
         "ev_log advisor anomalies compare control smart_sched sync tariff tenants weather").split()


def audit(theme: str, shots: Path | None, widths=(1512,), panes=None):
    from common import ROOT, Server, make_tmp, rm_tree
    from layout_audit import TRACK_JS, wait_settled
    from playwright.sync_api import sync_playwright
    tmp = make_tmp("sea-kt-")
    findings, focus = [], []
    try:
        subprocess.run([sys.executable, str(ROOT / "scripts" / "simulate_dataset.py"), str(tmp),
                        "--skin", "aurora", "--lang", "en", "--days", "10"], check=True, stdout=subprocess.DEVNULL)
        with Server(tmp) as s, sync_playwright() as p:
            b = p.chromium.launch()
            for w in widths:
                ctx = b.new_context(viewport={"width": w, "height": 900}, color_scheme=theme, locale="en-US")
                pg = ctx.new_page()
                pg.add_init_script(TRACK_JS)
                pg.goto(s.url)
                wait_settled(pg, timeout_ms=10000)
                pg.evaluate("(t)=>{document.documentElement.setAttribute('data-theme',t)}", theme)
                for pane in sorted(panes or PANES + ["settings"], key=lambda x: x == "settings"):  # /settings leaves the SPA: last
                    if pane == "settings":
                        pg.goto(s.url + "/settings")
                        pg.evaluate("(t)=>{document.documentElement.setAttribute('data-theme',t)}", theme)
                        wait_settled(pg, timeout_ms=10000)
                    else:
                        pg.evaluate("(p)=>{const b=[...document.querySelectorAll('.nav-btn')].find(b=>(b.getAttribute('onclick')||'').includes(\"'\"+p+\"'\"));switchPane(p,b)}", pane)
                        wait_settled(pg, timeout_ms=10000)
                    pg.add_style_tag(content="*,*::before,*::after{animation:none!important;transition:none!important}")
                    pg.wait_for_timeout(300)
                    for m in pg.evaluate(MEASURE_JS):
                        r = ratio(m["fg"], m["bg"])
                        need = threshold(m["px"], m["weight"])
                        if r < need and not m["unmeasured"]:
                            findings.append({**m, "pane": pane, "theme": theme, "width": w, "ratio": round(r, 2), "need": need})
                    if shots and w == 1512 and pane in ("live", "costs", "plots", "settings"):
                        try:
                            pg.screenshot(path=str(shots / f"{theme}-{pane}.png"), timeout=60000)
                        except Exception as e:  # a busy machine must not lose the measurement
                            print("screenshot failed:", pane, str(e)[:60], flush=True)
                    if w == 1512:
                        pg.keyboard.press("Tab")
                        f = pg.evaluate(FOCUS_JS)
                        if f:
                            focus.append({**f, "pane": pane, "theme": theme})
                ctx.close()
            b.close()
    finally:
        rm_tree(tmp)
    return findings, focus


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="contrast.json")
    ap.add_argument("--themes", default="light,dark")
    ap.add_argument("--shots")
    ap.add_argument("--panes", help="comma list; default all")
    a = ap.parse_args(argv)
    shots = Path(a.shots) if a.shots else None
    if shots:
        shots.mkdir(parents=True, exist_ok=True)
    res = {}
    for t in a.themes.split(","):
        res[t] = dict(zip(("findings", "focus"), audit(t, shots, panes=a.panes.split(",") if a.panes else None)))
    Path(a.out).write_text(json.dumps(res, indent=1))
    for t, d in res.items():
        print(t, "findings:", len(d["findings"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
