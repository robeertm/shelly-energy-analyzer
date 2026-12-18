/* Number, date and time formatting in the UI language, one place for every page.
 *
 * The pages used to build their figures with Number#toFixed (always a dot as
 * decimal separator), Date#toLocaleXString() without a language (the browser's
 * language, not the app's) and hand-padded "HH:MM" strings (always 24 h).
 * Everything now goes through window.seaFmt, which reads <html lang> at call
 * time (so a language switch needs no reload) and uses Intl.
 *
 * The digits are exactly the ones toFixed produced: the value is rounded with
 * toFixed first and only then given its separators.  A displayed total is
 * therefore the same total as before, in the language's own spelling.
 *
 *   seaFmt.num(6151.2, 1)   "6,151.2" en · "6.151,2" de · "6 151,2" fr (narrow no-break space)
 *   (6151.2).nf(1)           the same, as a Number method (replaces .toFixed(1) for display)
 *   seaFmt.unit(3.5, 2, 'kWh')  number + U+202F + unit
 *   seaFmt.date / time / dateTime / dayMonth / hourLabel  Intl, language of the page
 *
 * Do NOT use .nf() for anything a machine reads (SVG coordinates, CSS values,
 * API parameters, input values): keep toFixed there.
 */
(function () {
  'use strict';
  if (window.seaFmt) return;

  var NNBSP = ' ';
  var nfCache = {}, dfCache = {};

  function loc() {
    var l = '';
    try {
      var de = document.documentElement;
      l = String((de.getAttribute && de.getAttribute('lang')) || de.lang || '').trim();
    } catch (e) { l = ''; }
    return l || 'en';
  }

  function nfFor(l, d) {
    var k = l + '|' + d;
    if (!nfCache[k]) {
      try { nfCache[k] = new Intl.NumberFormat(l, { minimumFractionDigits: d, maximumFractionDigits: d }); }
      catch (e) { nfCache[k] = null; }
    }
    return nfCache[k];
  }

  function num(v, dec) {
    var d = (dec === undefined || dec === null) ? 0 : dec;
    var n = Number(v);
    var s = n.toFixed(d);
    if (!isFinite(n)) return s;
    var f = nfFor(loc(), d);
    return f ? f.format(+s) : s;
  }

  function unit(v, dec, u) {
    return num(v, dec) + (u ? NNBSP + u : '');
  }

  function dfFor(l, o) {
    var k = l + '|' + JSON.stringify(o);
    if (!dfCache[k]) {
      try { dfCache[k] = new Intl.DateTimeFormat(l, o); }
      catch (e) { dfCache[k] = new Intl.DateTimeFormat('en', o); }
    }
    return dfCache[k];
  }

  function asDate(x) {
    if (x instanceof Date) return x;
    if (typeof x === 'number') return new Date(x > 1e11 ? x : x * 1000);  // epoch seconds or ms
    return new Date(x);
  }

  function fmtDate(x, o) {
    var d = asDate(x);
    if (isNaN(d.getTime())) return '';
    return dfFor(loc(), o).format(d);
  }

  var O_DATE = { year: 'numeric', month: '2-digit', day: '2-digit' };
  var O_TIME = { hour: '2-digit', minute: '2-digit' };
  var O_TIMES = { hour: '2-digit', minute: '2-digit', second: '2-digit' };
  var O_DM = { day: '2-digit', month: '2-digit' };

  function date(x) { return fmtDate(x, O_DATE); }
  function time(x) { return fmtDate(x, O_TIME); }
  function timeSec(x) { return fmtDate(x, O_TIMES); }
  function dateTime(x) { var a = date(x); return a ? a + ' ' + time(x) : ''; }
  function dayMonth(x) { return fmtDate(x, O_DM); }

  // "2026-12-15" (a calendar day as the server writes it) in the language's own date.
  // Anything that is not exactly that shape is returned as it came.
  function iso(s) {
    var m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(s == null ? '' : s));
    if (!m) return s == null ? '' : String(s);
    return date(new Date(+m[1], +m[2] - 1, +m[3]));
  }

  // "07:00" / "7:05" (a clock time as the server writes it) on the page's clock.
  function clock(s) {
    var m = /^(\d{1,2}):(\d{2})$/.exec(String(s == null ? '' : s));
    if (!m) return s == null ? '' : String(s);
    return time(new Date(2021, 0, 4, +m[1], +m[2]));
  }

  function is12h() {
    try {
      var hc = dfFor(loc(), { hour: 'numeric' }).resolvedOptions().hourCycle;
      return hc === 'h12' || hc === 'h11';
    } catch (e) { return false; }
  }

  // Hour tick on a time axis: "14:00" on a 24 h clock, "2 PM" on a 12 h clock.
  function hourLabel(h) {
    var d = new Date(2021, 0, 4, h, 0, 0);
    return is12h() ? fmtDate(d, { hour: 'numeric' }) : fmtDate(d, O_TIME);
  }

  // The separators Plotly's own number formatting needs (its locale registry).
  function separators() {
    var dec = '.', th = ',';
    try {
      var parts = new Intl.NumberFormat(loc(), { minimumFractionDigits: 1, useGrouping: true }).formatToParts(1234567.5);
      parts.forEach(function (p) {
        if (p.type === 'decimal') dec = p.value;
        else if (p.type === 'group') th = p.value;
      });
    } catch (e) { /* keep . and , */ }
    return { decimal: dec, thousands: th };
  }

  // strftime pattern of a whole date on a Plotly axis, in the page's language.
  function plotlyDate() {
    var b = loc().split('-')[0];
    if (b === 'en') return '%b %-d, %Y';
    if (b === 'de') return '%d.%m.%Y';
    if (b === 'cs') return '%-d.%-m.%Y';
    if (b === 'pl' || b === 'ru') return '%d.%m.%Y';
    return '%d/%m/%Y';
  }

  window.seaFmt = {
    NNBSP: NNBSP, loc: loc, num: num, unit: unit,
    date: date, iso: iso, clock: clock, time: time, timeSec: timeSec, dateTime: dateTime, dayMonth: dayMonth,
    hourLabel: hourLabel, is12h: is12h, separators: separators, plotlyDate: plotlyDate
  };

  try {
    if (!Number.prototype.nf) {
      Object.defineProperty(Number.prototype, 'nf', {
        value: function (d) { return num(this.valueOf(), d); },
        enumerable: false, configurable: true, writable: true
      });
    }
  } catch (e) { /* no prototype extension: callers fall back to seaFmt.num */ }

  // A figure and its unit sit on one line (no-break space).  When such a value is wider than its
  // card, the values of that grid shrink together (never below 11 px) instead of spilling out
  // or splitting the unit off.  Runs right after the page changed (before paint), on resize and after a tab click.
  var fitBusy = false, fitTimer = 0;
  function fitMetrics() {
    fitTimer = 0;
    if (fitBusy || !document.querySelectorAll) return;
    fitBusy = true;
    try {
      var vals = document.querySelectorAll('.metric-value');
      var groups = [], i, v, g;
      for (i = 0; i < vals.length; i++) {
        v = vals[i];
        if (v.style.fontSize) v.style.fontSize = '';   // only this helper sets it on a .metric-value
        if (v.style.transition !== 'none') v.style.transition = 'none';   // a font-size transition would be measured mid-way
        g = v.parentElement && v.parentElement.parentElement;
        if (!g) continue;
        if (!g.__seaG) { g.__seaG = []; groups.push(g); }
        g.__seaG.push(v);
      }
      groups.forEach(function (gr) {
        var list = gr.__seaG, k, ratio = 1, base = 0, el;
        gr.__seaG = null;
        for (k = 0; k < list.length; k++) {
          el = list[k];
          if (!el.clientWidth) continue;                     // hidden: measured when it shows
          if (el.scrollWidth > el.clientWidth + 1) ratio = Math.min(ratio, el.clientWidth / el.scrollWidth);
          base = parseFloat(getComputedStyle(el).fontSize) || base;
        }
        if (ratio < 1 && base) {
          var px = Math.max(11, Math.floor(base * ratio * 0.97 * 10) / 10);
          for (k = 0; k < list.length; k++) { list[k].style.fontSize = px + 'px'; }
        }
      });
    } catch (e) { /* cosmetic only */ }
    fitBusy = false;
  }
  function fitSoon() { if (!fitTimer) fitTimer = setTimeout(fitMetrics, 250); }
  try {
    if (typeof MutationObserver !== 'undefined' && typeof document !== 'undefined' && document.documentElement) {
      new MutationObserver(function (recs) {
        fitMetrics();   // right in the mutation microtask: before the browser paints the new values
        fitSoon();      // and once more when the grid widths have settled
      }).observe(document.documentElement, { childList: true, subtree: true, characterData: true });
      window.addEventListener('resize', fitSoon);
      // a tab switch only toggles a class: measure again after the click and once the pane settled
      document.addEventListener('click', function () { fitSoon(); setTimeout(fitMetrics, 700); }, true);
      window.addEventListener('load', function () { fitSoon(); setTimeout(fitMetrics, 1500); });
      // a pane that becomes visible (class/style/hidden of the pane itself) is measured at once
      var paneMo = new MutationObserver(function () { fitMetrics(); });
      var watchPanes = function () {
        var ps = document.querySelectorAll('.pane');
        for (var i = 0; i < ps.length; i++) {
          if (!ps[i].__seaWatch) { ps[i].__seaWatch = 1; paneMo.observe(ps[i], { attributes: true, attributeFilter: ['class', 'style', 'hidden'] }); }
        }
      };
      document.addEventListener('DOMContentLoaded', watchPanes);
      window.addEventListener('load', watchPanes);
      window.seaFmt.fitMetrics = fitMetrics;
    }
  } catch (e) { /* no observer: values keep their size */ }
})();
