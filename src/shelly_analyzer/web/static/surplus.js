/* Solar surplus card on the Solar tab: when is there spare sunshine and what
   could be moved into it. Data: /api/surplus (own measurements only). */
(function () {
  'use strict';
  var month = new Date().getMonth() + 1;
  var data = null, fetched = 0, sig = '', busy = false;

  function num(v, dig) {
    return Number(v).toLocaleString(document.documentElement.lang || undefined,
      {minimumFractionDigits: dig, maximumFractionDigits: dig});
  }
  function monthName(m, style) {
    return new Intl.DateTimeFormat(document.documentElement.lang || undefined, {month: style})
      .format(new Date(2021, m - 1, 15));
  }
  function box() { return document.getElementById('surplus-card'); }
  function muted(text) { return '<div style="font-size:12px;color:var(--muted);margin-top:6px;max-width:90ch">' + text + '</div>'; }

  function heatmap(profile) {
    var max = 0.0001;
    profile.forEach(function (p) { (p.hours || []).forEach(function (v) { max = Math.max(max, v); }); });
    var grid = 'display:grid;grid-template-columns:3.2em repeat(24,minmax(0,1fr));gap:1px;align-items:center';
    var h = '<div style="margin-top:8px">';
    profile.forEach(function (p) {
      h += '<div style="' + grid + ';margin-bottom:1px' + (p.month === month ? ';outline:1px solid var(--accent,#3b82f6)' : '') + '">' +
        '<span style="font-size:10px;color:var(--muted);white-space:nowrap">' + esc(monthName(p.month, 'short')) + '</span>';
      for (var i = 0; i < 24; i++) {
        var v = p.hours ? p.hours[i] : null;
        var a = v == null ? 0 : v / max;
        h += '<span title="' + i + ':00 · ' + (v == null ? '–' : num(v, 2) + ' kWh') + '" style="height:12px;border-radius:2px;background:' +
          (v == null ? 'transparent;border:1px dashed var(--border)' :
            'linear-gradient(rgba(245,158,11,' + a.toFixed(2) + '),rgba(245,158,11,' + a.toFixed(2) + ')),var(--chipbg)') + '"></span>';
      }
      h += '</div>';
    });
    h += '<div style="' + grid + ';font-size:10px;color:var(--muted)"><span></span>';
    [0, 6, 12, 18].forEach(function (x) { h += '<span style="grid-column:span 6">' + x + ':00</span>'; });
    return h + '</div></div>';
  }

  function render() {
    var el = box(), d = data;
    if (!el || !d) return;
    var title = '<div class="card" style="margin-top:8px"><div class="card-title">' + t('web.sp.title', 'Using spare solar power') + '</div>';
    if (!d.ok) { el.innerHTML = ''; return; }
    if (!d.available) {
      var why = {no_data: t('web.sp.no_data', 'Not enough full days of grid measurements yet.'),
        no_surplus: t('web.sp.no_surplus', 'No surplus has been measured at the grid meter yet.')}[d.reason];
      el.innerHTML = why ? title + muted(why) + '</div>' : '';
      return;
    }
    var p = d.profile[month - 1], e = d.estimate;
    var h = title + muted(t('web.sp.intro', 'Typical surplus that left for the grid, by month and hour, from your own measurements.'));
    h += heatmap(d.profile);

    h += '<div style="display:flex;flex-wrap:wrap;gap:8px 16px;align-items:center;margin-top:10px">' +
      '<select id="surplus-month" aria-label="' + esc(t('web.sp.month', 'Month')) + '" style="min-height:44px;font-size:13px;padding:8px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--fg)">';
    d.profile.forEach(function (q) {
      h += '<option value="' + q.month + '"' + (q.month === month ? ' selected' : '') + '>' + esc(monthName(q.month, 'long')) + '</option>';
    });
    h += '</select><div style="font-size:13px">';
    if (!p.days) h += t('web.sp.month_empty', 'No measured days in this month yet.');
    else if (!p.window) h += t('web.sp.month_none', 'Hardly any surplus in this month.');
    else h += '<b>' + t('web.sp.best', 'Best time: {from}:00 to {to}:00', {from: p.window.from, to: p.window.to}) + '</b> · ' +
      t('web.sp.per_day', '{kwh} kWh surplus on a typical day', {kwh: num(p.per_day_kwh, 1)});
    if (p.days) h += ' <span style="color:var(--muted)">(' + t('web.sp.days', 'measured days: {n}', {n: p.days}) + ')</span>';
    h += '</div></div>';

    h += '<div class="card-title" style="margin-top:14px;font-size:13px">' + t('web.sp.devices', 'Which consumers could run at another time?') + '</div>';
    if (!d.devices.length) h += muted(t('web.sp.no_devices', 'There is no device that could be marked.'));
    h += '<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(min(260px,100%),1fr));gap:0 16px">';
    d.devices.forEach(function (x, i) {
      var r = (e.devices || {})[x.key];
      h += '<label style="display:flex;align-items:center;gap:10px;min-height:44px;cursor:pointer;font-size:13px">' +
        '<input type="checkbox" data-i="' + i + '"' + (x.marked ? ' checked' : '') + ' style="width:20px;height:20px;flex:none">' +
        '<span style="min-width:0;overflow-wrap:anywhere">' + esc(x.name) +
        (r ? '<br><span style="font-size:11px;color:var(--muted)">' + t('web.sp.dev_line', 'about {kwh} kWh movable', {kwh: num(r.shift_kwh, 0)}) + '</span>' : '') +
        '</span></label>';
    });
    h += '</div>';

    if (d.devices.some(function (x) { return x.marked; })) {
      h += '<div class="metric-grid" style="margin-top:10px">' +
        metricCardHtml(t('web.sp.more_self', 'More self-consumption (estimate)'), num(e.shift_kwh, 0) + ' kWh', '') +
        metricCardHtml(t('web.sp.saved', 'Saved (estimate)'), num(e.saved_eur, 2) + ' €', '') +
        '</div>';
      h += muted(t('web.sp.basis', 'Estimate from {n} measured days of the last twelve months: grid energy of the marked consumers moved into the surplus of the same day. Each moved kWh saves {price} € and gives up {feed} € of feed-in. Power limits and habits are not considered.',
        {n: e.days, price: num(e.price, 3), feed: num(e.feed_in, 3)}));
    } else {
      h += muted(t('web.sp.pick', 'Tick what you could start at another time, for example a washing machine or a car charger.'));
    }
    el.innerHTML = h + '</div>';

    var sel = document.getElementById('surplus-month');
    sel.addEventListener('change', function () { month = parseInt(sel.value, 10); render(); });
    el.querySelectorAll('input[type=checkbox]').forEach(function (c) {
      c.addEventListener('change', function () { mark(d.devices[+c.dataset.i].key, c.checked, c); });
    });
  }

  async function mark(key, on, input) {
    input.disabled = true;
    try {
      var r = await fetch(seaUrl('/api/surplus/shiftable'), {method: 'POST',
        headers: {'Content-Type': 'application/json'}, body: JSON.stringify({key: key, on: on})});
      if (!r.ok) throw new Error(r.status);
      data = await r.json();
      sig = JSON.stringify(data);
      render();
    } catch (err) {
      input.checked = !on;
      input.disabled = false;
    }
  }

  /* Called by the Solar tab, also on its refresh timer: fetch at most every
     five minutes and redraw only when something changed. */
  window.loadSurplus = async function () {
    var el = box();
    if (!el || busy || (data && el.firstChild && Date.now() - fetched < 300000)) return;
    busy = true;
    try {
      var r = await fetch(seaUrl('/api/surplus'));
      if (!r.ok) throw new Error(r.status);
      var d = await r.json();
      fetched = Date.now();
      var s = JSON.stringify(d);
      if (s !== sig || !el.firstChild) { data = d; sig = s; render(); }
    } catch (err) {
      /* the card stays as it is; the next refresh asks again */
    } finally {
      busy = false;
    }
  };
})();
