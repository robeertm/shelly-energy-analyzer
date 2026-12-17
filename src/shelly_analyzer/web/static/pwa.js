/* Install-as-app helper.
 *
 * Android / desktop Chromium: the browser's own install prompt (beforeinstallprompt).
 * iPhone / iPad: Apple offers no install API, so the button opens a short guide
 * (Share -> Add to Home Screen).  The link sits quietly at the bottom of the page,
 * is hidden once the page runs as an app, and stays hidden after "hide".
 * Texts come from window.SEA_PWA.i18n (web.pwa.*).  Nothing here touches data. */
(function () {
  'use strict';
  if (window.__seaPwa) { return; }
  window.__seaPwa = true;

  var KEY = 'sea-pwa-dismissed';
  var cfg = window.SEA_PWA || {};
  var L = cfg.i18n || {};
  function t(k) { return L['web.pwa.' + k] || ''; }
  function url(p) { return (typeof window.seaUrl === 'function') ? window.seaUrl(p) : p; }

  // 1) A service worker (pass-through, no cache) makes the page installable.
  if ('serviceWorker' in navigator && window.isSecureContext) {
    try { navigator.serviceWorker.register(url('/sw.js')).catch(function () {}); } catch (e) { /* ignore */ }
  }

  var inFrame = false;
  try { inFrame = window.top !== window.self; } catch (e) { inFrame = true; }
  var standalone = (window.matchMedia && window.matchMedia('(display-mode: standalone)').matches) ||
    window.navigator.standalone === true;
  var ua = navigator.userAgent || '';
  var isIPad = /iPad/.test(ua) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1);
  var isIOS = /iPhone|iPod/.test(ua) || isIPad;
  var isAndroid = /Android/.test(ua);
  var deferred = null;
  var bar = null;

  function dismissed() { try { return localStorage.getItem(KEY) === '1'; } catch (e) { return false; } }
  if (inFrame || standalone || !t('install')) { return; }

  var css = document.createElement('style');
  css.textContent =
    '.sea-pwa{display:flex;justify-content:center;align-items:center;gap:4px;margin:18px 12px;' +
    'padding-bottom:env(safe-area-inset-bottom);font:500 13px/1.2 -apple-system,system-ui,"Segoe UI",Roboto,sans-serif}' +
    '.sea-pwa button{font:inherit;color:inherit;background:none;border:0;cursor:pointer;opacity:.75;' +
    'min-height:44px;display:inline-flex;align-items:center;gap:8px;padding:0 12px;border-radius:12px}' +
    '.sea-pwa button:hover,.sea-pwa button:focus-visible{opacity:1;background:rgba(128,128,128,.14)}' +
    '.sea-pwa .sea-pwa-x{min-width:44px;justify-content:center;font-size:20px;padding:0}' +
    '.sea-pwa svg{width:18px;height:18px;flex:none}' +
    '.sea-pwa-ov{position:fixed;inset:0;z-index:100000;background:rgba(3,10,22,.66);display:flex;' +
    'align-items:center;justify-content:center;padding:max(16px,env(safe-area-inset-top)) 16px max(16px,env(safe-area-inset-bottom));' +
    'font:15px/1.4 -apple-system,system-ui,"Segoe UI",Roboto,sans-serif}' +
    '.sea-pwa-card{background:#0f2a50;color:#f2f6fc;border:1px solid rgba(255,255,255,.14);border-radius:20px;' +
    'padding:22px 20px 18px;max-width:380px;width:100%;box-shadow:0 20px 50px rgba(0,0,0,.45)}' +
    '.sea-pwa-card h2{margin:0 0 6px;font-size:19px}' +
    '.sea-pwa-card p{margin:0 0 14px;opacity:.85}' +
    '.sea-pwa-card ol{list-style:none;margin:0 0 16px;padding:0;display:grid;gap:10px}' +
    '.sea-pwa-card li{display:flex;align-items:center;gap:12px;background:rgba(255,255,255,.07);' +
    'border-radius:14px;padding:10px 12px;min-height:56px}' +
    '.sea-pwa-card li b{flex:none;width:26px;height:26px;border-radius:50%;background:#ff9a1f;color:#0b1f3a;' +
    'display:inline-flex;align-items:center;justify-content:center;font-size:14px}' +
    '.sea-pwa-card li svg{flex:none;width:26px;height:26px;color:#8fd0ff}' +
    '.sea-pwa-card .sea-pwa-close{width:100%;min-height:48px;border:0;border-radius:14px;background:#2f7bff;' +
    'color:#fff;font-weight:600;font-size:16px;font-family:inherit;cursor:pointer}';
  document.head.appendChild(css);

  var SVG_SHARE = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 15V3"/><path d="M8 7l4-4 4 4"/><path d="M6 11H5a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h14a1 1 0 0 0 1-1v-8a1 1 0 0 0-1-1h-1"/></svg>';
  var SVG_ADD = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="4" y="4" width="16" height="16" rx="3"/><path d="M12 8v8M8 12h8"/></svg>';
  var SVG_MENU = '<svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><circle cx="12" cy="5" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="12" cy="19" r="1.8"/></svg>';
  var SVG_OK = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12l5 5 9-10"/></svg>';

  function esc(s) { return String(s).replace(/[&<>"]/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); }

  function guide() {
    var steps = isIOS
      ? [[SVG_SHARE, isIPad ? t('ios_step1_ipad') : t('ios_step1')], [SVG_ADD, t('ios_step2')], [SVG_OK, t('ios_step3')]]
      : [[SVG_MENU, t('android_step1')], [SVG_ADD, t('android_step2')], [SVG_OK, t('android_step3')]];
    var ov = document.createElement('div');
    ov.className = 'sea-pwa-ov';
    ov.setAttribute('role', 'dialog');
    ov.setAttribute('aria-modal', 'true');
    ov.innerHTML = '<div class="sea-pwa-card"><h2>' + esc(t('title')) + '</h2><p>' + esc(t('intro')) + '</p><ol>' +
      steps.map(function (s, i) { return '<li><b>' + (i + 1) + '</b>' + s[0] + '<span>' + esc(s[1]) + '</span></li>'; }).join('') +
      '</ol><button type="button" class="sea-pwa-close">' + esc(t('close')) + '</button></div>';
    function close() { document.removeEventListener('keydown', onKey); ov.remove(); }
    function onKey(e) { if (e.key === 'Escape') { close(); } }
    ov.addEventListener('click', function (e) { if (e.target === ov) { close(); } });
    ov.querySelector('.sea-pwa-close').addEventListener('click', close);
    document.addEventListener('keydown', onKey);
    document.body.appendChild(ov);
    ov.querySelector('.sea-pwa-close').focus();
  }

  function hide() { if (bar) { bar.remove(); bar = null; } }

  function show() {
    if (bar || dismissed() || !document.body) { return; }
    bar = document.createElement('div');
    bar.className = 'sea-pwa';
    bar.innerHTML = '<button type="button" class="sea-pwa-go">' + SVG_ADD + '<span>' + esc(t('install')) + '</span></button>' +
      '<button type="button" class="sea-pwa-x" aria-label="' + esc(t('dismiss')) + '" title="' + esc(t('dismiss')) + '">&times;</button>';
    bar.querySelector('.sea-pwa-go').addEventListener('click', function () {
      if (deferred) {
        var p = deferred; deferred = null;
        p.prompt();
        if (p.userChoice) { p.userChoice.then(function (r) { if (r && r.outcome === 'accepted') { hide(); } }); }
      } else {
        guide();
      }
    });
    bar.querySelector('.sea-pwa-x').addEventListener('click', function () {
      try { localStorage.setItem(KEY, '1'); } catch (e) { /* ignore */ }
      hide();
    });
    // On the dashboard (an app shell with a fixed tab bar) the link closes the Live tab;
    // on other pages it sits at the end of the page.
    var host = document.getElementById('pane-live');
    (host || document.body).appendChild(bar);
  }

  window.addEventListener('beforeinstallprompt', function (e) {
    e.preventDefault();
    deferred = e;
    show();
  });
  window.addEventListener('appinstalled', function () { deferred = null; hide(); });

  // Phones without an install prompt (iOS, or Android over plain http): show the guide button.
  function ready() { if (isIOS || isAndroid) { show(); } }
  if (document.readyState === 'loading') { document.addEventListener('DOMContentLoaded', ready); } else { ready(); }
})();
