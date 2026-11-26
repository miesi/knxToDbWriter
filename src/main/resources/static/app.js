// SPDX-License-Identifier: MIT
// Copyright 2026 Thomas Mieslinger
//
// Live update of the web pages and the switch buttons.
// - The server sends one Server-Sent Event "telegram" for each telegram with
//   a value (GET /api/events). The script updates all elements with the
//   attribute data-ga="<group address>". data-show tells which field.
// - A button with data-put="<group address>" sends PUT /api/ga/<address>
//   with {"value": ...}. The value comes from data-value or from the input
//   field in data-input.
(function () {
  'use strict';

  function pad(n) { return (n < 10 ? '0' : '') + n; }

  // Same format as Html.shortTime() on the server: "27.11. 10:15:30"
  function shortTime(iso) {
    var d = new Date(iso);
    return pad(d.getDate()) + '.' + pad(d.getMonth() + 1) + '. ' +
      pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  }

  function show(el, t) {
    var what = el.getAttribute('data-show');
    if (what === 'state') {
      el.textContent = t.value === 1 ? 'Ein' : (t.value === 0 ? 'Aus' : t.formatted);
      el.classList.toggle('on', t.value === 1);
      el.classList.toggle('off', t.value === 0);
    } else if (what === 'time') {
      el.textContent = shortTime(t.timestamp);
    } else if (what === 'source') {
      el.textContent = t.source;
      el.setAttribute('href', '/debug/geraet/' + t.source);
    } else {
      el.textContent = t.formatted;
    }
    el.classList.remove('changed');
    void el.offsetWidth; // restart the CSS animation
    el.classList.add('changed');
  }

  function message(text, isError) {
    var m = document.getElementById('message');
    if (!m) { return; }
    m.textContent = text;
    m.className = isError ? 'message error' : 'message';
  }

  function setLive(on) {
    var l = document.getElementById('live');
    if (!l) { return; }
    l.textContent = on ? 'live' : 'getrennt';
    l.className = on ? 'live on' : 'live off';
  }

  var events = new EventSource('/api/events');
  events.onopen = function () { setLive(true); };
  events.onerror = function () { setLive(false); };
  events.addEventListener('telegram', function (e) {
    var t = JSON.parse(e.data);
    var els = document.querySelectorAll('[data-ga="' + t.groupAddress + '"]');
    for (var i = 0; i < els.length; i++) { show(els[i], t); }
  });

  document.addEventListener('click', function (e) {
    var b = e.target.closest('button[data-put]');
    if (!b) { return; }
    var ga = b.getAttribute('data-put');
    var v = b.getAttribute('data-value');
    if (v === null) {
      var input = document.getElementById(b.getAttribute('data-input'));
      v = input ? input.value.trim() : '';
    }
    // A number stays a number in the JSON, all other texts stay texts.
    var value = (v !== '' && !isNaN(Number(v))) ? Number(v) : v;
    fetch('/api/ga/' + ga, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ value: value })
    }).then(function (r) {
      return r.json().then(function (j) {
        if (!r.ok) { throw new Error(j.error || ('HTTP ' + r.status)); }
        message('Gesendet: ' + ga + ' = ' + j.formatted, false);
      });
    }).catch(function (err) {
      message('Fehler: ' + err.message, true);
    });
  });
})();
