/* Muffin Time relay: a tiny stand-in for a shared "room", carried over public MQTT relays.
   Each phone keeps one retained message (its presence) at  <ns>/<table>/p/<phoneId>.
   Everyone subscribes to the table, so every phone sees every other phone's presence.
   The relay clears a phone's message when it disconnects (MQTT last will).

   Every phone joins BOTH relays at once and sends each message to both. A message counts
   from whichever relay delivers it first; the slower copy is dropped by its sequence number.
   A phone that can't reach one relay still meets the table on the other.
   Measured from Amman: HiveMQ relays a message in ~0.07s but sometimes refuses new
   connections; EMQX connects reliably but takes 0.5-3s per message. */
(function () {
  'use strict';
  var NS = 'muffintime-q7r2';
  var BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'];
  try {
    var q = new URLSearchParams(location.search).get('relay');
    if (q && /^wss?:\/\//.test(q)) BROKERS = [q];
  } catch (e) {}
  var ALPH = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';

  function cleanCode(s) { return String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8); }
  function newCode() { var c = ''; for (var i = 0; i < 5; i++) c += ALPH[Math.floor(Math.random() * ALPH.length)]; return c; }
  function rid() { return Math.random().toString(36).slice(2, 10); }

  var code = cleanCode(location.hash.slice(1));
  if (code.length < 4) { code = newCode(); try { history.replaceState(null, '', '#' + code); } catch (e) { location.hash = code; } }

  window.relayTable = {
    get code() { return code; },
    link: function () { return location.origin + location.pathname + '#' + code; },
    clean: cleanCode
  };

  window.startRelay = function () {
    return new Promise(function (resolve) {
      if (!window.mqtt || !window.mqtt.connect) { resolve(null); return; }
      var myId = 'p' + rid() + rid();
      var links = [];            // one per relay: { client, up }
      var connected = false, resolved = false, seq = 0;
      var peers = new Map();
      var mine = {};
      var peerHs = [], connHs = [];
      var pubTimer = null, hbTimer = null, pruneTimer = null, giveUpTimer = null;

      function topicFor(id) { return NS + '/' + code + '/p/' + id; }
      function snapshot() {
        var arr = [];
        peers.forEach(function (x) {
          arr.push(Object.freeze({ peer: x.peer, sameTab: false, isMe: false, kind: 'viewer', guest: false, by: null, presence: x.presence, updatedAt: x.updatedAt }));
        });
        arr.push(Object.freeze({ peer: myId, sameTab: true, isMe: true, kind: 'viewer', guest: false, by: null, presence: mine, updatedAt: Date.now() }));
        return arr;
      }
      var emitQueued = false;
      function emitPeers() {
        if (emitQueued) return; emitQueued = true;
        setTimeout(function () { emitQueued = false; var s = snapshot(); peerHs.forEach(function (h) { try { h({ peers: s, joined: [], left: [], updated: [] }); } catch (e) {} }); }, 0);
      }
      function refreshConn() {
        var c = links.some(function (l) { return l.up; });
        if (c === connected) return;
        connected = c; connHs.forEach(function (h) { try { h(c); } catch (e) {} });
      }
      function send() {
        if (!connected) return;
        seq++;
        var payload = JSON.stringify({ p: mine, hb: Date.now(), q: seq });
        links.forEach(function (l) { if (l.up) { try { l.client.publish(topicFor(myId), payload, { retain: true, qos: 0 }); } catch (e) {} } });
      }
      function schedule() { if (pubTimer) return; pubTimer = setTimeout(function () { pubTimer = null; send(); }, 30); }

      function onMessage(idx, topic, buf, packet) {
        var id = topic.slice(topic.lastIndexOf('/') + 1);
        if (id === myId) return;
        var ex = peers.get(id);
        if (!buf || !buf.length) {
          // that phone left this relay; it's gone once it has left every relay we saw it on
          if (ex) { ex.via[idx] = false; if (!ex.via.some(Boolean)) { peers.delete(id); emitPeers(); } }
          return;
        }
        var msg; try { msg = JSON.parse(String(buf)); } catch (e) { return; }
        if (!msg || typeof msg !== 'object' || !msg.p || typeof msg.p !== 'object') return;
        if (packet && packet.retain && typeof msg.hb === 'number' && Date.now() - msg.hb > 60000) return; // stale leftover
        var now = Date.now();
        var mq = typeof msg.q === 'number' ? msg.q : null;
        if (ex && mq !== null && ex.q !== null && mq <= ex.q) { ex.via[idx] = true; ex.lastSeen = now; return; } // slower copy
        var raw = JSON.stringify(msg.p);
        if (ex) {
          ex.q = mq; ex.via[idx] = true; ex.lastSeen = now;
          if (ex.raw === raw) return;
          ex.presence = Object.freeze(msg.p); ex.raw = raw; ex.updatedAt = now;
        } else {
          var via = []; via[idx] = true;
          peers.set(id, { peer: id, presence: Object.freeze(msg.p), raw: raw, updatedAt: now, lastSeen: now, q: mq, via: via });
        }
        emitPeers();
      }

      function connect(idx) {
        var l = links[idx] || (links[idx] = { client: null, up: false });
        var c = window.mqtt.connect(BROKERS[idx], {
          clientId: 'mt_' + myId, clean: true, keepalive: 20, connectTimeout: 6000, reconnectPeriod: 2000,
          will: { topic: topicFor(myId), payload: '', retain: true, qos: 0 }
        });
        l.client = c; l.up = false; l.log = l.log || [];
        var t0 = Date.now();
        function note(s) { l.log.push(((Date.now() - t0) / 1000).toFixed(1) + 's ' + s); if (l.log.length > 12) l.log.shift(); }
        c.on('connect', function () { note('connected'); });
        c.on('close', function () { note('closed'); });
        c.on('error', function (e) { note('error ' + (e && e.message)); });
        function down() { if (l.client === c && l.up) { l.up = false; refreshConn(); } }
        c.on('connect', function () {
          if (l.client !== c) return;
          c.subscribe(NS + '/' + code + '/p/+', { qos: 0 }, function () {
            if (l.client !== c) return;
            l.up = true; refreshConn(); send();
          });
          if (!resolved) { resolved = true; clearTimeout(giveUpTimer); resolve(api); }
        });
        c.on('message', function (t, b, p) { if (l.client === c) onMessage(idx, t, b, p); });
        c.on('close', down);
        c.on('offline', down);
        c.on('error', function () {});
      }

      function setCode(c) {
        c = cleanCode(c); if (c.length < 4 || c === code || !links.length) return;
        links.forEach(function (l) { try { if (l.up) l.client.publish(topicFor(myId), '', { retain: true, qos: 0 }); } catch (e) {} });
        code = c;
        try { history.replaceState(null, '', '#' + code); } catch (e) { location.hash = code; }
        peers.clear(); emitPeers();
        // the last will is fixed per connection, so reconnect to move it to the new table
        links.forEach(function (l, i) {
          var old = l.client; l.up = false; l.client = null;
          try { old.end(true, function () { connect(i); }); } catch (e) { connect(i); }
        });
        refreshConn();
      }

      var api = Object.freeze({
        presence: function (patch) {
          for (var k in patch) { if (patch[k] === null) delete mine[k]; else mine[k] = patch[k]; }
          schedule(); emitPeers();
          return Promise.resolve();
        },
        onPeers: function (h) { peerHs.push(h); emitPeers(); return function () { peerHs = peerHs.filter(function (x) { return x !== h; }); }; },
        onConnection: function (h) { connHs.push(h); setTimeout(function () { h(connected); }, 0); return function () { connHs = connHs.filter(function (x) { return x !== h; }); }; },
        peers: snapshot,
        connected: function () { return connected; },
        setCode: setCode
      });
      // for troubleshooting from the browser console: which relays this phone is on
      window.relayStatus = function () { return BROKERS.map(function (b, i) { return { relay: b, up: !!(links[i] && links[i].up), log: (links[i] && links[i].log) || [] }; }); };

      hbTimer = setInterval(function () { send(); }, 8000);
      pruneTimer = setInterval(function () {
        var now = Date.now(), gone = false;
        peers.forEach(function (x, id) { if (now - x.lastSeen > 25000) { peers.delete(id); gone = true; } });
        if (gone) emitPeers();
      }, 5000);
      window.addEventListener('pagehide', function () {
        links.forEach(function (l) { try { if (l.up) { l.client.publish(topicFor(myId), '', { retain: true, qos: 0 }); l.client.end(); } } catch (e) {} });
      });
      // no relay reachable at all: run on this device only
      giveUpTimer = setTimeout(function () {
        if (resolved) return;
        resolved = true;
        links.forEach(function (l) { try { l.client.end(true); } catch (e) {} });
        resolve(null);
      }, 12000);
      for (var i = 0; i < BROKERS.length; i++) connect(i);
    });
  };
})();
