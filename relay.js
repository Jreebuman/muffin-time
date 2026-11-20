/* Muffin Time relay: a tiny stand-in for a shared "room", carried over a public MQTT relay.
   Each phone keeps one retained message (its presence) at  <ns>/<table>/p/<phoneId>.
   Everyone subscribes to the table, so every phone sees every other phone's presence.
   The relay clears a phone's message when it disconnects (MQTT last will). */
(function () {
  'use strict';
  var NS = 'muffintime-q7r2';
  var BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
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
      var client = null, connected = false, brokerIdx = 0, everConnected = false;
      var peers = new Map();
      var mine = {};
      var peerHs = [], connHs = [];
      var pubTimer = null, hbTimer = null, pruneTimer = null, giveUpTimer = null;
      var resolved = false;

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
      function setConn(c) { connected = c; connHs.forEach(function (h) { try { h(c); } catch (e) {} }); }
      function send() {
        if (!client || !connected) return;
        client.publish(topicFor(myId), JSON.stringify({ p: mine, hb: Date.now() }), { retain: true, qos: 0 });
      }
      function schedule() { if (pubTimer) return; pubTimer = setTimeout(function () { pubTimer = null; send(); }, 70); }

      function onMessage(topic, buf, packet) {
        var id = topic.slice(topic.lastIndexOf('/') + 1);
        if (id === myId) return;
        if (!buf || !buf.length) { if (peers.delete(id)) emitPeers(); return; }
        var msg; try { msg = JSON.parse(String(buf)); } catch (e) { return; }
        if (!msg || typeof msg !== 'object' || !msg.p || typeof msg.p !== 'object') return;
        if (packet && packet.retain && typeof msg.hb === 'number' && Date.now() - msg.hb > 60000) return; // stale leftover
        var raw = JSON.stringify(msg.p);
        var ex = peers.get(id);
        var now = Date.now();
        if (ex && ex.raw === raw) { ex.lastSeen = now; return; }
        peers.set(id, { peer: id, presence: Object.freeze(msg.p), raw: raw, updatedAt: now, lastSeen: now });
        emitPeers();
      }

      function connect() {
        var url = BROKERS[brokerIdx];
        client = window.mqtt.connect(url, {
          clientId: 'mt_' + myId, clean: true, keepalive: 20, connectTimeout: 6000, reconnectPeriod: 2000,
          will: { topic: topicFor(myId), payload: '', retain: true, qos: 0 }
        });
        client.on('connect', function () {
          everConnected = true; clearTimeout(giveUpTimer);
          client.subscribe(NS + '/' + code + '/p/+', { qos: 0 }, function () {
            setConn(true); send();
          });
          if (!resolved) { resolved = true; resolve(api); }
        });
        client.on('message', onMessage);
        client.on('close', function () { if (connected) setConn(false); });
        client.on('offline', function () { if (connected) setConn(false); });
        client.on('error', function () {});
        // first relay unreachable: try the next one once
        giveUpTimer = setTimeout(function () {
          if (everConnected) return;
          try { client.end(true); } catch (e) {}
          brokerIdx++;
          if (brokerIdx < BROKERS.length) connect();
          else if (!resolved) { resolved = true; resolve(null); }
        }, 7000);
      }

      function setCode(c) {
        c = cleanCode(c); if (c.length < 4 || c === code || !client) return;
        try { client.publish(topicFor(myId), '', { retain: true, qos: 0 }); client.unsubscribe(NS + '/' + code + '/p/+'); } catch (e) {}
        code = c;
        try { history.replaceState(null, '', '#' + code); } catch (e) { location.hash = code; }
        peers.clear(); emitPeers();
        client.options.will = { topic: topicFor(myId), payload: '', retain: true, qos: 0 };
        // the last will is fixed per connection, so reconnect to move it to the new table
        client.end(true, function () { connect(); });
        setConn(false);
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

      hbTimer = setInterval(function () { send(); }, 8000);
      pruneTimer = setInterval(function () {
        var now = Date.now(), gone = false;
        peers.forEach(function (x, id) { if (now - x.lastSeen > 25000) { peers.delete(id); gone = true; } });
        if (gone) emitPeers();
      }, 5000);
      window.addEventListener('pagehide', function () {
        try { if (client && connected) { client.publish(topicFor(myId), '', { retain: true, qos: 0 }); client.end(); } } catch (e) {}
      });
      connect();
    });
  };
})();
