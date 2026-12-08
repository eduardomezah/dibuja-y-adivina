// Conecta el juego con el servidor propio (reemplaza las salas y la vitrina de Claude).
(function () {
  var proto = location.protocol === 'https:' ? 'wss://' : 'ws://';
  var URL_WS = proto + location.host + '/ws';
  var me = Math.random().toString(36).slice(2, 12) + Math.random().toString(36).slice(2, 6);
  var ws = null, open = false, queue = [], connHandlers = [], rid = 0, pendingJoins = {};
  var current = null; // sala actual
  var dbSubs = {}, subN = 0;

  function raw(o) { if (open) ws.send(JSON.stringify(o)); else queue.push(o); }
  function setConn(c) { open = c; connHandlers.forEach(function (f) { try { f(c); } catch (e) {} }); }
  function connect() {
    try { ws = new WebSocket(URL_WS); } catch (e) { setTimeout(connect, 2000); return; }
    ws.onopen = function () {
      ws.send(JSON.stringify({ t: 'hello', peer: me }));
      setConn(true);
      if (current) { ws.send(JSON.stringify({ t: 'join', room: current.name, rid: 0 })); if (Object.keys(current.myPres).length) ws.send(JSON.stringify({ t: 'presence', data: current.myPres })); }
      Object.keys(dbSubs).forEach(function (id) { var q = dbSubs[id]; ws.send(JSON.stringify({ t: 'db_sub', id: id, col: q.col, order: q.order, dir: q.dir, limit: q.limit })); });
      var q = queue; queue = []; q.forEach(function (o) { if (o.t !== 'hello') ws.send(JSON.stringify(o)); });
    };
    ws.onclose = function () { setConn(false); setTimeout(connect, 1500); };
    ws.onerror = function () {};
    ws.onmessage = function (ev) {
      var m; try { m = JSON.parse(ev.data); } catch (e) { return; }
      if (m.t === 'joined') { var p = pendingJoins[m.rid]; if (p) { delete pendingJoins[m.rid]; m.ok ? p.res() : p.rej({ code: m.code || 'upstream_error', message: 'join' }); } return; }
      if (m.t === 'peers' && current && m.room === current.name) { current.setPeers(m.peers); return; }
      if (m.t === 'msg' && current) { current.deliver(m); return; }
      if (m.t === 'snap') { var s = dbSubs[m.id]; if (s) s.cb(m.docs); return; }
    };
  }
  connect();

  function makeRoom(name) {
    var handlers = {}, peerHandlers = [], peers = [{ peer: me, presence: {} }];
    var R = {
      name: name, myPres: {},
      setPeers: function (list) {
        var before = {}; peers.forEach(function (p) { before[p.peer] = p; });
        peers = list; var now = {}; list.forEach(function (p) { now[p.peer] = p; });
        var joined = list.filter(function (p) { return !before[p.peer]; }).map(pub), left = Object.keys(before).filter(function (k) { return !now[k]; }).map(function (k) { return pub(before[k]); });
        var ev = { peers: list.map(pub), joined: joined, left: left, updated: list.map(pub) };
        peerHandlers.forEach(function (f) { try { f(ev); } catch (e) {} });
      },
      deliver: function (m) { (handlers[m.topic] || []).forEach(function (f) { try { f({ topic: m.topic, data: m.data, peer: m.peer, by: null, isMe: false, sameTab: false, kind: 'viewer', guest: false }); } catch (e) {} }); }
    };
    function pub(p) { return { peer: p.peer, by: null, isMe: p.peer === me, sameTab: p.peer === me, kind: 'viewer', guest: false, presence: p.presence || {}, updatedAt: 0 }; }
    var api = {
      emit: function (topic, data) { raw({ t: 'emit', topic: topic, data: data }); return Promise.resolve(); },
      on: function (topic, fn) { (handlers[topic] = handlers[topic] || []).push(fn); return function () { handlers[topic] = (handlers[topic] || []).filter(function (f) { return f !== fn; }); }; },
      presence: function (patch) { Object.keys(patch || {}).forEach(function (k) { if (patch[k] === null) delete R.myPres[k]; else R.myPres[k] = patch[k]; }); raw({ t: 'presence', data: patch }); return Promise.resolve(); },
      peers: function () { var has = peers.some(function (p) { return p.peer === me; }); return (has ? peers : peers.concat([{ peer: me, presence: R.myPres }])).map(pub); },
      onPeers: function (fn) { peerHandlers.push(fn); setTimeout(function () { var l = api.peers(); fn({ peers: l, joined: [], left: [], updated: l }); }, 0); return function () {}; },
      onConnection: function (fn) { connHandlers.push(fn); setTimeout(function () { fn(open); }, 0); return function () {}; },
      connected: function () { return open; },
      leave: function () { raw({ t: 'leave' }); if (current === R) current = null; return Promise.resolve(); }
    };
    R.api = api; return R;
  }

  var base = {
    join: function (name) {
      return new Promise(function (res, rej) {
        if (current) raw({ t: 'leave' });
        var R = makeRoom(name); current = R; var id = ++rid;
        pendingJoins[id] = { res: function () { res(R.api); }, rej: rej };
        raw({ t: 'join', room: name, rid: id });
        setTimeout(function () { if (pendingJoins[id]) { delete pendingJoins[id]; res(R.api); } }, 6000);
      });
    },
    onConnection: function (fn) { connHandlers.push(fn); setTimeout(function () { fn(open); }, 0); return function () {}; }
  };

  var db = {
    doc: function (path) {
      return {
        set: function (data) { raw({ t: 'db_set', path: path, data: data }); return Promise.resolve(); },
        delete: function () { raw({ t: 'db_del', path: path }); return Promise.resolve(); }
      };
    },
    collection: function (col) {
      var q = { col: col, order: null, dir: 'desc', limit: 100 };
      var api = {
        orderBy: function (f, dir) { q.order = f; q.dir = dir || 'asc'; return api; },
        limit: function (n) { q.limit = n; return api; },
        onSnapshot: function (cb, err) {
          var id = 's' + (++subN);
          dbSubs[id] = { col: q.col, order: q.order, dir: q.dir, limit: q.limit, cb: function (docs) { cb({ docs: docs.map(function (d) { return { id: d.id, exists: true, data: function () { return d.data; } }; }), size: docs.length, empty: !docs.length, metadata: { fromCache: false }, docChanges: function () { return []; } }); } };
          raw({ t: 'db_sub', id: id, col: q.col, order: q.order, dir: q.dir, limit: q.limit });
          return function () { delete dbSubs[id]; };
        }
      };
      return api;
    }
  };

  window.claude = { use: function (name) { return Promise.resolve(name === 'room' ? base : name === 'db' ? db : null); } };
})();
