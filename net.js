// Guzur: o'yinchilar aloqasi. Bir vaqtda bir nechta bepul MQTT serverga ulanadi, bittasi ishlasa yetadi.
const BROKERS = [
  'wss://mqtt.eclipseprojects.io:443/mqtt',
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
];
const P = 'guzur-uz-7f3k/';
let ready = null;

function lib() {
  if (window.mqtt) return Promise.resolve();
  return new Promise((ok, no) => {
    const s = document.createElement('script');
    s.src = 'https://unpkg.com/mqtt@5.10.1/dist/mqtt.min.js';
    s.onload = ok;
    s.onerror = () => no(Error('net'));
    document.head.append(s);
  });
}

export function connect() {
  return ready ??= start().catch(e => { ready = null; throw e; });
}

async function start() {
  await lib();
  const subs = {}, live = {}, last = {}, ids = new Set(), links = [];

  function take(link, topic, text) {
    const k = topic.slice(P.length);
    let m;
    try { m = JSON.parse(text); } catch { return; }
    if (live[k]) { // bir martalik xabar (ovoz uchun)
      if (ids.has(m.i)) return;
      ids.add(m.i);
      return live[k](m.d);
    }
    if (typeof m.n !== 'number') return;
    link.seen[k] = Math.max(link.seen[k] || 0, m.n);
    if (last[k] && m.n <= last[k].n) return; // eski yoki takror
    last[k] = m;
    if (subs[k]) { subs[k].got = true; subs[k].f(m.d); }
  }

  const post = (link, k) => {
    link.seen[k] = last[k].n;
    return link.c.publishAsync(P + k, JSON.stringify(last[k]), { retain: true, qos: 1 });
  };

  await new Promise((ok, no) => {
    const t = setTimeout(() => { links.forEach(l => l.c.end(true)); no(Error('net')); }, 15000);
    for (const url of BROKERS) {
      const link = { c: mqtt.connect(url, { reconnectPeriod: 3000, connectTimeout: 10000 }), seen: {} };
      links.push(link);
      link.c.on('error', () => {});
      link.c.on('message', (topic, m) => take(link, topic, m.toString()));
      link.c.on('connect', () => {
        for (const k of [...Object.keys(subs), ...Object.keys(live)]) link.c.subscribe(P + k, { qos: 1 });
        // kech ulangan serverga yangi holatni yetkazib qo'yamiz
        setTimeout(() => {
          for (const k in last) if (link.c.connected && (link.seen[k] || 0) < last[k].n) post(link, k).catch(() => {});
        }, 1500);
        clearTimeout(t);
        ok();
      });
    }
  });

  const up = () => links.filter(l => l.c.connected);
  const off = k => up().forEach(l => l.c.unsubscribe(P + k));
  return {
    set(k, d) {
      last[k] = { n: (last[k]?.n || 0) + 1, d };
      if (subs[k]) { subs[k].got = true; setTimeout(() => subs[k]?.f(d)); }
      const a = up();
      return a.length ? Promise.any(a.map(l => post(l, k))) : Promise.reject(Error('net'));
    },
    sub(k, f) {
      const o = subs[k] = { f, got: false };
      if (last[k]) { o.got = true; setTimeout(() => subs[k] === o && f(last[k].d)); }
      up().forEach(l => l.c.subscribe(P + k, { qos: 1 }));
      setTimeout(() => { if (subs[k] === o && !o.got) f(null); }, 5000);
      return () => { delete subs[k]; delete last[k]; off(k); };
    },
    send(k, d) {
      const m = JSON.stringify({ i: Math.random().toString(36).slice(2), d });
      up().forEach(l => l.c.publish(P + k, m, { qos: 1 }));
    },
    on(k, f) {
      live[k] = f;
      up().forEach(l => l.c.subscribe(P + k, { qos: 1 }));
      return () => { delete live[k]; off(k); };
    },
  };
}
