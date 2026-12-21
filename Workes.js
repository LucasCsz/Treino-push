// Treino — servidor de notificações (cole este código no editor do Cloudflare Worker)
// Precisa de: banco D1 ligado com o nome DB e um gatilho Cron "* * * * *" (a cada minuto).
// As chaves das notificações são criadas sozinhas no primeiro uso.

const CORS = { "access-control-allow-origin": "*", "access-control-allow-methods": "GET,POST,OPTIONS", "access-control-allow-headers": "content-type" };
const json = (o, s = 200) => new Response(JSON.stringify(o), { status: s, headers: { "content-type": "application/json", "cache-control": "no-store", ...CORS } });
const sleep = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms)));

export default {
  async fetch(req, env, ctx) {
    if (req.method === "OPTIONS") return new Response(null, { headers: CORS });
    const path = new URL(req.url).pathname.replace(/\/+$/, "");
    if (!env.DB) return json({ error: "Falta ligar o banco D1 com o nome DB" }, 500);
    await init(env);
    if (path === "/api/config" || path === "") return json({ ok: true, publicKey: (await keys(env)).pub });
    if (req.method !== "POST" || !path.startsWith("/api/")) return json({ error: "rota" }, 404);
    let b = {};
    try { b = await req.json(); } catch {}
    const route = path.slice(5);

    if (route === "subscribe") {
      if (!b.sub?.endpoint || !b.sub?.keys?.p256dh) return json({ error: "sub" }, 400);
      const id = await sha(b.sub.endpoint);
      const tz = Number.isFinite(b.tz) ? b.tz : 180;
      const daily = b.daily || { on: false };
      const next = nextDaily(daily, tz, Date.now());
      await env.DB.prepare("INSERT INTO subs(id,sub,tz,daily,next,subject) VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET sub=excluded.sub,tz=excluded.tz,daily=excluded.daily,next=excluded.next,subject=excluded.subject")
        .bind(id, JSON.stringify(b.sub), tz, JSON.stringify(daily), next, "https://" + new URL(req.url).host).run();
      return json({ id, next });
    }
    const id = String(b.id || "");
    const rec = await getSub(env, id);
    if (!rec) return json({ error: "desconhecido" }, 404);

    if (route === "rest") {
      const now = Date.now(), at = Math.min(Math.max(Number(b.at) || now, now), now + 30 * 60000);
      await env.DB.prepare("INSERT INTO rest(id,at,title,body) VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET at=excluded.at,title=excluded.title,body=excluded.body")
        .bind(id, at, String(b.title || "Descanso concluído").slice(0, 80), String(b.body || "").slice(0, 200)).run();
      if (at - now < 29000) ctx.waitUntil(sleep(at - Date.now()).then(() => fireRest(env, id, at)));
      return json({ ok: true, at });
    }
    if (route === "cancel") { await env.DB.prepare("DELETE FROM rest WHERE id=?").bind(id).run(); return json({ ok: true }); }
    if (route === "unsubscribe") { await env.DB.batch([env.DB.prepare("DELETE FROM rest WHERE id=?").bind(id), env.DB.prepare("DELETE FROM subs WHERE id=?").bind(id)]); return json({ ok: true }); }
    if (route === "test") {
      const s = await sendPush(env, rec, { title: String(b.title || "Teste").slice(0, 80), body: String(b.body || "").slice(0, 400), tag: "teste" });
      return json({ ok: s < 300, status: s }, s < 300 ? 200 : 502);
    }
    return json({ error: "rota" }, 404);
  },

  // A cada minuto: pega o que vence no próximo minuto e envia no segundo exato.
  async scheduled(ev, env, ctx) {
    if (!env.DB) return;
    await init(env);
    const now = Date.now(), until = now + 62000, jobs = [];
    const { results: rests } = await env.DB.prepare("SELECT id,at FROM rest WHERE at<=?").bind(until).all();
    for (const r of rests) jobs.push(sleep(r.at - Date.now()).then(() => fireRest(env, r.id, r.at)));
    const { results: subs } = await env.DB.prepare("SELECT * FROM subs WHERE next>0 AND next<=?").bind(until).all();
    for (const s of subs) jobs.push(sleep(s.next - Date.now()).then(() => fireDaily(env, s)));
    ctx.waitUntil(Promise.all(jobs));
    await Promise.all(jobs);
  },
};

/* ---------- banco ---------- */
let ready = false;
async function init(env) {
  if (ready) return;
  await env.DB.batch([
    env.DB.prepare("CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)"),
    env.DB.prepare("CREATE TABLE IF NOT EXISTS subs(id TEXT PRIMARY KEY, sub TEXT, tz INTEGER, daily TEXT, next INTEGER, subject TEXT)"),
    env.DB.prepare("CREATE TABLE IF NOT EXISTS rest(id TEXT PRIMARY KEY, at INTEGER, title TEXT, body TEXT)"),
  ]);
  ready = true;
}
async function getSub(env, id) {
  const r = await env.DB.prepare("SELECT * FROM subs WHERE id=?").bind(id).first();
  return r ? { ...r, sub: JSON.parse(r.sub), daily: JSON.parse(r.daily || "{}") } : null;
}
async function fireRest(env, id, at) {
  const row = await env.DB.prepare("DELETE FROM rest WHERE id=? AND at=? RETURNING title,body").bind(id, at).first();
  if (!row) return; // já enviado, adiado ou cancelado
  const rec = await getSub(env, id);
  if (rec) await deliver(env, id, rec, { title: row.title, body: row.body, tag: "descanso" });
}
async function fireDaily(env, s) {
  const rec = { ...s, sub: JSON.parse(s.sub), daily: JSON.parse(s.daily || "{}") };
  const next = nextDaily(rec.daily, rec.tz, s.next + 60000);
  const r = await env.DB.prepare("UPDATE subs SET next=? WHERE id=? AND next=?").bind(next, s.id, s.next).run();
  if (!r.meta || r.meta.changes !== 1) return;
  const dow = new Date(s.next - rec.tz * 60000).getUTCDay();
  const m = rec.daily.msgs?.[dow];
  if (m) await deliver(env, s.id, rec, { title: m.title, body: m.body, tag: "treino-do-dia" });
}
async function deliver(env, id, rec, msg) {
  try {
    const s = await sendPush(env, rec, msg);
    if (s === 404 || s === 410) await env.DB.batch([env.DB.prepare("DELETE FROM subs WHERE id=?").bind(id), env.DB.prepare("DELETE FROM rest WHERE id=?").bind(id)]);
  } catch {}
}

/* ---------- próximo horário do treino do dia, no fuso do celular ---------- */
function nextDaily(d, tz, from) {
  if (!d || !d.on || !d.days?.length || !/^\d\d:\d\d$/.test(d.time || "")) return 0;
  const [hh, mm] = d.time.split(":").map(Number);
  const local = new Date(from - tz * 60000);
  for (let k = 0; k < 8; k++) {
    const day = new Date(Date.UTC(local.getUTCFullYear(), local.getUTCMonth(), local.getUTCDate() + k, hh, mm));
    const utc = day.getTime() + tz * 60000;
    if (utc > from + 5000 && d.days.includes(day.getUTCDay())) return utc;
  }
  return 0;
}

/* ---------- utilidades ---------- */
const te = new TextEncoder();
const b64u = (buf) => btoa(String.fromCharCode(...new Uint8Array(buf))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const unb64u = (s) => Uint8Array.from(atob(s.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((s.length + 3) % 4)), (c) => c.charCodeAt(0));
const concat = (...a) => { const o = new Uint8Array(a.reduce((x, y) => x + y.length, 0)); let p = 0; for (const x of a) { o.set(x, p); p += x.length; } return o; };
async function sha(s) { return [...new Uint8Array(await crypto.subtle.digest("SHA-256", te.encode(s)))].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 32); }
async function hkdf(salt, ikm, info, len) {
  const k = await crypto.subtle.importKey("raw", ikm, "HKDF", false, ["deriveBits"]);
  return new Uint8Array(await crypto.subtle.deriveBits({ name: "HKDF", hash: "SHA-256", salt, info }, k, len * 8));
}

/* ---------- chaves VAPID: criadas uma vez e guardadas no banco ---------- */
let K = null;
async function keys(env) {
  if (K) return K;
  let row = await env.DB.prepare("SELECT v FROM kv WHERE k='vapid'").first();
  if (!row) {
    const kp = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
    const v = JSON.stringify({ jwk: await crypto.subtle.exportKey("jwk", kp.privateKey), pub: b64u(await crypto.subtle.exportKey("raw", kp.publicKey)) });
    await env.DB.prepare("INSERT OR IGNORE INTO kv(k,v) VALUES('vapid',?)").bind(v).run();
    row = await env.DB.prepare("SELECT v FROM kv WHERE k='vapid'").first();
  }
  const v = JSON.parse(row.v);
  K = { pub: v.pub, key: await crypto.subtle.importKey("jwk", v.jwk, { name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]) };
  return K;
}

/* ---------- Web Push (RFC 8291 aes128gcm + VAPID) ---------- */
async function encrypt(sub, payload) {
  const uaPub = unb64u(sub.keys.p256dh), auth = unb64u(sub.keys.auth);
  const eph = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveBits"]);
  const asPub = new Uint8Array(await crypto.subtle.exportKey("raw", eph.publicKey));
  const uaKey = await crypto.subtle.importKey("raw", uaPub, { name: "ECDH", namedCurve: "P-256" }, false, []);
  const shared = new Uint8Array(await crypto.subtle.deriveBits({ name: "ECDH", public: uaKey }, eph.privateKey, 256));
  const ikm = await hkdf(auth, shared, concat(te.encode("WebPush: info\0"), uaPub, asPub), 32);
  const salt = crypto.getRandomValues(new Uint8Array(16));
  const cek = await hkdf(salt, ikm, te.encode("Content-Encoding: aes128gcm\0"), 16);
  const nonce = await hkdf(salt, ikm, te.encode("Content-Encoding: nonce\0"), 12);
  const key = await crypto.subtle.importKey("raw", cek, "AES-GCM", false, ["encrypt"]);
  const ct = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, key, concat(te.encode(payload), new Uint8Array([2]))));
  const head = new Uint8Array(21); head.set(salt, 0); new DataView(head.buffer).setUint32(16, 4096); head[20] = 65;
  return concat(head, asPub, ct);
}
async function sendPush(env, rec, msg) {
  const k = await keys(env);
  const h = b64u(te.encode(JSON.stringify({ typ: "JWT", alg: "ES256" })));
  const c = b64u(te.encode(JSON.stringify({ aud: new URL(rec.sub.endpoint).origin, exp: Math.floor(Date.now() / 1000) + 12 * 3600, sub: rec.subject || "mailto:treino@example.com" })));
  const sig = b64u(await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, k.key, te.encode(h + "." + c)));
  const r = await fetch(rec.sub.endpoint, {
    method: "POST",
    headers: { Authorization: `vapid t=${h}.${c}.${sig}, k=${k.pub}`, "Content-Encoding": "aes128gcm", "Content-Type": "application/octet-stream", TTL: "600", Urgency: "high" },
    body: await encrypt(rec.sub, JSON.stringify(msg)),
  });
  return r.status;
}


