// Treino — servidor de notificações (cole este código no editor do Cloudflare Worker)
// Precisa de: banco D1 ligado com o nome DB e um gatilho Cron "* * * * *" (a cada minuto).
// As chaves das notificações são criadas sozinhas no primeiro uso.
// Também guarda as contas (login) e o treino de cada pessoa.
// IA (opcional): ligue o Workers AI com o nome AI para usar "Montar com IA".

const CORS = { "access-control-allow-origin": "*", "access-control-allow-methods": "GET,POST,OPTIONS", "access-control-allow-headers": "content-type,authorization" };
const json = (o, s = 200) => new Response(JSON.stringify(o), { status: s, headers: { "content-type": "application/json", "cache-control": "no-store", ...CORS } });
const sleep = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms)));

export default {
  async fetch(req, env, ctx) {
    if (req.method === "OPTIONS") return new Response(null, { headers: CORS });
    const path = new URL(req.url).pathname.replace(/\/+$/, "");
    if (!env.DB) return json({ error: "Falta ligar o banco D1 com o nome DB" }, 500);
    await init(env);
    if (path === "/api/config" || path === "") return json({ ok: true, publicKey: (await keys(env)).pub, accounts: true, mail: mailReady(env), google: GOOGLE_ID(env) });
    if (path === "/api/data") return dataRoute(req, env);
    if (path.startsWith("/api/auth/")) return authRoute(req, env, path.slice(10));
    if (path === "/api/ai/plan") return aiRoute(req, env, "plan");
    if (path === "/api/ai/transcribe") return aiRoute(req, env, "transcribe");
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
    env.DB.prepare("CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY, email TEXT UNIQUE, name TEXT, salt TEXT, hash TEXT, created INTEGER)"),
    env.DB.prepare("CREATE TABLE IF NOT EXISTS sessions(tok TEXT PRIMARY KEY, uid TEXT, exp INTEGER)"),
    env.DB.prepare("CREATE TABLE IF NOT EXISTS udata(uid TEXT PRIMARY KEY, data TEXT, upd INTEGER)"),
    env.DB.prepare("CREATE TABLE IF NOT EXISTS attempts(k TEXT PRIMARY KEY, n INTEGER, until INTEGER)"),
    env.DB.prepare("CREATE TABLE IF NOT EXISTS resets(tok TEXT PRIMARY KEY, uid TEXT, exp INTEGER)"),
  ]);
  try { await env.DB.prepare("ALTER TABLE users ADD COLUMN rec TEXT").run(); } catch {}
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

/* ---------- contas: cadastro, login e treino de cada pessoa ---------- */
const ITER = 50000;
async function pepper(env) {
  let r = await env.DB.prepare("SELECT v FROM kv WHERE k='pepper'").first();
  if (!r) { await env.DB.prepare("INSERT OR IGNORE INTO kv(k,v) VALUES('pepper',?)").bind(b64u(crypto.getRandomValues(new Uint8Array(32)))).run(); r = await env.DB.prepare("SELECT v FROM kv WHERE k='pepper'").first(); }
  return r.v;
}
async function hashPw(env, pw, salt) {
  const k = await crypto.subtle.importKey("raw", te.encode(pw + "\u0000" + (await pepper(env))), "PBKDF2", false, ["deriveBits"]);
  return b64u(await crypto.subtle.deriveBits({ name: "PBKDF2", hash: "SHA-256", salt: unb64u(salt), iterations: ITER }, k, 256));
}
const same = (a, b) => { if (a.length !== b.length) return false; let d = 0; for (let i = 0; i < a.length; i++) d |= a.charCodeAt(i) ^ b.charCodeAt(i); return d === 0; };
/* código de recuperação: 12 letras/números, guardado só como hash */
const ALPH = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
function newCode() { const a = crypto.getRandomValues(new Uint8Array(12)); let c = ""; for (let i = 0; i < 12; i++) { c += ALPH[a[i] % 32]; if (i % 4 === 3 && i < 11) c += "-"; } return c; }
const normCode = (c) => String(c || "").toUpperCase().replace(/[^A-Z0-9]/g, "").replace(/O/g, "0").replace(/[IL]/g, "1");
async function setRec(env, id, salt) { const c = newCode(); await env.DB.prepare("UPDATE users SET rec=? WHERE id=?").bind(await hashPw(env, "rec:" + normCode(c), salt), id).run(); return c; }
/* ---------- e-mail (Brevo ou Resend) ---------- */
const APP_URL = (env) => String(env.APP_URL || "https://gym.anastazzi.workers.dev").replace(/\/+$/, "");
const mailReady = (env) => !!(env.MAIL_FROM && (env.BREVO_API_KEY || env.RESEND_API_KEY));
async function sendMail(env, to, subject, html, text) {
  const from = String(env.MAIL_FROM), name = String(env.MAIL_NAME || "Treino da semana");
  let r;
  if (env.BREVO_API_KEY) {
    r = await fetch("https://api.brevo.com/v3/smtp/email", { method: "POST", headers: { "api-key": env.BREVO_API_KEY, "content-type": "application/json", accept: "application/json" }, body: JSON.stringify({ sender: { email: from, name }, to: [{ email: to }], subject, htmlContent: html, textContent: text }) });
  } else {
    r = await fetch("https://api.resend.com/emails", { method: "POST", headers: { authorization: "Bearer " + env.RESEND_API_KEY, "content-type": "application/json" }, body: JSON.stringify({ from: `${name} <${from}>`, to: [to], subject, html, text }) });
  }
  if (!r.ok) throw new Error("mail " + r.status + " " + (await r.text()).slice(0, 200));
}
const escH = (t) => String(t).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
function resetMail(nameU, link) {
  const n = escH(nameU || "atleta");
  const html = `<!doctype html><html><body style="margin:0;background:#f3f5f7;font-family:Arial,Helvetica,sans-serif;color:#111827">
<table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f3f5f7;padding:32px 12px"><tr><td align="center">
<table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width:480px;background:#ffffff;border-radius:20px;padding:32px 28px;border:1px solid #e5e7eb">
<tr><td style="font-size:13px;letter-spacing:2px;color:#2563eb;font-weight:bold;text-transform:uppercase">Treino da semana</td></tr>
<tr><td style="padding-top:14px;font-size:24px;font-weight:bold;line-height:1.25">Criar uma senha nova</td></tr>
<tr><td style="padding-top:14px;font-size:16px;line-height:1.55;color:#374151">Olá, ${n}! Recebemos um pedido para trocar a senha da sua conta. Toque no botão abaixo para escolher uma senha nova.</td></tr>
<tr><td style="padding:26px 0"><a href="${link}" style="display:inline-block;background:#2563eb;color:#ffffff;text-decoration:none;font-weight:bold;font-size:16px;padding:15px 28px;border-radius:999px">Criar senha nova</a></td></tr>
<tr><td style="font-size:14px;line-height:1.55;color:#6b7280">O link vale por 30 minutos e funciona uma vez só. Se não foi você que pediu, pode ignorar este e-mail: sua senha continua a mesma.</td></tr>
<tr><td style="padding-top:18px;font-size:12px;line-height:1.5;color:#9ca3af;word-break:break-all">Se o botão não abrir, copie este endereço no navegador:<br>${link}</td></tr>
</table></td></tr></table></body></html>`;
  const text = `Olá, ${nameU || "atleta"}!\n\nRecebemos um pedido para trocar a senha da sua conta no Treino da semana.\nAbra este link para escolher uma senha nova (vale por 30 minutos, uma vez só):\n${link}\n\nSe não foi você, ignore este e-mail.`;
  return { html, text };
}
/* ---------- entrar com Google (ID token do Google Identity Services) ---------- */
const GOOGLE_ID = (env) => env.GOOGLE_CLIENT_ID || "178180897620-gedkvv63ft4jvc4qvtcgmml5r28gdkj6.apps.googleusercontent.com";
let gCerts = null, gCertsAt = 0;
async function googleKeys() {
  if (gCerts && Date.now() - gCertsAt < 3600000) return gCerts;
  const r = await fetch("https://www.googleapis.com/oauth2/v3/certs");
  if (!r.ok) throw new Error("certs");
  gCerts = (await r.json()).keys; gCertsAt = Date.now(); return gCerts;
}
const b64uJson = (x) => JSON.parse(new TextDecoder().decode(unb64u(x)));
async function verifyGoogle(env, idt) {
  const parts = String(idt || "").split(".");
  if (parts.length !== 3) throw new Error("token");
  const head = b64uJson(parts[0]), pay = b64uJson(parts[1]);
  if (head.alg !== "RS256") throw new Error("alg");
  let jwk = (await googleKeys()).find((k) => k.kid === head.kid);
  if (!jwk) { gCerts = null; jwk = (await googleKeys()).find((k) => k.kid === head.kid); }
  if (!jwk) throw new Error("kid");
  const key = await crypto.subtle.importKey("jwk", jwk, { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" }, false, ["verify"]);
  const ok = await crypto.subtle.verify("RSASSA-PKCS1-v1_5", key, unb64u(parts[2]), te.encode(parts[0] + "." + parts[1]));
  if (!ok) throw new Error("sig");
  if (!["accounts.google.com", "https://accounts.google.com"].includes(pay.iss)) throw new Error("iss");
  if (pay.aud !== GOOGLE_ID(env)) throw new Error("aud");
  if (!(pay.exp * 1000 > Date.now())) throw new Error("exp");
  if (!pay.email || pay.email_verified !== true && pay.email_verified !== "true") throw new Error("email");
  return { email: String(pay.email).toLowerCase(), name: String(pay.given_name || pay.name || "").slice(0, 40) };
}
async function newSession(env, uid) {
  const tok = b64u(crypto.getRandomValues(new Uint8Array(32)));
  await env.DB.prepare("INSERT INTO sessions(tok,uid,exp) VALUES(?,?,?)").bind(await sha(tok), uid, Date.now() + 180 * 86400000).run();
  return tok;
}
async function whoami(req, env) {
  const m = (req.headers.get("authorization") || "").match(/^Bearer\s+(\S+)$/);
  if (!m) return null;
  const s = await env.DB.prepare("SELECT uid,exp FROM sessions WHERE tok=?").bind(await sha(m[1])).first();
  return s && s.exp > Date.now() ? s.uid : null;
}
async function limited(env, key) {
  const r = await env.DB.prepare("SELECT n,until FROM attempts WHERE k=?").bind(key).first();
  return r && r.until > Date.now() && r.n >= 8;
}
async function failed(env, key) {
  const now = Date.now();
  await env.DB.prepare("INSERT INTO attempts(k,n,until) VALUES(?,1,?) ON CONFLICT(k) DO UPDATE SET n=CASE WHEN until<? THEN 1 ELSE n+1 END, until=CASE WHEN until<? THEN ? ELSE until END").bind(key, now + 15 * 60000, now, now, now + 15 * 60000).run();
}
async function authRoute(req, env, route) {
  if (req.method !== "POST") return json({ error: "Método inválido" }, 405);
  let b = {};
  try { b = await req.json(); } catch {}
  if (route === "delete") {
    const uid = await whoami(req, env);
    if (!uid) return json({ error: "Faça login de novo." }, 401);
    if (await limited(env, "d:" + uid)) return json({ error: "Muitas tentativas. Espere 15 minutos e tente de novo." }, 429);
    const u = await env.DB.prepare("SELECT * FROM users WHERE id=?").bind(uid).first();
    if (!u || !same(await hashPw(env, String(b.password || ""), u.salt), u.hash)) { await failed(env, "d:" + uid); return json({ error: "Senha incorreta." }, 401); }
    await env.DB.batch([
      env.DB.prepare("DELETE FROM udata WHERE uid=?").bind(uid),
      env.DB.prepare("DELETE FROM sessions WHERE uid=?").bind(uid),
      env.DB.prepare("DELETE FROM users WHERE id=?").bind(uid),
    ]);
    return json({ ok: true });
  }
  if (route === "recovery") {
    const uid = await whoami(req, env);
    if (!uid) return json({ error: "Faça login de novo." }, 401);
    const u = await env.DB.prepare("SELECT id,salt FROM users WHERE id=?").bind(uid).first();
    if (!u) return json({ error: "Conta não encontrada." }, 404);
    return json({ code: await setRec(env, u.id, u.salt) });
  }
  if (route === "forgot") {
    const email = String(b.email || "").trim().toLowerCase();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) || email.length > 120) return json({ error: "Digite um e-mail válido." }, 400);
    if (!mailReady(env)) return json({ error: "O envio de e-mail ainda não foi configurado no servidor." }, 503);
    const ip = req.headers.get("cf-connecting-ip") || "x";
    if (await limited(env, "f:" + email) || await limited(env, "i:" + ip)) return json({ error: "Muitos pedidos. Espere 15 minutos e tente de novo." }, 429);
    await failed(env, "f:" + email); await failed(env, "i:" + ip);
    const u = await env.DB.prepare("SELECT id,name FROM users WHERE email=?").bind(email).first();
    if (u) {
      const tok = b64u(crypto.getRandomValues(new Uint8Array(32)));
      await env.DB.batch([
        env.DB.prepare("DELETE FROM resets WHERE uid=? OR exp<?").bind(u.id, Date.now()),
        env.DB.prepare("INSERT INTO resets(tok,uid,exp) VALUES(?,?,?)").bind(await sha(tok), u.id, Date.now() + 30 * 60000),
      ]);
      const m = resetMail(u.name, APP_URL(env) + "/#reset=" + tok);
      try { await sendMail(env, email, "Crie sua senha nova · Treino da semana", m.html, m.text); }
      catch (e) { console.log(String(e)); return json({ error: "Não foi possível enviar o e-mail agora. Tente de novo em alguns minutos." }, 502); }
    }
    return json({ ok: true });
  }
  if (route === "reset-link") {
    const pw = String(b.password || "");
    if (pw.length < 6 || pw.length > 128) return json({ error: "A senha precisa ter pelo menos 6 caracteres." }, 400);
    const ip = req.headers.get("cf-connecting-ip") || "x";
    if (await limited(env, "i:" + ip)) return json({ error: "Muitas tentativas. Espere 15 minutos e tente de novo." }, 429);
    const th = await sha(String(b.token || ""));
    const r = await env.DB.prepare("SELECT uid,exp FROM resets WHERE tok=?").bind(th).first();
    if (!r || r.exp < Date.now()) { await failed(env, "i:" + ip); return json({ error: "Esse link expirou ou já foi usado. Peça um novo em Esqueci minha senha." }, 400); }
    const u = await env.DB.prepare("SELECT * FROM users WHERE id=?").bind(r.uid).first();
    if (!u) return json({ error: "Conta não encontrada." }, 404);
    const salt = b64u(crypto.getRandomValues(new Uint8Array(16)));
    await env.DB.batch([
      env.DB.prepare("UPDATE users SET salt=?, hash=? WHERE id=?").bind(salt, await hashPw(env, pw, salt), u.id),
      env.DB.prepare("DELETE FROM sessions WHERE uid=?").bind(u.id),
      env.DB.prepare("DELETE FROM resets WHERE uid=?").bind(u.id),
    ]);
    const code = await setRec(env, u.id, salt);
    return json({ token: await newSession(env, u.id), user: { email: u.email, name: u.name }, code });
  }
  if (route === "google") {
    const ip = req.headers.get("cf-connecting-ip") || "x";
    if (await limited(env, "i:" + ip)) return json({ error: "Muitas tentativas. Espere 15 minutos e tente de novo." }, 429);
    let g;
    try { g = await verifyGoogle(env, b.credential); } catch (e) { await failed(env, "i:" + ip); return json({ error: "Não foi possível confirmar sua conta Google. Tente de novo." }, 401); }
    let u = await env.DB.prepare("SELECT id,email,name FROM users WHERE email=?").bind(g.email).first();
    let created = false, code;
    if (!u) {
      const id = "u" + b64u(crypto.getRandomValues(new Uint8Array(12)));
      const salt = b64u(crypto.getRandomValues(new Uint8Array(16)));
      const rnd = b64u(crypto.getRandomValues(new Uint8Array(24)));
      await env.DB.prepare("INSERT INTO users(id,email,name,salt,hash,created) VALUES(?,?,?,?,?,?)").bind(id, g.email, g.name, salt, await hashPw(env, rnd, salt), Date.now()).run();
      u = { id, email: g.email, name: g.name }; created = true;
    }
    return json({ token: await newSession(env, u.id), user: { email: u.email, name: u.name || g.name }, created });
  }
  if (route === "logout") {
    const m = (req.headers.get("authorization") || "").match(/^Bearer\s+(\S+)$/);
    if (m) await env.DB.prepare("DELETE FROM sessions WHERE tok=?").bind(await sha(m[1])).run();
    return json({ ok: true });
  }
  const email = String(b.email || "").trim().toLowerCase();
  const pw = String(b.password || "");
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) || email.length > 120) return json({ error: "Digite um e-mail válido." }, 400);
  if (pw.length < 6 || pw.length > 128) return json({ error: "A senha precisa ter pelo menos 6 caracteres." }, 400);
  const ip = req.headers.get("cf-connecting-ip") || "x";
  if (await limited(env, "e:" + email) || await limited(env, "i:" + ip)) return json({ error: "Muitas tentativas. Espere 15 minutos e tente de novo." }, 429);
  if (route === "register") {
    const name = String(b.name || "").trim().slice(0, 40);
    if (await env.DB.prepare("SELECT id FROM users WHERE email=?").bind(email).first()) { await failed(env, "i:" + ip); return json({ error: "Já existe uma conta com esse e-mail. Toque em Entrar." }, 409); }
    const id = "u" + b64u(crypto.getRandomValues(new Uint8Array(12)));
    const salt = b64u(crypto.getRandomValues(new Uint8Array(16)));
    await env.DB.prepare("INSERT INTO users(id,email,name,salt,hash,created) VALUES(?,?,?,?,?,?)").bind(id, email, name, salt, await hashPw(env, pw, salt), Date.now()).run();
    const code = await setRec(env, id, salt);
    return json({ token: await newSession(env, id), user: { email, name }, code });
  }
  if (route === "login") {
    const u = await env.DB.prepare("SELECT * FROM users WHERE email=?").bind(email).first();
    if (!u || !same(await hashPw(env, pw, u.salt), u.hash)) { await failed(env, "e:" + email); await failed(env, "i:" + ip); return json({ error: "E-mail ou senha incorretos." }, 401); }
    return json({ token: await newSession(env, u.id), user: { email: u.email, name: u.name } });
  }
  if (route === "reset") {
    const u = await env.DB.prepare("SELECT * FROM users WHERE email=?").bind(email).first();
    const ok = u && u.rec && same(await hashPw(env, "rec:" + normCode(b.code), u.salt), u.rec);
    if (!ok) { await failed(env, "e:" + email); await failed(env, "i:" + ip); return json({ error: u && !u.rec ? "Essa conta ainda não tem código de recuperação." : "E-mail ou código de recuperação incorretos." }, 401); }
    const salt = b64u(crypto.getRandomValues(new Uint8Array(16)));
    await env.DB.batch([
      env.DB.prepare("UPDATE users SET salt=?, hash=? WHERE id=?").bind(salt, await hashPw(env, pw, salt), u.id),
      env.DB.prepare("DELETE FROM sessions WHERE uid=?").bind(u.id),
    ]);
    const code = await setRec(env, u.id, salt);
    return json({ token: await newSession(env, u.id), user: { email: u.email, name: u.name }, code });
  }
  return json({ error: "rota" }, 404);
}
async function dataRoute(req, env) {
  const uid = await whoami(req, env);
  if (!uid) return json({ error: "Faça login de novo." }, 401);
  if (req.method === "GET") {
    const r = await env.DB.prepare("SELECT data,upd FROM udata WHERE uid=?").bind(uid).first();
    return json(r ? { data: JSON.parse(r.data), upd: r.upd } : { data: null, upd: 0 });
  }
  if (req.method === "POST") {
    const txt = await req.text();
    if (txt.length > 900000) return json({ error: "Dados grandes demais" }, 413);
    let b; try { b = JSON.parse(txt); } catch { return json({ error: "json" }, 400); }
    if (!b.data || typeof b.data !== "object") return json({ error: "dados" }, 400);
    const upd = Number(b.upd) || Date.now();
    await env.DB.prepare("INSERT INTO udata(uid,data,upd) VALUES(?,?,?) ON CONFLICT(uid) DO UPDATE SET data=excluded.data,upd=excluded.upd WHERE excluded.upd>=udata.upd").bind(uid, JSON.stringify(b.data), upd).run();
    return json({ ok: true, upd });
  }
  return json({ error: "Método inválido" }, 405);
}

// ---------- IA: montar treino ----------
const AI_MODEL = "@cf/meta/llama-3.3-70b-instruct-fp8-fast";
const AI_VISION = "@cf/meta/llama-4-scout-17b-16e-instruct";
const AI_STT = "@cf/openai/whisper-large-v3-turbo";
async function aiQuota(req, env, kind, maxUser, maxGuest) {
  const uid = await whoami(req, env);
  const who = uid ? "u:" + uid : "ip:" + (req.headers.get("cf-connecting-ip") || "x");
  const key = kind + ":" + who, now = Date.now(), day = 24 * 3600 * 1000, max = uid ? maxUser : maxGuest;
  const r = await env.DB.prepare("SELECT n,until FROM attempts WHERE k=?").bind(key).first();
  if (r && r.until > now && r.n >= max) return `Limite de ${max} por dia atingido. Tente amanhã${uid ? "" : " ou entre na sua conta"}.`;
  await env.DB.prepare("INSERT INTO attempts(k,n,until) VALUES(?,1,?) ON CONFLICT(k) DO UPDATE SET n=CASE WHEN until<? THEN 1 ELSE n+1 END, until=CASE WHEN until<? THEN ? ELSE until END").bind(key, now + day, now, now, now + day).run();
  return null;
}
const aiText = (out) => typeof out?.response === "string" ? out.response : (out?.response ? JSON.stringify(out.response) : (out?.choices?.[0]?.message?.content || ""));
async function aiRoute(req, env, route) {
  if (req.method !== "POST") return json({ error: "Método inválido" }, 405);
  if (!env.AI) return json({ error: "A IA ainda não está ligada no servidor. No Cloudflare, adicione o Workers AI com o nome AI." }, 503);
  let b = {};
  try { b = await req.json(); } catch {}
  if (route === "transcribe") {
    const audio = String(b.audio || "");
    if (!audio || audio.length > 11000000) return json({ error: "Áudio vazio ou longo demais (máx. uns 3 minutos)." }, 400);
    const lim = await aiQuota(req, env, "ait", 60, 15);
    if (lim) return json({ error: lim }, 429);
    try {
      const out = await env.AI.run(AI_STT, { audio, language: "pt", task: "transcribe" });
      return json({ ok: true, text: String(out?.text || "").trim() });
    } catch (e) {
      return json({ error: "Não deu para transcrever esse áudio. Tente gravar de novo." }, 502);
    }
  }
  const system = String(b.system || "").slice(0, 16000), prompt = String(b.prompt || "").slice(0, 60000);
  if (!system || !prompt || !system.includes("Catálogo")) return json({ error: "Pedido inválido" }, 400);
  const images = (Array.isArray(b.images) ? b.images : []).filter((u) => typeof u === "string" && /^data:image\/(jpeg|png|webp);base64,/.test(u) && u.length < 3000000).slice(0, 2);
  const lim = await aiQuota(req, env, "ai", 20, 6);
  if (lim) return json({ error: "Treinos com IA: " + lim }, 429);
  let note = "";
  if (images.length) {
    try {
      const content = [{ type: "text", text: prompt }, ...images.map((u) => ({ type: "image_url", image_url: { url: u } }))];
      const out = await env.AI.run(AI_VISION, { messages: [{ role: "system", content: system }, { role: "user", content }], max_tokens: 2600, temperature: 0.6 });
      const text = aiText(out);
      if (text) return json({ ok: true, text });
    } catch (e) {}
    note = "Não consegui ler as imagens; usei só o texto e os outros arquivos.";
  }
  try {
    const out = await env.AI.run(AI_MODEL, { messages: [{ role: "system", content: system }, { role: "user", content: prompt }], max_tokens: 2600, temperature: 0.6 });
    return json({ ok: true, text: aiText(out), note });
  } catch (e) {
    return json({ error: "A IA não respondeu agora. Tente de novo em instantes." }, 502);
  }
}
