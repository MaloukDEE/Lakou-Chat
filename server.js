// Lakou — chat room tan reyèl, san okenn depandans (Node 18+ sèlman)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), os = require('os');
const PORT = process.env.PORT || 3000;
const ALLOW_PREVIEW_EMBED = process.env.LAKOU_ALLOW_EMBED === '1';
const FRAME_CSP = ALLOW_PREVIEW_EMBED ? '' : "frame-ancestors 'none'; ";
const FRAME_HEADERS = ALLOW_PREVIEW_EMBED ? {} : { 'X-Frame-Options': 'DENY' };
const webpush = require('web-push');
const VAPID_PUBLIC = process.env.VAPID_PUBLIC_KEY || '', VAPID_PRIVATE = process.env.VAPID_PRIVATE_KEY || '';
if (VAPID_PUBLIC && VAPID_PRIVATE) webpush.setVapidDetails('mailto:admin@lakou-chat.onrender.com', VAPID_PUBLIC, VAPID_PRIVATE);
const KLIPY_KEY = process.env.KLIPY_API_KEY || '', GIPHY_KEY = process.env.GIPHY_API_KEY || '';
const PUBLIC = ['lakou', 'mizik', 'tek', 'blag'];
const CODE = /^[a-z0-9]{4,12}$/;
const MAX_MEDIA = 600000, MAX_GIF_MEDIA = 2000000, RESTORE_MS = 300000, WEEK = 7 * 24 * 3600, DAY = 24 * 3600 * 1000, MAX_PUSH_SUBS = 1000, PUSH_SUB_MAX_AGE = 90 * DAY;
const TYPES = { image: ['image/jpeg', 'image/png', 'image/webp', 'image/gif'], audio: ['audio/webm', 'audio/mp4', 'audio/ogg', 'audio/mpeg'] };
const GIF_HOSTS = ['media.tenor.com', 'media.giphy.com', 'i.giphy.com', 'static.klipy.com', 'media.klipy.com', 'c.tenor.com'];

function detectLanIp() {
  try {
    const nets = os.networkInterfaces();
    for (const list of Object.values(nets)) {
      for (const n of list || []) {
        if (n.family === 'IPv4' && !n.internal && /^(192\.168\.|10\.|172\.(1[6-9]|2\d|3[01])\.)/.test(n.address)) return n.address;
      }
    }
  } catch {}
  return '';
}

const BUILTIN_GIFS = [
  { id: 'bg1', title: 'Bravo / Aplodi', tags: 'bravo aplodi clap felisitasyon yay', url: 'https://media.giphy.com/media/11sBLVxNs7v6WA/giphy.gif' },
  { id: 'bg2', title: 'Ri anpil / LOL', tags: 'ri lol haha blag funny laugh', url: 'https://media.giphy.com/media/ZqlvCTNHpqrio/giphy.gif' },
  { id: 'bg3', title: 'Fèt / Danse', tags: 'fet danse party selebre kontan dance', url: 'https://media.giphy.com/media/l0MYt5jPR6QX5pnqM/giphy.gif' },
  { id: 'bg4', title: 'Mèsi / Lanmou', tags: 'mesi lanmou ke love thanks heart', url: 'https://media.giphy.com/media/M90mJvfWfd5mbUuULX/giphy.gif' },
  { id: 'bg5', title: 'Bonjou / Salitasyon', tags: 'bonjou alo salut hello hi wave', url: 'https://media.giphy.com/media/xT9IgG50Fb7Mi0prBC/giphy.gif' },
  { id: 'bg6', title: ' Dakò / Thumbs Up', tags: 'ok dako wi yes super cool', url: 'https://media.giphy.com/media/111ebonMs90YLu/giphy.gif' },
  { id: 'bg7', title: 'Chòk / Wow', tags: 'wow chok omg sezi shocked', url: 'https://media.giphy.com/media/5VKbvrjxpVJCM/giphy.gif' },
  { id: 'bg8', title: ' dife / Lit', tags: 'dife fire cho top', url: 'https://media.giphy.com/media/Lopx9eUi34rbq/giphy.gif' }
];

/* ---------- Depo: Upstash Redis (si varyab yo la) oswa fichye lokal ---------- */
const UP_URL = process.env.UPSTASH_REDIS_REST_URL, UP_TOK = process.env.UPSTASH_REDIS_REST_TOKEN;
const DIR = process.env.LAKOU_DATA_DIR || path.join(__dirname, 'data');
async function redis(cmd) {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
}
async function kvSet(key, val, ttl) {
  if (UP_URL) return redis(ttl ? ['SET', key, val, 'EX', ttl] : ['SET', key, val]);
  await fs.promises.mkdir(DIR, { recursive: true });
  await fs.promises.writeFile(path.join(DIR, key + '.txt'), val);
}
async function kvGet(key) {
  if (UP_URL) return redis(['GET', key]);
  try { return await fs.promises.readFile(path.join(DIR, key + '.txt'), 'utf8'); } catch { return null; }
}
async function kvDel(key) { if (UP_URL) return redis(['DEL', key]); try { await fs.promises.unlink(path.join(DIR, key + '.txt')); } catch {} }

/* ---------- Eta ---------- */
let rooms = {}, pushSubs = {}, seq = 1;
const clients = new Map(); // id -> {id, res, name, hue, room, token, timer}
const sessionTokens = new Map(); // id -> {token, name, hue, room, proofHash, expiresAt}
const SESSION_TTL_MS = 30 * 60 * 1000;
const PRESENCE_GRACE_MS = 28000;
function rememberSession(c) {
  sessionTokens.set(c.id, { token: c.token, name: c.name, hue: c.hue, room: c.room, proofHash: c.proofHash, expiresAt: Date.now() + SESSION_TTL_MS });
  if (sessionTokens.size > 2000) {
    for (const [id, saved] of sessionTokens) if (saved.expiresAt <= Date.now()) sessionTokens.delete(id);
    if (sessionTokens.size > 2000) sessionTokens.delete(sessionTokens.keys().next().value);
  }
}
/*
 * A public presence ID is not a credential. Bind it to an HttpOnly browser
 * proof before returning an SSE token, including for live/grace reconnects.
 * Only salted-by-ID SHA-256 digests are persisted; never the browser cookie.
 * This is a bounded browser identity, not an account or end-to-end encryption.
 */
const IDENTITY_TTL_MS = 90 * DAY, MAX_IDENTITIES = 10000;
const identityOwners = new Map(); // id -> {hash, seen, pending?}
let identityStoreReady = false, identityLoading = null, identityWrites = Promise.resolve();
const proofDigest = (id, proof) => crypto.createHash('sha256').update(id + '\0' + proof).digest('hex');
function sameDigest(a, b) {
  if (!/^[a-f0-9]{64}$/.test(a || '') || !/^[a-f0-9]{64}$/.test(b || '')) return false;
  return crypto.timingSafeEqual(Buffer.from(a, 'hex'), Buffer.from(b, 'hex'));
}
function getProofCookie(req) {
  for (const part of String(req.headers.cookie || '').split(';')) {
    const item = part.trim();
    if (item.startsWith('lakou_proof=')) {
      const value = item.slice('lakou_proof='.length);
      return /^[a-f0-9]{64}$/.test(value) ? value : '';
    }
  }
  return '';
}
async function ensureIdentityStore() {
  if (identityStoreReady) return true;
  if (!identityLoading) {
    identityLoading = (async () => {
      const raw = await kvGet('lakou-identities');
      const rows = JSON.parse(raw || '[]');
      if (!Array.isArray(rows)) throw new Error('Depo idantite a pa valab');
      const now = Date.now();
      for (const row of rows) {
        if (!Array.isArray(row) || !/^[A-Za-z0-9_-]{1,40}$/.test(row[0] || '') || !/^[a-f0-9]{64}$/.test(row[1] || '') || !Number.isFinite(row[2])) throw new Error('Dosye idantite a pa valab');
        if (now - row[2] <= IDENTITY_TTL_MS) identityOwners.set(row[0], { hash: row[1], seen: row[2] });
      }
      identityStoreReady = true;
      return true;
    })().finally(() => { identityLoading = null; });
  }
  try { return await identityLoading; }
  catch (err) { console.error('Idantite pa chaje:', err.message); return false; }
}
function persistIdentities() {
  // Serialize writes and take the snapshot when the write actually begins.
  const task = identityWrites.then(() => kvSet('lakou-identities', JSON.stringify([...identityOwners].map(([id, x]) => [id, x.hash, x.seen]))));
  identityWrites = task.catch(err => { console.error('Idantite pa sove:', err.message); });
  return task;
}
async function claimIdentity(req, id) {
  if (!await ensureIdentityStore()) return { error: 'unavailable' };
  const now = Date.now(), live = clients.get(id), saved = sessionTokens.get(id);
  const heldHash = live?.proofHash || (saved && saved.expiresAt > now ? saved.proofHash : '');
  let record = identityOwners.get(id);
  if (record && now - record.seen > IDENTITY_TTL_MS && !heldHash) { identityOwners.delete(id); record = null; }
  let proof = getProofCookie(req), setCookie = '';
  if (!record && !heldHash && !proof) {
    proof = crypto.randomBytes(32).toString('hex');
    const secure = ALLOW_PREVIEW_EMBED || req.socket.encrypted || String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim().toLowerCase() === 'https';
    // The explicitly enabled, disposable preview is embedded cross-site.
    // Production remains SameSite=Lax and frame-denied by default.
    const sameSite = ALLOW_PREVIEW_EMBED ? 'None' : 'Lax';
    setCookie = `lakou_proof=${proof}; Path=/; Max-Age=31536000; HttpOnly; SameSite=${sameSite}${secure ? '; Secure' : ''}`;
  }
  const digest = proof ? proofDigest(id, proof) : '';
  if ((record && !sameDigest(record.hash, digest)) || (heldHash && !sameDigest(heldHash, digest))) return { error: 'conflict' };
  if (!record) {
    for (const [key, value] of identityOwners) {
      if (now - value.seen > IDENTITY_TTL_MS && !clients.has(key) && !(sessionTokens.get(key)?.expiresAt > now)) identityOwners.delete(key);
    }
    if (identityOwners.size >= MAX_IDENTITIES) return { error: 'unavailable' };
    record = { hash: heldHash || digest, seen: now };
    identityOwners.set(id, record);
    record.pending = persistIdentities();
  }
  if (record.pending) {
    const write = record.pending;
    try { await write; }
    catch {
      if (identityOwners.get(id) === record) identityOwners.delete(id);
      return { error: 'unavailable' };
    } finally { if (record.pending === write) delete record.pending; }
  }
  if (now - record.seen >= DAY) {
    record.seen = now;
    persistIdentities().catch(() => {});
  }
  return { proofHash: record.hash, setCookie };
}
function resolveClient(id, tok) {
  if (!id || !tok) return null;
  const live = clients.get(id);
  if (live) {
    if (live.token !== tok || (rooms[live.room]?.blocked || []).includes(id)) return null;
    rememberSession(live); return live;
  }
  const saved = sessionTokens.get(id);
  if (saved && saved.expiresAt <= Date.now()) { sessionTokens.delete(id); return null; }
  if (saved && saved.token === tok) {
    const R = rooms[saved.room];
    if (R && (R.blocked || []).includes(id)) return null;
    saved.expiresAt = Date.now() + SESSION_TTL_MS;
    return { id, res: null, name: saved.name, hue: saved.hue, room: saved.room, token: saved.token };
  }
  return null;
}
const seenClientMsgs = new Map();
function isDupClientMsg(uid, cid) {
  if (typeof cid !== 'string' || !cid || cid.length > 64) return false;
  const k = uid + ':' + cid;
  if (seenClientMsgs.has(k)) return true;
  seenClientMsgs.set(k, Date.now());
  if (seenClientMsgs.size > 2000) seenClientMsgs.delete(seenClientMsgs.keys().next().value);
  return false;
}
const accessTickets = new Map(), accessAttempts = new Map(), expiryTimers = new Map();
const restoreTrash = new Map(); // msgId -> { room, uid, snapshot, deletedAt, expiresAt, timer }
const pollTimers = new Map();   // msgId -> { remindTimer, closeTimer }
const mediaCache = new Map();   // mid -> {type, buf}

const getRoom = id => Object.hasOwn(rooms, id) ? rooms[id] : (rooms[id] = { msgs: [], at: Date.now() });
const send = (res, ev, data) => res.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`);
const broadcast = (room, ev, data) => { for (const c of clients.values()) if (c.room === room && c.res) send(c.res, ev, data); };
const users = room => [...clients.entries()].filter(([, c]) => c.room === room).map(([id, c]) => ({ id, name: c.name, hue: c.hue }));
const counts = () => Object.fromEntries(PUBLIC.map(r => [r, users(r).length]));
const presence = (room, note) => {
  broadcast(room, 'presence', { users: users(room), note });
  const c = counts(); for (const cl of clients.values()) if (cl.res) send(cl.res, 'counts', c);
};

/* ---------- View Sondaj selon Anonim vs Piblik ---------- */
function formatPollFor(poll, viewerId) {
  if (!poll) return null;
  const rawVotes = poll.votes || {};
  const countsArr = poll.options.map((_, i) => Object.values(rawVotes).filter(v => v === i).length);
  const total = countsArr.reduce((a, b) => a + b, 0);
  const myVote = viewerId && Object.hasOwn(rawVotes, viewerId) ? rawVotes[viewerId] : null;
  const myVotedAt = viewerId && poll.voteTimes && Object.hasOwn(poll.voteTimes, viewerId) ? poll.voteTimes[viewerId] : null;
  const out = {
    question: poll.question,
    options: poll.options,
    anonymous: !!poll.anonymous,
    changeWindowSec: poll.changeWindowSec ?? -1,
    closesAt: poll.closesAt || 0,
    closed: !!poll.closed,
    creatorId: poll.creatorId || '',
    counts: countsArr,
    total,
    myVote,
    myVotedAt
  };
  if (!poll.anonymous) {
    out.votes = { ...rawVotes };
    const voterNames = {};
    for (const [uid, choice] of Object.entries(rawVotes)) {
      const nm = (poll.voterNames && poll.voterNames[uid]) || clients.get(uid)?.name || 'Patisipan';
      voterNames[uid] = { name: nm, choice };
    }
    out.voters = voterNames;
  }
  return out;
}

function formatMsgFor(m, viewerId) {
  if (!m.poll) return m;
  return { ...m, poll: formatPollFor(m.poll, viewerId) };
}

function broadcastPoll(room, m) {
  for (const c of clients.values()) {
    if (c.room === room && c.res) send(c.res, 'poll', { msgId: m.id, poll: formatPollFor(m.poll, c.id) });
  }
}

function clearPollTimers(msgId) {
  const t = pollTimers.get(msgId);
  if (t) { clearTimeout(t.remindTimer); clearTimeout(t.closeTimer); pollTimers.delete(msgId); }
}

function summarizePollResult(poll) {
  const countsArr = poll.options.map((_, i) => Object.values(poll.votes || {}).filter(v => v === i).length);
  const total = countsArr.reduce((a, b) => a + b, 0);
  if (!total) return `📊 Sondaj «${poll.question}» fini san okenn vòt.`;
  const max = Math.max(...countsArr);
  const winners = poll.options.filter((_, i) => countsArr[i] === max);
  const pct = Math.round((max * 100) / total);
  const winTxt = winners.length > 1 ? `Egalite ant: ${winners.join(', ')}` : `Chwa ki genyen: ${winners[0]}`;
  return `🏁 Rezilta sondaj «${poll.question}» — ${winTxt} (${pct}% · ${max}/${total} vòt)`;
}

function closePollNow(room, msgId) {
  clearPollTimers(msgId);
  const R = rooms[room]; if (!R) return;
  const m = R.msgs.find(x => x.id === msgId);
  if (!m || !m.poll || m.deleted || m.poll.closed) return;
  m.poll.closed = true;
  const summary = summarizePollResult(m.poll);
  broadcastPoll(room, m);
  const concerned = new Set([m.uid, ...Object.keys(m.poll.votes || {})]);
  for (const cl of clients.values()) {
    if (cl.room === room && cl.res) {
      send(cl.res, 'pollnotice', { kind: 'closed', msgId: m.id, question: m.poll.question, text: summary, concerned: concerned.has(cl.id) });
    }
  }
  sendTargetedPush(room, concerned, `🏁 Sondaj fini · ${room.toUpperCase()}`, summary);
  dirty();
}

function schedulePollLifecycle(room, m) {
  clearPollTimers(m.id);
  if (!m.poll || m.deleted || m.poll.closed || !m.poll.closesAt) return;
  const now = Date.now(), left = m.poll.closesAt - now;
  if (left <= 0) { closePollNow(room, m.id); return; }
  const entry = {};
  const remindLead = left > 600000 ? 300000 : left > 90000 ? 60000 : Math.floor(left / 2);
  if (!m.poll.reminded && remindLead >= 15000 && left > remindLead) {
    entry.remindTimer = setTimeout(() => {
      const R = rooms[room], cur = R && R.msgs.find(x => x.id === m.id);
      if (!cur || !cur.poll || cur.deleted || cur.poll.closed || cur.poll.reminded) return;
      cur.poll.reminded = true;
      const mins = Math.max(1, Math.round((cur.poll.closesAt - Date.now()) / 60000));
      const txt = `⏰ Rapèl: Sondaj «${cur.poll.question}» pral fini nan anviwon ${mins} minit!`;
      for (const cl of clients.values()) {
        if (cl.room === room && cl.res) send(cl.res, 'pollnotice', { kind: 'reminder', msgId: cur.id, question: cur.poll.question, text: txt, concerned: true });
      }
      dirty();
    }, left - remindLead);
  }
  entry.closeTimer = setTimeout(() => closePollNow(room, m.id), left);
  pollTimers.set(m.id, entry);
}

/* ---------- Kòbèy Pèsonèl & Restore (5 minit max) ---------- */
function sendTrashList(uid) {
  const cl = clients.get(uid);
  if (!cl || !cl.res) return;
  const now = Date.now(), items = [];
  for (const [msgId, entry] of restoreTrash.entries()) {
    if (entry.expiresAt <= now) { finalizeTrash(msgId); continue; }
    if (entry.uid === uid && entry.room === cl.room) {
      const s = entry.snapshot;
      items.push({
        msgId,
        text: s.text || (s.poll ? '📊 ' + s.poll.question : s.gif ? '🎞️ GIF anime' : s.media ? (s.media.kind === 'image' ? '📷 Foto' : '🎤 Mesaj vokal') : 'Mesaj'),
        deletedAt: entry.deletedAt,
        expiresAt: entry.expiresAt
      });
    }
  }
  items.sort((a, b) => b.deletedAt - a.deletedAt);
  send(cl.res, 'trash', { items });
}

function finalizeTrash(msgId) {
  const entry = restoreTrash.get(msgId);
  if (!entry) return;
  clearTimeout(entry.timer);
  restoreTrash.delete(msgId);
  if (entry.snapshot) discardMedia(entry.snapshot);
  sendTrashList(entry.uid);
}

let saveT = null;
function dirty() { if (!saveT) saveT = setTimeout(save, 1500); }
async function save() {
  saveT = null;
  const now = Date.now();
  for (const id of Object.keys(rooms)) {
    const R = rooms[id], expired = R.msgs.filter(m => m.expiresAt && m.expiresAt <= now);
    if (expired.length) {
      R.msgs = R.msgs.filter(m => !expired.includes(m));
      expired.forEach(m => { clearPollTimers(m.id); finalizeTrash(m.id); discardMedia(m); broadcast(id, 'gone', { msgId: m.id }); });
    }
    for (const m of R.msgs) if (m.poll && !m.poll.closed && m.poll.closesAt && m.poll.closesAt <= now) closePollNow(id, m.id);
    if (PUBLIC.includes(id) || users(id).length) continue;
    if ((!R.msgs.length && !R.title && !R.ownerHash && !R.ownerId && !R.passHash && !R.ttl) || now - R.at > 30 * DAY) delete rooms[id];
  }
  const priv = Object.keys(rooms).filter(id => !PUBLIC.includes(id)).sort((a, b) => rooms[b].at - rooms[a].at);
  for (const id of priv.slice(300)) if (!users(id).length) delete rooms[id];
  try { await kvSet('lakou-state', JSON.stringify({ seq, rooms, pushSubs })); } catch (e) { console.error('Sove echwe:', e.message); }
}
async function load() {
  try {
    const s = JSON.parse(await kvGet('lakou-state') || 'null');
    if (s && s.rooms) { rooms = s.rooms; pushSubs = s.pushSubs || {}; seq = s.seq || 1; }
    let cleaned = false;
    // Legacy subscriptions were not authenticated to their rooms. Re-register
    // them after a verified hello before sending any private-room notifications.
    for (const [ep, sub] of Object.entries(pushSubs)) if (sub?.authVersion !== 1) { delete pushSubs[ep]; cleaned = true; }
    for (const [id, R] of Object.entries(rooms)) {
      const expired = R.msgs.filter(m => m.expiresAt && m.expiresAt <= Date.now());
      if (expired.length) { expired.forEach(discardMedia); R.msgs = R.msgs.filter(m => !expired.includes(m)); cleaned = true; }
      for (const m of R.msgs) { scheduleExpiry(id, m); if (m.poll) schedulePollLifecycle(id, m); }
    }
    if (cleaned) dirty();
    console.log(`Depo: ${UP_URL ? 'Upstash Redis' : 'fichye lokal'} — ${Object.values(rooms).reduce((n, r) => n + r.msgs.length, 0)} mesaj chaje`);
  } catch (e) { console.error('Chaje echwe:', e.message); }
  if (!UP_URL) try {
    for (const f of await fs.promises.readdir(DIR)) if (f.startsWith('lakou-m-')) {
      const p = path.join(DIR, f); if (Date.now() - (await fs.promises.stat(p)).mtimeMs > WEEK * 1000) fs.promises.unlink(p).catch(() => {});
    }
  } catch {}
  PUBLIC.forEach(getRoom);
}

function discardMedia(m) { if (m && m.media) { mediaCache.delete(m.media.id); kvDel('lakou-m-' + m.media.id).catch(() => {}); } }
function expireMsg(room, id) {
  const key = room + ':' + id; expiryTimers.delete(key);
  const R = getRoom(room), i = R.msgs.findIndex(m => m.id === id);
  if (i >= 0 && R.msgs[i].expiresAt && R.msgs[i].expiresAt <= Date.now()) {
    clearPollTimers(id); finalizeTrash(id); discardMedia(R.msgs[i]); R.msgs.splice(i, 1); broadcast(room, 'gone', { msgId: id }); dirty();
  }
}
function scheduleExpiry(room, m) {
  if (!m.expiresAt) return;
  const key = room + ':' + m.id; clearTimeout(expiryTimers.get(key));
  const t = setTimeout(() => expireMsg(room, m.id), Math.max(0, m.expiresAt - Date.now()));
  expiryTimers.set(key, t);
}
function purgeExpired(room) {
  const R = getRoom(room), now = Date.now(), expired = R.msgs.filter(m => m.expiresAt && m.expiresAt <= now);
  if (expired.length) {
    R.msgs = R.msgs.filter(m => !expired.includes(m));
    expired.forEach(m => {
      clearPollTimers(m.id); finalizeTrash(m.id); discardMedia(m);
      clearTimeout(expiryTimers.get(room + ':' + m.id)); expiryTimers.delete(room + ':' + m.id);
      broadcast(room, 'gone', { msgId: m.id });
    });
    dirty();
  }
  for (const m of R.msgs) if (m.poll && !m.poll.closed && m.poll.closesAt && m.poll.closesAt <= now) closePollNow(room, m.id);
  return expired.length;
}

function addMsg(c, uid, text, replyTo, media, poll, gif) {
  const R = getRoom(c.room), h = R.msgs, r = h.find(m => m.id === replyTo);
  const label = m => m.text || (m.poll ? '📊 ' + m.poll.question : m.gif ? '🎞️ GIF' : m.media ? (m.media.kind === 'image' ? (m.media.mime === 'image/gif' ? '🎞️ GIF' : '📷 Foto') : '🎤 Mesaj vokal') : '');
  const msg = {
    id: seq++, uid, name: c.name, hue: c.hue, text, ts: Date.now(), reacts: {},
    reply: r ? { name: r.name, text: label(r).slice(0, 80), hue: r.hue } : null
  };
  if (media) msg.media = media;
  if (poll) msg.poll = poll;
  if (gif) msg.gif = gif;
  if (R.ttl > 0) msg.expiresAt = msg.ts + R.ttl * 1000;
  h.push(msg);
  if (h.length > 150) {
    const old = h.shift();
    clearPollTimers(old.id); finalizeTrash(old.id); discardMedia(old);
    clearTimeout(expiryTimers.get(c.room + ':' + old.id)); expiryTimers.delete(c.room + ':' + old.id);
  }
  if (msg.expiresAt) scheduleExpiry(c.room, msg);
  if (msg.poll) schedulePollLifecycle(c.room, msg);
  R.at = Date.now();
  for (const cl of clients.values()) {
    if (cl.room === c.room && cl.res) send(cl.res, 'msg', formatMsgFor(msg, cl.id));
  }
  const tags = [...String(text || '').matchAll(/@([^\s@,;!?()[\]{}"']{1,30})/gu)].map(x => x[1].toLocaleLowerCase());
  if (tags.length) {
    for (const cl of clients.values()) {
      if (cl.room === c.room && cl.id !== uid && cl.res) {
        const firstToken = (cl.name.split(/\s+/)[0] || '').toLocaleLowerCase();
        const fullSlug = cl.name.replace(/\s+/g, '-').toLocaleLowerCase();
        if (tags.includes(firstToken) || tags.includes(fullSlug)) {
          send(cl.res, 'mention', { msgId: msg.id, from: c.name, name: cl.name, text: String(text).slice(0, 160), ts: msg.ts });
        }
      }
    }
  }
  sendPush(c.room, msg, tags); dirty();
}

function eligiblePush(s, room) {
  const R = rooms[room];
  return s && s.authVersion === 1 && s.room === room && !(R?.blocked || []).includes(s.id) && (PUBLIC.includes(room) || s.roomOwnerHash === (R?.ownerHash || ''));
}
function sendTargetedPush(room, targetUids, title, body) {
  if (!VAPID_PUBLIC || !VAPID_PRIVATE) return;
  for (const [ep, s] of Object.entries(pushSubs)) {
    if (!eligiblePush(s, room) || !targetUids.has(s.id)) continue;
    const payload = JSON.stringify({ title, body, url: '/?sal=' + encodeURIComponent(room), tag: 'lakou-poll-' + room });
    webpush.sendNotification(s.subscription, payload, { TTL: 86400, urgency: 'high' }).catch(e => {
      if (e.statusCode === 404 || e.statusCode === 410) { delete pushSubs[ep]; dirty(); }
      else console.error('Push echwe:', e.statusCode || e.message);
    });
  }
}

function sendPush(room, msg, tags = []) {
  if (!VAPID_PUBLIC || !VAPID_PRIVATE) return;
  for (const [ep, s] of Object.entries(pushSubs)) {
    if (!eligiblePush(s, room) || s.id === msg.uid) continue;
    const first = String(s.name || '').split(/\s+/)[0].toLocaleLowerCase();
    const slug = String(s.name || '').replace(/\s+/g, '-').toLocaleLowerCase();
    const mentioned = tags.includes(first) || tags.includes(slug);
    const body = msg.text || (msg.gif ? 'GIF anime' : msg.poll ? '📊 ' + msg.poll.question : msg.media?.kind === 'image' ? (msg.media.mime === 'image/gif' ? '🎞️ GIF anime' : '📷 Foto') : '🎤 Mesaj vokal');
    const payload = JSON.stringify({
      title: mentioned ? `🔔 ${msg.name} site w!` : `${msg.name} · ${room.toUpperCase()}`,
      body, url: '/?sal=' + encodeURIComponent(room), tag: mentioned ? 'lakou-mention-' + room : 'lakou-' + room
    });
    webpush.sendNotification(s.subscription, payload, { TTL: 86400, urgency: mentioned ? 'high' : 'normal' }).catch(e => {
      if (e.statusCode === 404 || e.statusCode === 410) { delete pushSubs[ep]; dirty(); }
      else console.error('Push echwe:', e.statusCode || e.message);
    });
  }
}

async function searchGifs(query) {
  const q = String(query || '').trim().slice(0, 60);
  if (KLIPY_KEY) {
    try {
      const endpoint = q
        ? `https://api.klipy.com/v2/search?q=${encodeURIComponent(q)}&key=${encodeURIComponent(KLIPY_KEY)}&limit=18&media_filter=gif,tinygif`
        : `https://api.klipy.com/v2/featured?key=${encodeURIComponent(KLIPY_KEY)}&limit=18&media_filter=gif,tinygif`;
      const r = await fetch(endpoint, { signal: AbortSignal.timeout(4500) });
      if (r.ok) {
        const j = await r.json();
        const items = (j.results || []).map(x => {
          const fmts = x.media_formats || {};
          const full = fmts.gif?.url || fmts.tinygif?.url || '';
          const preview = fmts.tinygif?.url || full;
          return full ? { id: String(x.id || full), title: String(x.content_description || x.title || 'GIF'), url: full, preview } : null;
        }).filter(Boolean);
        if (items.length) return { provider: 'klipy', items };
      }
    } catch {}
  }
  if (GIPHY_KEY) {
    try {
      const endpoint = q
        ? `https://api.giphy.com/v1/gifs/search?api_key=${encodeURIComponent(GIPHY_KEY)}&q=${encodeURIComponent(q)}&limit=18&rating=pg-13`
        : `https://api.giphy.com/v1/gifs/trending?api_key=${encodeURIComponent(GIPHY_KEY)}&limit=18&rating=pg-13`;
      const r = await fetch(endpoint, { signal: AbortSignal.timeout(4500) });
      if (r.ok) {
        const j = await r.json();
        const items = (j.data || []).map(x => {
          const full = x.images?.downsized_medium?.url || x.images?.original?.url || '';
          const preview = x.images?.fixed_height_small?.url || full;
          return full ? { id: String(x.id || full), title: String(x.title || 'GIF'), url: full, preview } : null;
        }).filter(Boolean);
        if (items.length) return { provider: 'giphy', items };
      }
    } catch {}
  }
  const ql = q.toLocaleLowerCase();
  const filtered = ql ? BUILTIN_GIFS.filter(g => g.title.toLocaleLowerCase().includes(ql) || g.tags.includes(ql)) : BUILTIN_GIFS;
  return {
    provider: 'builtin',
    items: (filtered.length ? filtered : BUILTIN_GIFS).map(g => ({ id: g.id, title: g.title, url: g.url, preview: g.url }))
  };
}

const body = req => new Promise((ok, no) => {
  let b = '', oversized = false;
  req.on('data', d => { if (oversized) return; b += d; if (Buffer.byteLength(b) > 8000) { oversized = true; no(); } });
  req.on('end', () => { if (oversized) return; try { const value = JSON.parse(b || '{}'); if (!value || typeof value !== 'object' || Array.isArray(value)) return no(); ok(value); } catch { no(); } });
});
const raw = (req, max) => new Promise((ok, no) => {
  const a = []; let n = 0;
  req.on('data', d => { n += d.length; if (n > max) no(); else a.push(d); });
  req.on('end', () => ok(Buffer.concat(a))); req.on('error', no);
});
const num = (v, lo, hi) => Math.max(lo, Math.min(hi, Number(v) || 0));
function validPushEndpoint(value) { try { const u = new URL(String(value || '')), h = u.hostname.toLowerCase(); return u.protocol === 'https:' && u.href === value && u.username === '' && u.password === '' && u.port === '' && u.href.length <= 2048 && (h === 'fcm.googleapis.com' || h === 'push.services.mozilla.org' || h.endsWith('.push.services.mozilla.org') || h.endsWith('.push.apple.com') || h.endsWith('.notify.windows.com')); } catch { return false; } }
function validPushKey(value, bytes) { if (typeof value !== 'string' || value.length > 160 || !/^[A-Za-z0-9_-]+$/.test(value)) return false; try { return Buffer.from(value, 'base64url').length === bytes; } catch { return false; } }

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x'), q = url.searchParams;

  if (req.method === 'GET' && url.pathname === '/gif-search') {
    const c = resolveClient(q.get('id'), req.headers['x-lakou-token']);
    if (!c) { res.writeHead(403); return res.end(); }
    const data = await searchGifs(q.get('q') || '');
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify(data));
  }

  if (req.method === 'GET' && url.pathname === '/push-key') { if (!VAPID_PUBLIC) { res.writeHead(503); return res.end(); } res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end(JSON.stringify({ key: VAPID_PUBLIC })); }
  if (req.method === 'POST' && url.pathname === '/push/subscribe') {
    if (!VAPID_PUBLIC || !VAPID_PRIVATE) { res.writeHead(503); return res.end(); }
    let d; try { d = await body(req); } catch { res.writeHead(400); return res.end(); }
    const id = String(d.id || ''), room = String(d.room || '').toLowerCase(), sub = d.subscription;
    if (!/^[A-Za-z0-9_-]{6,80}$/.test(id) || !(PUBLIC.includes(room) || CODE.test(room)) || !sub || !validPushEndpoint(sub.endpoint) || !validPushKey(sub.keys?.p256dh, 65) || !validPushKey(sub.keys?.auth, 16)) { res.writeHead(400); return res.end(); }
    const c = resolveClient(id, req.headers['x-lakou-token']);
    if (!c || c.room !== room) { res.writeHead(403); return res.end(); }
    const now = Date.now(); for (const [ep, s] of Object.entries(pushSubs)) if (now - (Number(s.at) || 0) > PUSH_SUB_MAX_AGE) delete pushSubs[ep];
    if (pushSubs[sub.endpoint] && pushSubs[sub.endpoint].id !== id) { res.writeHead(409); return res.end(); }
    if (!pushSubs[sub.endpoint] && Object.keys(pushSubs).length >= MAX_PUSH_SUBS) { res.writeHead(429); return res.end(); }
    pushSubs[sub.endpoint] = { id, name: c.name, room, subscription: sub, at: now, authVersion: 1, roomOwnerHash: rooms[room]?.ownerHash || '' }; dirty(); res.writeHead(204); return res.end();
  }
  if (req.method === 'POST' && url.pathname === '/push/unsubscribe') {
    let d; try { d = await body(req); } catch { res.writeHead(400); return res.end(); }
    const endpoint = String(d.endpoint || ''), id = String(d.id || '');
    if (!validPushEndpoint(endpoint) || !/^[A-Za-z0-9_-]{6,80}$/.test(id)) { res.writeHead(400); return res.end(); }
    if (!resolveClient(id, req.headers['x-lakou-token']) || (pushSubs[endpoint] && pushSubs[endpoint].id !== id)) { res.writeHead(403); return res.end(); }
    if (pushSubs[endpoint]) { delete pushSubs[endpoint]; dirty(); }
    res.writeHead(204); return res.end();
  }

  /* --- Koneksyon tan reyèl (SSE) --- */
  if (url.pathname === '/events') {
    const id = (q.get('id') || '').slice(0, 40);
    const name = (q.get('name') || 'Anonim').trim().slice(0, 20) || 'Anonim';
    const hue = Math.abs(parseInt(q.get('hue')) || 0) % 360;
    const rq = (q.get('room') || '').toLowerCase();
    const room = PUBLIC.includes(rq) || CODE.test(rq) ? rq : 'lakou';
    if (!/^[A-Za-z0-9_-]{1,40}$/.test(id)) { res.writeHead(400); return res.end(); }
    const roomState = getRoom(room); purgeExpired(room);
    const ticketValid = () => !roomState.passHash || !!(accessTickets.get(q.get('ticket')) && accessTickets.get(q.get('ticket')).room === room && accessTickets.get(q.get('ticket')).expires > Date.now());
    const locked = (cookie = '') => { res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', ...(cookie ? { 'Set-Cookie': cookie } : {}) }); send(res, 'locked', {}); res.end(); };
    if (!ticketValid()) return locked();
    if ((roomState.blocked || []).includes(id)) { res.writeHead(403); return res.end('Aksè refize'); }
    const identity = await claimIdentity(req, id);
    if (res.destroyed) return;
    if (identity.error) {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store' });
      send(res, identity.error === 'conflict' ? 'identity_conflict' : 'identity_unavailable', {});
      return res.end();
    }
    // Authorization can change while a new identity is being persisted.
    if (!ticketValid()) return locked(identity.setCookie);
    if ((roomState.blocked || []).includes(id)) { res.writeHead(403, identity.setCookie ? { 'Set-Cookie': identity.setCookie } : {}); return res.end('Aksè refize'); }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store, no-transform', 'X-Accel-Buffering': 'no', Connection: 'keep-alive', ...(identity.setCookie ? { 'Set-Cookie': identity.setCookie } : {}) });
    res.write('retry: 2000\n\n');
    const prev = clients.get(id);
    let isNew = true;
    if (prev) {
      clearTimeout(prev.timer);
      if (prev.res) prev.res.end();
      isNew = prev.room !== room;
      if (isNew) { clients.delete(id); presence(prev.room, { type: 'leave', name: prev.name }); }
    }
    // Reuse a live/grace token only after the independent browser proof passed.
    // Once presence is gone, issue a fresh token instead of disclosing a cached one.
    const token = prev?.token || crypto.randomBytes(24).toString('hex');
    const clientObj = { id, res, name, hue, room, token, proofHash: identity.proofHash };
    clients.set(id, clientObj);
    rememberSession(clientObj);
    const historyForViewer = getRoom(room).msgs.map(m => formatMsgFor(m, id));
    send(res, 'hello', { room, title: getRoom(room).title || '', ttl: getRoom(room).ttl || 0, history: historyForViewer, users: users(room), counts: counts(), token, lanIp: detectLanIp() });
    sendTrashList(id);
    presence(room, isNew ? { type: 'join', name, id } : null);
    const hb = setInterval(() => res.write(': ping\n\n'), 20000);
    req.on('close', () => {
      clearInterval(hb);
      const c = clients.get(id);
      if (!c || c.res !== res) return;
      c.res = null;
      rememberSession(c); // recovery starts when the SSE connection actually drops
      c.timer = setTimeout(() => { clients.delete(id); presence(room, { type: 'leave', name }); }, PRESENCE_GRACE_MS);
    });
    return;
  }

  /* --- Voye foto / GIF anime / mesaj vokal --- */
  if (req.method === 'POST' && url.pathname === '/media') {
    const c = resolveClient(q.get('id'), req.headers['x-lakou-token']), kind = q.get('kind');
    const type = (req.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
    if (!c) { res.writeHead(403); return res.end(); }
    if (!TYPES[kind] || !TYPES[kind].includes(type)) { res.writeHead(415); return res.end(); }
    const maxBytes = (kind === 'image' && type === 'image/gif') ? MAX_GIF_MEDIA : MAX_MEDIA;
    let buf; try { buf = await raw(req, maxBytes); } catch { res.writeHead(413, { Connection: 'close' }); return res.end(); }
    if (!buf.length) { res.writeHead(400); return res.end(); }
    if (kind === 'image') {
      const okImg = (type === 'image/jpeg' && buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff)
        || (type === 'image/png' && buf.length >= 8 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47)
        || (type === 'image/gif' && buf.length >= 6 && (buf.toString('ascii', 0, 6) === 'GIF87a' || buf.toString('ascii', 0, 6) === 'GIF89a'))
        || (type === 'image/webp' && buf.length >= 12 && buf.toString('ascii', 0, 4) === 'RIFF' && buf.toString('ascii', 8, 12) === 'WEBP');
      if (!okImg) { res.writeHead(400); return res.end(); }
    }
    const mid = crypto.randomBytes(8).toString('hex');
    mediaCache.set(mid, { type, buf });
    if (mediaCache.size > 40) mediaCache.delete(mediaCache.keys().next().value);
    try { await kvSet('lakou-m-' + mid, type + '|' + buf.toString('base64'), WEEK); } catch (e) { console.error('Medya pa sove:', e.message); }
    const media = kind === 'image'
      ? { id: mid, kind, mime: type, w: Math.round(num(q.get('w'), 1, 4000)), h: Math.round(num(q.get('h'), 1, 4000)) }
      : { id: mid, kind, dur: Math.round(num(q.get('dur'), 1, 90) * 10) / 10 };
    addMsg(c, q.get('id'), '', Number(q.get('replyTo')) || 0, media);
    res.writeHead(204); return res.end();
  }

  /* --- Kreye sal ak sekrè pwopriyetè --- */
  if (req.method === 'POST' && url.pathname === '/create') {
    let d; try { d = await body(req); } catch { res.writeHead(400); return res.end(); }
    const code = String(d.room || '').toLowerCase(), owner = String(d.owner || '');
    if (!CODE.test(code) || PUBLIC.includes(code) || owner.length < 32) { res.writeHead(400); return res.end(); }
    const R = getRoom(code);
    const password = String(d.password || '').trim(), ttl = Number(d.ttl) || 0; if (password && password.length < 8) { res.writeHead(400); return res.end(); } if (![0, 3600, 86400, 604800].includes(ttl)) { res.writeHead(400); return res.end(); }
    if (R.ownerHash) { res.writeHead(409); return res.end(); }
    R.ownerHash = crypto.createHash('sha256').update(owner).digest('hex');
    const title = String(d.title || '').replace(/\s+/g, ' ').trim().slice(0, 30); if (title) R.title = title; if (ttl) R.ttl = ttl; if (password) { R.passSalt = crypto.randomBytes(16).toString('hex'); R.passHash = crypto.scryptSync(password, R.passSalt, 32).toString('hex'); }
    R.at = Date.now(); dirty(); const ticket = crypto.randomBytes(24).toString('hex'); accessTickets.set(ticket, { room: code, expires: Date.now() + 300000 }); res.writeHead(201, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ticket }));
  }

  if (req.method === 'POST' && url.pathname === '/access') {
    let d; try { d = await body(req); } catch { res.writeHead(400); return res.end(); }
    const code = String(d.room || '').toLowerCase(), pw = String(d.password || '');
    if (!CODE.test(code) || PUBLIC.includes(code)) { res.writeHead(400); return res.end(); }
    const R = rooms[code]; if (!R?.passHash || !R.passSalt) { res.writeHead(403); return res.end(); }
    const attemptKey = (req.socket.remoteAddress || 'unknown') + '|' + code, now = Date.now(), a = accessAttempts.get(attemptKey) || { n: 0, at: now };
    if (now - a.at > 300000) { a.n = 0; a.at = now; } if (a.n >= 8) { res.writeHead(429); return res.end(); } a.n++; accessAttempts.set(attemptKey, a);
    const given = R.passHash && R.passSalt ? crypto.scryptSync(pw, R.passSalt, 32) : Buffer.alloc(32), expected = R.passHash ? Buffer.from(R.passHash, 'hex') : Buffer.alloc(32);
    if (!R.passHash || !crypto.timingSafeEqual(given, expected)) { res.writeHead(403); return res.end(); }
    accessAttempts.delete(attemptKey);
    const ticket = crypto.randomBytes(24).toString('hex'); accessTickets.set(ticket, { room: code, expires: Date.now() + 300000 });
    for (const [k, v] of accessTickets) if (v.expires < Date.now()) accessTickets.delete(k);
    res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ticket }));
  }

  /* --- Mesaj, ekri, reyaksyon, sondaj, restore --- */
  if (req.method === 'POST') {
    let d; try { d = await body(req); } catch { res.writeHead(400); return res.end(); }
    const tok = req.headers['x-lakou-token'] || d.token;
    const c = resolveClient(d.id, tok);
    if (!c) { res.writeHead(403); return res.end(); }
    if (url.pathname === '/ttl') {
      const R = getRoom(c.room), ttl = Number(d.ttl) || 0, owner = String(d.owner || ''); if (PUBLIC.includes(c.room) || !R.ownerHash || crypto.createHash('sha256').update(owner).digest('hex') !== R.ownerHash || ![0, 3600, 86400, 604800].includes(ttl)) { res.writeHead(403); return res.end(); }
      if (ttl) R.ttl = ttl; else delete R.ttl; R.at = Date.now(); broadcast(c.room, 'ttl', { ttl, by: c.name }); dirty();
    } else if (url.pathname === '/poll') {
      if (isDupClientMsg(d.id, d.clientMsgId)) { res.writeHead(204); return res.end(); }
      const question = String(d.question || '').trim().slice(0, 180);
      const options = [...new Set((Array.isArray(d.options) ? d.options : []).map(x => String(x).trim().slice(0, 80)).filter(Boolean))].slice(0, 6);
      const anonymous = d.anonymous !== undefined ? !!d.anonymous : false;
      const rawWindow = d.changeWindowSec !== undefined ? Number(d.changeWindowSec) : -1;
      const changeWindowSec = [-1, 0, 60, 180, 300].includes(rawWindow) ? rawWindow : -1;
      let closesAt = 0;
      if (d.closesAt) {
        const ts = Number(d.closesAt);
        if (Number.isFinite(ts) && ts > Date.now() + 5000 && ts <= Date.now() + 30 * DAY) closesAt = Math.round(ts);
      } else if (d.durationSec) {
        const dur = Number(d.durationSec);
        if (Number.isFinite(dur) && dur >= 10 && dur <= 30 * 86400) closesAt = Date.now() + Math.round(dur * 1000);
      }
      if (question && options.length >= 2) {
        addMsg(c, d.id, question, 0, null, {
          question, options, votes: {}, voteTimes: {}, voterNames: {},
          anonymous, changeWindowSec, closesAt, closed: false, reminded: false, creatorId: d.id
        });
      }
    } else if (url.pathname === '/vote') {
      const R = getRoom(c.room), m = R.msgs.find(x => x.id === Number(d.msgId)), choice = Number(d.choice);
      if (m?.poll && !m.deleted && Number.isInteger(choice) && choice >= 0 && choice < m.poll.options.length) {
        const now = Date.now();
        if (m.poll.closesAt && m.poll.closesAt <= now && !m.poll.closed) closePollNow(c.room, m.id);
        if (m.poll.closed) { res.writeHead(409, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ error: 'closed' })); }
        m.poll.votes = m.poll.votes || {};
        m.poll.voteTimes = m.poll.voteTimes || {};
        m.poll.voterNames = m.poll.voterNames || {};
        const hadPrev = Object.hasOwn(m.poll.votes, d.id);
        const prevChoice = m.poll.votes[d.id];
        if (hadPrev && prevChoice === choice) { res.writeHead(204); return res.end(); }
        if (hadPrev) {
          const winSec = m.poll.changeWindowSec ?? -1;
          const firstAt = m.poll.voteTimes[d.id] || now;
          if (winSec === 0 || (winSec > 0 && now - firstAt > winSec * 1000)) {
            res.writeHead(409, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({ error: 'locked' }));
          }
        } else {
          m.poll.voteTimes[d.id] = now;
        }
        m.poll.votes[d.id] = choice;
        m.poll.voterNames[d.id] = c.name;
        broadcastPoll(c.room, m);
        if (hadPrev) {
          const who = m.poll.anonymous ? 'Yon patisipan' : c.name;
          const txt = `📊 ${who} chanje repons li nan sondaj «${m.poll.question}»`;
          broadcast(c.room, 'pollnotice', { kind: 'changed', msgId: m.id, question: m.poll.question, text: txt, concerned: false });
        }
        dirty();
      }
    } else if (url.pathname === '/gif') {
      if (isDupClientMsg(d.id, d.clientMsgId)) { res.writeHead(204); return res.end(); }
      let u; try { u = new URL(String(d.url || '')); } catch {}
      const host = u ? u.hostname.toLowerCase() : '';
      const allowed = u && u.protocol === 'https:' && (GIF_HOSTS.includes(host) || host.endsWith('.tenor.com') || host.endsWith('.giphy.com') || host.endsWith('.klipy.com')) && /\.(gif|webp)(\?|$)/i.test(u.pathname + u.search);
      if (allowed) addMsg(c, d.id, '', Number(d.replyTo) || 0, null, null, u.href);
    } else if (url.pathname === '/send') {
      if (isDupClientMsg(d.id, d.clientMsgId)) { res.writeHead(204); return res.end(); }
      const text = String(d.text || '').trim().slice(0, 1000);
      if (text) addMsg(c, d.id, text, d.replyTo);
    } else if (url.pathname === '/edit' || url.pathname === '/delete') {
      const R = getRoom(c.room), m = R.msgs.find(x => x.id === Number(d.msgId));
      if (m && m.uid === d.id) {
        if (url.pathname === '/edit') {
          if (!m.deleted && !m.poll && !m.media && !m.gif) {
            const text = String(d.text || '').trim().slice(0, 1000);
            if (text) { m.text = text; m.edited = true; broadcast(c.room, 'change', { msg: m }); dirty(); }
          }
        } else if (!m.deleted) {
          clearPollTimers(m.id);
          const canKeepRestore = d.keepRestore === true;
          if (canKeepRestore) {
            const snapshot = {
              text: m.text || '',
              edited: !!m.edited,
              reply: m.reply ? { ...m.reply } : null,
              media: m.media ? { ...m.media } : undefined,
              poll: m.poll ? JSON.parse(JSON.stringify(m.poll)) : undefined,
              gif: m.gif || undefined
            };
            const deletedAt = Date.now(), expiresAt = deletedAt + RESTORE_MS;
            clearTimeout(restoreTrash.get(m.id)?.timer);
            const timer = setTimeout(() => finalizeTrash(m.id), RESTORE_MS);
            restoreTrash.set(m.id, { room: c.room, uid: d.id, snapshot, deletedAt, expiresAt, timer });
          } else {
            discardMedia(m);
          }
          m.deleted = true; m.text = ''; delete m.media; delete m.poll; delete m.gif; m.reply = null; delete m.restored;
          broadcast(c.room, 'change', { msg: m });
          if (canKeepRestore) sendTrashList(d.id);
          dirty();
        }
      }
    } else if (url.pathname === '/restore') {
      const msgId = Number(d.msgId), entry = restoreTrash.get(msgId);
      const R = getRoom(c.room), m = R.msgs.find(x => x.id === msgId);
      if (!entry || entry.uid !== d.id || entry.room !== c.room || entry.expiresAt <= Date.now() || !m || !m.deleted) {
        if (entry && entry.expiresAt <= Date.now()) finalizeTrash(msgId);
        res.writeHead(410, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ error: 'expired' }));
      }
      clearTimeout(entry.timer);
      restoreTrash.delete(msgId);
      const s = entry.snapshot;
      m.deleted = false;
      m.text = s.text || '';
      if (s.edited) m.edited = true; else delete m.edited;
      m.reply = s.reply || null;
      if (s.media) m.media = s.media; else delete m.media;
      if (s.poll) { m.poll = s.poll; schedulePollLifecycle(c.room, m); } else delete m.poll;
      if (s.gif) m.gif = s.gif; else delete m.gif;
      m.restored = true;
      for (const cl of clients.values()) {
        if (cl.room === c.room && cl.res) send(cl.res, 'change', { msg: formatMsgFor(m, cl.id) });
      }
      sendTrashList(d.id);
      dirty();
    } else if (url.pathname === '/purge-delete') {
      const msgId = Number(d.msgId), entry = restoreTrash.get(msgId);
      if (entry && entry.uid === d.id) finalizeTrash(msgId);
    } else if (url.pathname === '/kick') {
      const R = getRoom(c.room), owner = String(d.owner || ''), target = String(d.target || '');
      if (!R.ownerHash || crypto.createHash('sha256').update(owner).digest('hex') !== R.ownerHash) { res.writeHead(403); return res.end(); }
      if (target && target !== c.id) {
        R.blocked = R.blocked || []; if (!R.blocked.includes(target)) R.blocked.push(target); if (R.blocked.length > 100) R.blocked.shift();
        sessionTokens.delete(target);
        for (const [ep, sub] of Object.entries(pushSubs)) if (sub.id === target && sub.room === c.room) delete pushSubs[ep];
        const v = clients.get(target); if (v && v.room === c.room) { v.token = ''; if (v.res) send(v.res, 'kicked', {}); setTimeout(() => { const z = clients.get(target); if (z && z.room === c.room) { if (z.res) z.res.end(); clearTimeout(z.timer); clients.delete(target); presence(c.room, { type: 'leave', name: z.name }); } }, 100); } dirty();
      }
    } else if (url.pathname === '/rename') {
      const title = String(d.title || '').replace(/\s+/g, ' ').trim().slice(0, 30);
      if (!PUBLIC.includes(c.room)) {
        const R = getRoom(c.room);
        const owner = String(d.owner || '');
        if (!R.ownerHash || !owner || crypto.createHash('sha256').update(owner).digest('hex') !== R.ownerHash) { res.writeHead(403); return res.end(); }
        if (title) R.title = title; else delete R.title;
        R.at = Date.now();
        broadcast(c.room, 'title', { title, by: c.name });
        dirty();
      }
    } else if (url.pathname === '/typing') {
      broadcast(c.room, 'typing', { id: d.id, name: c.name });
    } else if (url.pathname === '/react') {
      const m = getRoom(c.room).msgs.find(m => m.id === d.msgId);
      // Emoji can contain long ZWJ/skin-tone sequences. Define own keys safely,
      // including legacy strings like "toString" or "__proto__".
      const e = String(d.emoji || '').slice(0, 64);
      if (m && !m.deleted && e) {
        if (!Object.hasOwn(m.reacts, e)) Object.defineProperty(m.reacts, e, { value: [], writable: true, enumerable: true, configurable: true });
        const a = m.reacts[e];
        const i = a.indexOf(d.id);
        if (i >= 0) a.splice(i, 1); else a.push(d.id);
        if (!a.length) delete m.reacts[e];
        broadcast(c.room, 'react', { msgId: m.id, reacts: m.reacts, by: d.id, added: i < 0 });
        dirty();
      }
    }
    res.writeHead(204); return res.end();
  }

  if (req.method === 'GET' && ['/manifest.json', '/sw.js', '/icon.svg', '/icon-192.png', '/icon-512.png', '/fonts/pjs-latin.woff2', '/fonts/pjs-latin-ext.woff2', '/emoji-data.js'].includes(url.pathname)) {
    const types = { '/manifest.json': 'application/manifest+json; charset=utf-8', '/sw.js': 'text/javascript; charset=utf-8', '/icon.svg': 'image/svg+xml', '/icon-192.png': 'image/png', '/icon-512.png': 'image/png', '/fonts/pjs-latin.woff2': 'font/woff2', '/fonts/pjs-latin-ext.woff2': 'font/woff2', '/emoji-data.js': 'text/javascript; charset=utf-8' };
    const cacheHdr = url.pathname === '/sw.js' ? 'no-cache' : url.pathname.startsWith('/fonts/') ? 'public, max-age=31536000, immutable' : 'public, max-age=3600';
    fs.readFile(path.join(__dirname, url.pathname.slice(1)), (err, data) => { if (err) { res.writeHead(404); return res.end(); } res.writeHead(200, { 'Content-Type': types[url.pathname], 'Cache-Control': cacheHdr, 'X-Content-Type-Options': 'nosniff' }); res.end(data); }); return;
  }

  /* --- Sèvi medya --- */
  const mm = url.pathname.match(/^\/media\/([a-f0-9]{16})$/);
  if (mm) {
    let m = mediaCache.get(mm[1]);
    if (!m) {
      let v = null; try { v = await kvGet('lakou-m-' + mm[1]); } catch {}
      if (v) {
        const i = v.indexOf('|'); m = { type: v.slice(0, i), buf: Buffer.from(v.slice(i + 1), 'base64') }; mediaCache.set(mm[1], m);
        if (mediaCache.size > 40) mediaCache.delete(mediaCache.keys().next().value);
      }
    }
    if (!m) { res.writeHead(404); return res.end(); }
    const h = { 'Content-Type': m.type, 'Accept-Ranges': 'bytes', 'Cache-Control': 'public, max-age=604800, immutable', 'X-Content-Type-Options': 'nosniff' };
    const rg = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
    if (rg && (rg[1] || rg[2])) {
      const L = m.buf.length;
      let a = rg[1] ? +rg[1] : L - +rg[2], b = rg[1] && rg[2] ? +rg[2] : L - 1;
      a = Math.max(0, a); b = Math.min(L - 1, b);
      if (a > b) { res.writeHead(416, { 'Content-Range': `bytes */${L}` }); return res.end(); }
      res.writeHead(206, { ...h, 'Content-Range': `bytes ${a}-${b}/${L}`, 'Content-Length': b - a + 1 });
      return res.end(m.buf.subarray(a, b + 1));
    }
    res.writeHead(200, { ...h, 'Content-Length': m.buf.length });
    return res.end(m.buf);
  }

  if (req.method === 'GET' && (url.pathname === '/gid' || url.pathname === '/gid.html')) {
    fs.readFile(path.join(__dirname, 'gid.html'), (err, data) => {
      if (err) { res.writeHead(404); return res.end('not found'); }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'public, max-age=300',
        'Content-Security-Policy': `default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; font-src 'self' data:; img-src 'self' data:; ${FRAME_CSP}base-uri 'self'`,
        ...FRAME_HEADERS,
        'X-Content-Type-Options': 'nosniff',
        'Referrer-Policy': 'no-referrer'
      });
      res.end(data);
    });
    return;
  }

  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(500); return res.end('error'); }
    res.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-store',
      'Content-Security-Policy': `default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; font-src 'self' data:; img-src 'self' data: blob: https://*.tenor.com https://*.giphy.com https://*.klipy.com; media-src 'self' blob:; connect-src 'self'; ${FRAME_CSP}base-uri 'self'`,
      ...FRAME_HEADERS,
      'X-Content-Type-Options': 'nosniff',
      'Referrer-Policy': 'no-referrer'
    });
    res.end(data);
  });
});

load().then(() => server.listen(PORT, '0.0.0.0', () => console.log('Lakou ap koute sou pò ' + PORT)));
for (const s of ['SIGTERM', 'SIGINT']) process.on(s, async () => { clearTimeout(saveT); await identityWrites; await save(); process.exit(0); });
