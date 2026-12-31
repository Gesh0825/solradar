// EUR/USD 15-minute signal bot (Cloudflare Worker + Telegram)
// Rule: when a 15-minute candle moves at least 2x the normal size for that hour, bet against it for 15 minutes.
// It only sends messages and keeps score. It never trades and never touches a broker account.
import { DurableObject } from 'cloudflare:workers';

const PIP = 0.0001;
export const RULE = { need: 2.0, warn: 1.7, firstHour: 3, lastHour: 22, days: 60, minDays: 20 };
const DERIV = ['https://api.derivws.com/trading/v1/options/ws/public', 'https://api-core.deriv.com/options/v1/ws/public', 'https://ws.derivws.com/websockets/v3?app_id=1089'];
const SWISSQUOTE = 'https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/EUR/USD';
// Normal 15-minute move per hour in pips (Sept to Nov 2026). Used only until the live table has been worked out.
const START_NORM = [2.2, 3.24, 2.84, 3.69, 3.57, 3.19, 2.94, 2.41, 2.88, 4.05, 4.89, 4.95, 4.24, 3.46, 3.97, 7.38, 5.57, 6.14, 4.83, 3.48, 3.08, 5.89, 2.67, 2.16];

// ---------- clock: hours are counted from the New York close (17:00 New York = hour 0) ----------
const nyOff = new Map();
function nyOffset(ms) {
  const day = Math.floor(ms / 86400000);
  if (!nyOff.has(day)) {
    const noon = day * 86400000 + 43200000;
    const p = Object.fromEntries(new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric' }).formatToParts(noon).map(x => [x.type, +x.value]));
    nyOff.set(day, Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute) - noon);
    if (nyOff.size > 400) nyOff.delete(nyOff.keys().next().value);
  }
  return nyOff.get(day);
}
export function clock(ms) {
  const d = new Date(ms + nyOffset(ms) + 7 * 3600000);
  const wd = d.getUTCDay();
  return { hour: d.getUTCHours(), day: d.toISOString().slice(0, 10), open: wd >= 1 && wd <= 5 };
}
// Mauritius time for everything the user reads
const mu = ms => new Date(ms + 4 * 3600000);
const hhmm = ms => mu(ms).toISOString().slice(11, 16);
const hhmmss = ms => mu(ms).toISOString().slice(11, 19);
const dMon = ms => { const d = mu(ms); return d.getUTCDate() + ' ' + 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split(' ')[d.getUTCMonth()]; };

// ---------- the rule ----------
// candles: [{t: start in ms, c: close}] sorted by time. Returns the normal move for each hour, using finished days only.
export function normalMoves(candles, today, size = 900000) {
  const by = Array.from({ length: 24 }, () => new Map());
  for (let i = 1; i < candles.length; i++) {
    if (candles[i].t - candles[i - 1].t !== size) continue;
    const k = clock(candles[i].t);
    if (k.day >= today) continue;
    const r = candles[i].c - candles[i - 1].c, m = by[k.hour], v = m.get(k.day) || [0, 0];
    v[0] += r * r; v[1]++; m.set(k.day, v);
  }
  return by.map(m => {
    const days = [...m.keys()].sort().slice(-RULE.days);
    if (days.length < RULE.minDays) return null;
    return Math.sqrt(days.reduce((a, d) => a + m.get(d)[0] / m.get(d)[1], 0) / days.length);
  });
}
// one finished (or almost finished) candle: how big was the move, and is it a signal?
export function judge(start, move, norm) {
  const k = clock(start), n = norm && norm[k.hour];
  if (!k.open || !n) return { ok: false, x: 0, hour: k.hour, n: n || 0 };
  return { ok: k.hour >= RULE.firstHour && k.hour <= RULE.lastHour, x: Math.abs(move) / n, hour: k.hour, n, side: move > 0 ? 'LOWER' : 'HIGHER' };
}

// ---------- prices ----------
const late = (ms, what) => new Promise((_, no) => setTimeout(() => no(new Error(what + ' took too long')), ms));
async function derivOnce(url, reqs, ms) {
  let ws;
  try {
    return await Promise.race([late(ms, 'Deriv'), (async () => {
      const r = await fetch(url, { headers: { Upgrade: 'websocket' } });
      ws = r.webSocket;
      if (!ws) throw new Error('Deriv answered ' + r.status + ' ' + (await r.text().catch(() => '')).replace(/<style[\s\S]*?<\/style>|<script[\s\S]*?<\/script>|<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 160));
      ws.accept();
      const got = {};
      return await new Promise((yes, no) => {
        ws.addEventListener('message', e => {
          if (typeof e.data !== 'string' || e.data === 'ping') { if (e.data === 'ping') ws.send('pong'); return; }
          let m; try { m = JSON.parse(e.data); } catch { return; }
          if (m.error) return no(new Error('Deriv: ' + (m.error.message || m.error.code)));
          const id = m.req_id || (m.echo_req && m.echo_req.req_id);
          if (id) got[id] = m;
          if (Object.keys(got).length === reqs.length) yes(reqs.map((_, i) => got[i + 1]));
        });
        ws.addEventListener('close', () => no(new Error('Deriv closed the line')));
        ws.addEventListener('error', () => no(new Error('Deriv line error')));
        reqs.forEach((q, i) => ws.send(JSON.stringify({ ...q, req_id: i + 1 })));
      });
    })()]);
  } finally { try { ws && ws.close(1000); } catch {} }
}
let goodUrl = DERIV[0];
async function deriv(env, reqs, ms = 3500) {
  const urls = env.DERIV_URL ? [env.DERIV_URL] : [goodUrl, ...DERIV.filter(u => u !== goodUrl)];
  const errs = [];
  for (const u of urls) { try { const r = await derivOnce(u, reqs, ms); goodUrl = u; return r; } catch (e) { errs.push(new URL(u).host + ': ' + (e.message || e)); } }
  throw new Error(errs.join(' | '));
}
const qCandles = (count, size, end = 'latest') => ({ ticks_history: 'frxEURUSD', adjust_start_time: 1, count, end: String(end), style: 'candles', granularity: size / 1000 });
const qTick = (end = 'latest') => ({ ticks_history: 'frxEURUSD', adjust_start_time: 1, count: 1, end: String(end), style: 'ticks' });
const toCandles = m => (m.candles || []).map(c => ({ t: c.epoch * 1000, c: +c.close }));
async function swissquote(env) {
  const r = await fetch(env.SQ_URL || SWISSQUOTE, { signal: AbortSignal.timeout(3500), headers: { 'cache-control': 'no-cache' } });
  if (!r.ok) throw new Error('Swissquote answered ' + r.status);
  const all = (await r.json()).filter(x => x.spreadProfilePrices && x.spreadProfilePrices.length).sort((a, b) => b.ts - a.ts);
  if (!all.length) throw new Error('Swissquote sent no price');
  const q = [...all[0].spreadProfilePrices].sort((a, b) => (a.ask - a.bid) - (b.ask - b.bid))[0];
  return { p: (q.bid + q.ask) / 2, t: all[0].ts };
}

// ---------- the always-on part ----------
export class Brain extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.size = +(env.CANDLE_MS || 900000);
    ctx.blockConcurrencyWhile(async () => {
      this.sql.exec('CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)');
      this.sql.exec('CREATE TABLE IF NOT EXISTS tasks(type TEXT, ref INTEGER, at INTEGER, PRIMARY KEY(type, ref))');
      this.sql.exec('CREATE TABLE IF NOT EXISTS signals(id INTEGER PRIMARY KEY, side TEXT, move REAL, x REAL, close REAL, entry REAL, exit REAL, pips REAL, res TEXT)');
    });
  }
  get(k, d = null) { const r = this.sql.exec('SELECT v FROM kv WHERE k=?', k).toArray()[0]; return r ? JSON.parse(r.v) : d; }
  put(k, v) { this.sql.exec('INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v', k, JSON.stringify(v)); }
  part(ms) { return Math.round(ms * this.size / 900000); }              // lets the tests run a 15-minute candle in seconds

  // ----- Telegram -----
  async tg(method, body) {
    const token = String(this.env.TELEGRAM_BOT_TOKEN || '').replace(/\s+/g, '').replace(/^bot/i, '');
    for (let i = 0; i < 3; i++) {
      try {
        const r = await fetch(`${this.env.TG_API || 'https://api.telegram.org'}/bot${token}/${method}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(8000) });
        const j = await r.json().catch(() => ({ ok: false, description: 'HTTP ' + r.status }));
        if (j.ok) return j;
        if (r.status !== 429 && r.status < 500) { this.put('tgError', { t: Date.now(), e: j.description }); return j; }
      } catch (e) { this.put('tgError', { t: Date.now(), e: String(e.message || e) }); }
      await new Promise(f => setTimeout(f, 700 * (i + 1)));
    }
    return { ok: false };
  }
  async say(text, opt = {}) {
    const chat = this.get('owner');
    if (!chat) return;
    return this.tg('sendMessage', { chat_id: chat, text, parse_mode: 'HTML', disable_web_page_preview: true, ...opt });
  }
  alertsOn(now = Date.now()) {
    if (this.get('paused')) return false;
    const q = this.get('quiet');
    if (!q) return true;
    const h = mu(now).getUTCHours();
    return q[0] === q[1] ? true : q[0] < q[1] ? !(h >= q[0] && h < q[1]) : !(h >= q[0] || h < q[1]);
  }

  // ----- schedule -----
  async arm() {
    const now = Date.now(), T = (Math.floor(now / this.size) + 1) * this.size, add = (type, ref, at) => this.sql.exec('INSERT OR IGNORE INTO tasks(type,ref,at) VALUES(?,?,?)', type, ref, at);
    if (T - this.part(60000) > now) add('warn', T, T - this.part(60000));
    add('close', T, T + this.part(1000));
    const next = this.sql.exec('SELECT MIN(at) AS a FROM tasks').one().a;
    await this.ctx.storage.setAlarm(Math.max(next, now + 5));
  }
  async alarm() {
    try {
      for (let i = 0; i < 20; i++) {
        const t = this.sql.exec('SELECT * FROM tasks WHERE at<=? ORDER BY at LIMIT 1', Date.now() + 15).toArray()[0];
        if (!t) break;
        this.sql.exec('DELETE FROM tasks WHERE type=? AND ref=?', t.type, t.ref);
        try { await this[t.type](t.ref); } catch (e) { this.put('lastError', { t: Date.now(), e: t.type + ': ' + (e.message || e) }); }
      }
    } finally { await this.arm(); }
  }

  // ----- prices for one candle -----
  ready() { return this.env.TEST_NORM ? Array(24).fill(+this.env.TEST_NORM) : (this.get('norm') || {}).v || null; }
  async table(force) {
    const today = clock(Date.now()).day, saved = this.get('norm');
    if (this.env.TEST_NORM) return Array(24).fill(+this.env.TEST_NORM);
    if (!force && saved && saved.day === today) return saved.v;
    if (!force && saved && Date.now() - (this.get('normTry') || 0) < 1800000) return saved.v;
    this.put('normTry', Date.now());
    try {
      const all = new Map(); let end = 'latest';
      for (let i = 0; i < 8; i++) {
        const [m] = await deriv(this.env, [qCandles(1000, this.size, end)], 8000), c = toCandles(m);
        if (!c.length) break;
        const before = all.size; c.forEach(x => all.set(x.t, x));
        if (all.size === before) break;
        end = c[0].t / 1000 - 1;
      }
      const v = normalMoves([...all.values()].sort((a, b) => a.t - b.t), today, this.size);
      if (v.filter(Boolean).length < 20) throw new Error('not enough history yet');
      this.put('norm', { day: today, v, n: all.size }); return v;
    } catch (e) {
      this.put('lastError', { t: Date.now(), e: 'normal moves: ' + (e.message || e) });
      return saved ? saved.v : START_NORM.length ? START_NORM.map(p => p * PIP) : null;
    }
  }
  // move of the candle that starts at `start`, from the main feed, or from the backup if the main one is down
  async candle(start) {
    const sq = swissquote(this.env).catch(e => ({ e: String(e.message || e) }));
    let main = null, why = '', asleep = false;
    try {
      const [m, tk] = await deriv(this.env, [qCandles(4, this.size), qTick()]), c = toCandles(m), a = c.find(x => x.t === start), b = c.find(x => x.t === start - this.size);
      const tt = tk.history && tk.history.times ? tk.history.times.at(-1) * 1000 : 0;
      if (a && b && Date.now() - tt < 120000) main = { close: a.c, move: a.c - b.c, src: 'Deriv' }; else { asleep = !!tt && Date.now() - tt >= 120000; why = asleep ? 'no new prices, market closed?' : 'candle missing'; }
    } catch (e) { why = String(e.message || e); }
    const s = main ? await Promise.race([sq, new Promise(f => setTimeout(() => f(null), 50))]) : await sq;
    const old = this.get('sq'); let back = null;
    if (s && s.p && Date.now() - s.t < 120000 && old && old.at === start) back = { close: s.p, move: s.p - old.p, src: 'Swissquote' };
    this.put('feed', { t: Date.now(), main: main ? 'OK' : why, back: s ? (s.p ? 'OK' : s.e) : (this.get('feed') || {}).back || 'OK' });
    return { got: main || back, asleep, sqp: s && s.p && Date.now() - s.t < 120000 ? s.p : null, sq };
  }
  async priceAt(ms) {
    const sec = Math.floor(ms / 1000);
    try { const [m] = await deriv(this.env, [qTick(sec)], 3500), h = m.history, t = h.times.at(-1); if (t <= sec && sec - t < 120) return +h.prices.at(-1); } catch {}
    if (Date.now() - ms > this.part(20000)) throw new Error('no price for that moment yet');
    return (await swissquote(this.env)).p;
  }
  // run one scoring step; if there is no price, try again every 30 seconds for 2 hours
  async scoring(type, T, at, use) {
    let p; try { p = await this.priceAt(at); } catch (e) {
      if (Date.now() - at > 8 * this.size) this.sql.exec("UPDATE signals SET res='missed' WHERE id=? AND res='open'", T);
      else this.sql.exec('INSERT OR REPLACE INTO tasks(type,ref,at) VALUES(?,?,?)', type, T, Date.now() + this.part(30000));
      throw e;
    }
    await use(p);
  }
  async price() {
    try { const [m] = await deriv(this.env, [qTick()], 3000), h = m.history; if (Date.now() - h.times.at(-1) * 1000 < 120000) return +h.prices.at(-1); } catch {}
    const s = await swissquote(this.env); return s.p;
  }

  // ----- one minute before the close: get ready -----
  async warn(T) {
    if (Date.now() > T) return;
    const start = T - this.size, k = clock(start);
    if (!k.open || k.hour < RULE.firstHour || k.hour > RULE.lastHour) return;
    const { got } = await this.candle(start);
    if (!got) return;
    const j = judge(start, got.move, this.ready() || await this.table());
    if (!j.ok || j.x < RULE.warn) return;
    this.put('warned', T);
    if (this.alertsOn() && this.get('warnOff') !== true) await this.say(`👀 <b>Get ready.</b> ${j.side} may come at ${hhmm(T)}.\nOpen EUR/USD (not OTC), set 15 min, and wait for the signal.`);
  }
  // ----- the candle just closed: signal or not -----
  async close(T) {
    const start = T - this.size, k = clock(start), warned = this.get('warned') === T;
    if (!clock(T).open && !k.open) return;
    const { got, asleep, sqp, sq } = await this.candle(start);
    // remember the backup price at this close, so the backup can measure the next candle alone
    const keep = sqp ?? (await sq).p; if (keep) this.put('sq', { at: T, p: keep });
    if (!got) return asleep ? undefined : this.down(warned);
    const j = judge(start, got.move, this.ready() || await this.table());
    await this.decide(T, j, got, warned);
    if (this.get('downSince')) { this.put('downSince', null); if (this.get('downTold')) { this.put('downTold', false); await this.say('✅ Prices are back. Signals are running again.'); } }
    await this.table();                                                 // once a day: refresh the normal moves
  }
  async decide(T, j, got, warned) {
    this.put('last', { T, move: got.move, x: j.x, n: j.n, close: got.close, src: got.src });
    const tooLate = Date.now() - T > this.part(45000);
    if (!j.ok || j.x < RULE.need || tooLate) { if (warned && this.alertsOn() && this.get('warnOff') !== true) await this.say(tooLate && j.ok && j.x >= RULE.need ? '✖️ No signal: the price came in too late to enter.' : '✖️ No signal. The move faded before the close.'); return; }
    this.sql.exec('INSERT OR IGNORE INTO signals(id,side,move,x,close,res) VALUES(?,?,?,?,?,?)', T, j.side, got.move / PIP, j.x, got.close, 'open');
    this.sql.exec('INSERT OR REPLACE INTO tasks(type,ref,at) VALUES(?,?,?)', 'entry', T, T + this.part(10000));
    if (this.alertsOn()) await this.say(`${j.side === 'LOWER' ? '🔴' : '🟢'} <b>${j.side} now</b>\nEUR/USD (not OTC), 15 minutes\n<b>Enter before ${hhmmss(T + 60000)}</b>, or skip it.\n\nPrice ${got.close.toFixed(5)} after ${got.move > 0 ? '+' : ''}${(got.move / PIP).toFixed(1)} pips (${j.x.toFixed(1)}x normal).\nSkip if the payout is under 86%.`);
  }
  async down(warned) {
    if (!this.get('downSince')) this.put('downSince', Date.now());
    if (warned && this.alertsOn()) await this.say('✖️ No signal: I could not read the price at the close.');
    if (!this.get('downTold') && Date.now() - this.get('downSince') >= 2 * this.size - 5000) { this.put('downTold', true); await this.say('⚠️ I can’t read EUR/USD prices right now, so no signals until they are back. I’ll tell you when they are.'); }
  }
  // ----- score: as if the trade was opened 10 seconds after the close and held for 15 minutes -----
  async entry(T) {
    const at = T + this.part(10000);
    await this.scoring('entry', T, at, p => {
      this.sql.exec('UPDATE signals SET entry=? WHERE id=?', p, T);
      this.sql.exec('INSERT OR REPLACE INTO tasks(type,ref,at) VALUES(?,?,?)', 'exit', T, at + this.size);
    });
  }
  async exit(T) {
    const s = this.sql.exec('SELECT * FROM signals WHERE id=?', T).toArray()[0], at = T + this.part(10000) + this.size;
    if (!s || s.res !== 'open' || !s.entry) return;
    await this.scoring('exit', T, at, async p => {
      const pips = Math.round((p - s.entry) / PIP * (s.side === 'HIGHER' ? 1 : -1) * 10) / 10, res = pips > 0 ? 'right' : pips < 0 ? 'wrong' : 'tie';
      this.sql.exec('UPDATE signals SET exit=?, pips=?, res=? WHERE id=?', p, pips, res, T);
      if (this.alertsOn()) await this.say(`${res === 'right' ? '✅ <b>Right</b>' : res === 'wrong' ? '❌ <b>Wrong</b>' : '➖ <b>Tie</b>, stake back'}: ${s.side} ${s.entry.toFixed(5)} → ${p.toFixed(5)} (${pips > 0 ? '+' : ''}${pips.toFixed(1)} pips)\n${this.line(this.tally(0))}`);
    });
  }
  tally(from, to = 9e15) {
    const o = { right: 0, wrong: 0, tie: 0 };
    for (const r of this.sql.exec("SELECT res, COUNT(*) AS n FROM signals WHERE id>=? AND id<? AND res IN ('right','wrong','tie') GROUP BY res", from, to)) o[r.res] = r.n;
    return o;
  }
  line(o) { const n = o.right + o.wrong; return n ? `Score: ${o.right} right, ${o.wrong} wrong (${Math.round(100 * o.right / n)}%)` : 'Score: no finished signals yet'; }

  // the public page: is it alive, and can it read prices? (live check at most once a minute, nothing private)
  async health() {
    const now = Date.now(), iso = t => t ? new Date(t).toISOString().slice(0, 19) + 'Z' : null;
    let c = this.get('chk');
    if (!c || now - c.t > 60000) {
      this.put('chk', { ...(c || {}), t: now });
      const [main, back] = await Promise.all([
        deriv(this.env, [qTick()]).then(([m]) => ({ price: +m.history.prices.at(-1), at: iso(m.history.times.at(-1) * 1000) }), e => String(e.message || e)),
        swissquote(this.env).then(x => ({ price: +x.p.toFixed(5), at: iso(x.t) }), e => String(e.message || e))]);
      this.put('chk', c = { t: now, main, back });
      if (!this.ready()) await this.table();
      if (!this.sql.exec('SELECT COUNT(*) AS n FROM tasks').one().n) await this.arm();
    }
    const l = this.get('last'), n = this.get('norm'), at = this.sql.exec('SELECT MIN(at) AS a FROM tasks').one().a, e = this.get('tgError');
    return { running: !!at && at > now - 60000, nextCheck: iso(at), mainFeed: c.main, backupFeed: c.back, checkedAt: iso(c.t), history: n ? n.n + ' candles, ' + n.day : 'not read yet', lastCandle: l && { closedAt: iso(l.T), price: l.close, timesNormal: +l.x.toFixed(2), from: l.src }, connected: !!this.get('since'), telegramProblem: !!e && now - e.t < 86400000, lastFeedCheck: this.get('feed'), lastError: this.get('lastError'), address: new URL(goodUrl).host };
  }
  // TEMPORARY: which price sources answer from here?
  async probe() {
    const now = Date.now(); if (now - (this.get('probeAt') || 0) < 15000) return this.get('probe'); this.put('probeAt', now);
    const T = Math.floor(now / 900000) * 900, pg = async (name, url, h = {}) => { const t0 = Date.now(); try { const r = await fetch(url, { signal: AbortSignal.timeout(5000), headers: h }), x = await r.text(), i = x.search(/EUR\/?USD/); return [name, r.status, Date.now() - t0, x.slice(i > 0 ? i - 20 : 0).replace(/\s+/g, ' ').slice(0, 230)]; } catch (e) { return [name, 'x', Date.now() - t0, String(e.message || e)]; } };
    const dv = async (name, url, reqs) => { const t0 = Date.now(); try { const r = await derivOnce(url, reqs, 6000); return [name, 'ok', Date.now() - t0, JSON.stringify(r.map(m => m.history ? [m.history.times.at(-1), m.history.prices.at(-1)] : (m.candles || []).length)).slice(0, 200)]; } catch (e) { return [name, 'x', Date.now() - t0, String(e.message || e).slice(0, 200)]; } };
    const out = await Promise.all([
      pg('swissquote', SWISSQUOTE), pg('fxcm', 'https://rates.fxcm.com/RatesXML'), pg('truefx', 'https://webrates.truefx.com/rates/connect.html?f=csv&c=EUR/USD'),
      pg('yahoo', 'https://query1.finance.yahoo.com/v8/finance/chart/EURUSD=X?interval=1m&range=1d', { 'user-agent': 'Mozilla/5.0' }), pg('kraken', 'https://api.kraken.com/0/public/Ticker?pair=EURUSD'), pg('bitstamp', 'https://www.bitstamp.net/api/v2/ticker/eurusd/'),
      dv('deriv core ticks', DERIV[1], [qTick(), qTick(T), qTick(T - 900)]), dv('deriv core candles', DERIV[1], [qCandles(4, 900000)]), dv('deriv ws ticks', DERIV[0], [qTick(), qTick(T), qTick(T - 900)])]);
    const r = { t: new Date(now).toISOString(), out }; this.put('probe', r); return r;
  }
  // ----- commands -----
  begin() { if (!this.get('since')) { this.sql.exec('DELETE FROM signals'); this.put('since', Date.now()); } }   // the score starts when the owner is connected
  async setup(origin) {
    const token = String(this.env.TELEGRAM_BOT_TOKEN || '').replace(/\s+/g, '').replace(/^bot/i, '');
    if (!token) return { ok: false, error: 'TELEGRAM_BOT_TOKEN is missing' };
    const me = await this.tg('getMe', {});
    if (!me.ok) return { ok: false, error: 'Telegram did not accept the bot token: ' + (me.description || 'no answer') };
    const hook = await this.tg('setWebhook', { url: origin + '/tg', secret_token: await secret('hook', token), allowed_updates: ['message'], drop_pending_updates: false });
    if (!hook.ok) return { ok: false, error: 'webhook: ' + hook.description };
    await this.tg('setMyCommands', { commands: [['score', 'Right, wrong and profit so far'], ['last', 'The last 10 signals'], ['status', 'Is it running? Price and next check'], ['quiet', 'No alerts at night, e.g. /quiet 23 6'], ['warn', 'Get-ready alerts on or off'], ['pause', 'Stop alerts (keeps scoring)'], ['resume', 'Start alerts again'], ['test', 'See an example signal'], ['help', 'How it works']].map(([command, description]) => ({ command, description })) });
    const mine = String(this.env.OWNER_CHAT_ID || '').replace(/\s+/g, '');
    if (/^\d{5,}$/.test(mine) && this.get('owner') !== +mine) this.put('owner', +mine);
    await this.arm();
    const norm = await this.table(true);
    let feed; try { feed = (await this.price()).toFixed(5); } catch (e) { feed = 'no price: ' + (e.message || e); }
    const back = await swissquote(this.env).then(s => s.p.toFixed(5), e => String(e.message || e));
    const live = this.get('norm');
    const told = this.get('owner') ? await this.say('🚀 EUR/USD signal bot is installed and running. /help') : null;
    if (told && told.ok) this.begin();
    return { ok: true, price: feed, backup: back, normalMoves: live ? live.n + ' candles read' : norm ? 'starter table' : 'none', owner: !!this.get('owner'), messageSent: !!(told && told.ok) };
  }
  async update(u) {
    const m = u.message; if (!m || !m.text) return;
    const chat = m.chat.id, owner = this.get('owner'), [cmd, ...a] = m.text.trim().toLowerCase().split(/\s+/), c = cmd.replace(/@.*/, '');
    if (!owner) {
      if (c !== '/start' || m.chat.type !== 'private') return;
      this.put('owner', chat); this.begin(); await this.arm();
      return this.say(`✅ <b>Connected.</b> I’m watching EUR/USD now.\n\n${HELP}`);
    }
    if (chat !== owner) return this.tg('sendMessage', { chat_id: chat, text: 'This is a private bot.' });
    await this.arm();
    if (c === '/start') this.begin();
    if (c === '/start') return this.say(`✅ <b>Connected.</b> I’m watching EUR/USD now.\n\n${HELP}`);
    if (c === '/help') return this.say(HELP);
    if (c === '/pause') { this.put('paused', true); return this.say('⏸ Alerts are off. I keep scoring in the background. /resume to turn them on.'); }
    if (c === '/resume') { this.put('paused', false); return this.say('▶️ Alerts are on.'); }
    if (c === '/warn') { const off = a[0] === 'off' ? true : a[0] === 'on' ? false : !this.get('warnOff'); this.put('warnOff', off); return this.say(off ? 'Get-ready alerts are off. You will only get the signals.' : 'Get-ready alerts are on.'); }
    if (c === '/quiet') {
      if (a[0] === 'off') { this.put('quiet', null); return this.say('Quiet hours are off.'); }
      const f = parseInt(a[0]), t = parseInt(a[1]);
      if (!(f >= 0 && f < 24 && t >= 0 && t < 24) || f === t) return this.say('Send the two hours, for example <code>/quiet 23 6</code> for no alerts from 23:00 to 06:00. <code>/quiet off</code> to cancel.');
      this.put('quiet', [f, t]); return this.say(`🌙 No alerts from ${String(f).padStart(2, '0')}:00 to ${String(t).padStart(2, '0')}:00. I still keep score.`);
    }
    if (c === '/payout') { const v = parseInt(a[0]); if (!(v >= 30 && v <= 100)) return this.say('Send the payout you usually see, for example <code>/payout 89</code>'); this.put('payout', v); return this.score(); }
    if (c === '/stake') { const v = parseFloat(a[0]); if (!(v > 0 && v <= 100000)) return this.say('Send your stake, for example <code>/stake 10</code>'); this.put('stake', v); return this.score(); }
    if (c === '/score') return this.score();
    if (c === '/last') {
      const r = this.sql.exec('SELECT * FROM signals ORDER BY id DESC LIMIT 10').toArray();
      return this.say(r.length ? '<b>Last signals</b>\n' + r.map(s => `${s.res === 'right' ? '✅' : s.res === 'wrong' ? '❌' : s.res === 'tie' ? '➖' : s.res === 'open' ? '⏳' : '▫️'} ${dMon(s.id)} ${hhmm(s.id)} ${s.side}${s.pips != null ? ` ${s.pips > 0 ? '+' : ''}${s.pips.toFixed(1)} pips` : ''}`).join('\n') : 'No signals yet.');
    }
    if (c === '/test') return this.say(`🔴 <b>LOWER now</b>  (TEST, don’t trade this)\nEUR/USD (not OTC), 15 minutes\n<b>Enter before ${hhmmss(Date.now() + 60000)}</b>, or skip it.\n\nPrice 1.06000 after +8.4 pips (2.1x normal).\nSkip if the payout is under 86%.`);
    if (c === '/status') return this.status();
    if (c === '/raw') return this.say('<code>' + JSON.stringify({ feed: this.get('feed'), last: this.get('last'), norm: (this.get('norm') || {}).day, err: this.get('lastError'), tg: this.get('tgError'), tasks: this.sql.exec('SELECT type, at FROM tasks ORDER BY at').toArray().map(t => t.type + ' ' + hhmmss(t.at)) }, null, 1).replace(/[<&]/g, '') + '</code>');
    return this.say('I don’t know that one. /help shows what I can do.');
  }
  score() {
    const all = this.tally(0), now = Date.now(), d0 = Math.floor((now + 4 * 3600000) / 86400000) * 86400000 - 4 * 3600000, today = this.tally(d0), month = this.tally(now - 30 * 86400000), pay = this.get('payout') || 89, stake = this.get('stake') || 10, n = all.right + all.wrong, need = 100 / (1 + pay / 100);
    const money = o => { const v = o.right * stake * pay / 100 - o.wrong * stake; return (v < 0 ? '-$' : '+$') + Math.abs(v).toFixed(2); };
    if (!n && !all.tie) return this.say('📊 No finished signals yet. Expect about 4 or 5 a day.');
    const f = o => `${o.right} right, ${o.wrong} wrong${o.tie ? `, ${o.tie} tie` : ''}${o.right + o.wrong ? ` (${(100 * o.right / (o.right + o.wrong)).toFixed(0)}%)` : ''}`;
    return this.say(`📊 <b>Score since ${dMon(this.get('since') || now)}</b>\nAll: ${f(all)}\nLast 30 days: ${f(month)}\nToday: ${f(today)}\n\nAt $${stake} a trade and ${pay}% payout: <b>${money(all)}</b>\nBreak-even is ${need.toFixed(1)}%.${n < 100 ? '\n\nUnder 100 signals, luck still decides a lot. My test over 5,000 trades gave about 55%.' : ''}`);
  }
  async status() {
    let p = 'no price'; try { p = (await this.price()).toFixed(5); } catch {}
    const now = Date.now(), k = clock(now), T = (Math.floor(now / this.size) + 1) * this.size, norm = await this.table(), n = norm && norm[k.hour], f = this.get('feed') || {}, l = this.get('last'), q = this.get('quiet');
    const hours = k.open && k.hour >= RULE.firstHour && k.hour <= RULE.lastHour;
    return this.say(`${!k.open ? '😴 Market closed for the weekend' : /market closed/.test(f.main || '') ? '😴 EUR/USD is not moving, probably a holiday' : this.get('downSince') ? '⚠️ Can’t read the candles' : hours ? '🟢 Running' : '😴 Resting hours (signals run from about 5am to 1am)'}\nEUR/USD ${p}\nMain feed: ${f.main || 'not used yet'}. Backup: ${f.back || 'not used yet'}\n${n ? `Normal move this hour: ${(n / PIP).toFixed(1)} pips, so a signal needs ${(2 * n / PIP).toFixed(1)}\n` : ''}${l ? `Last candle (${hhmm(l.T)}): ${l.move > 0 ? '+' : ''}${(l.move / PIP).toFixed(1)} pips, ${l.x.toFixed(1)}x normal\n` : ''}Next check: ${hhmm(T)}\nAlerts: ${this.get('paused') ? 'off (/resume)' : 'on'}${q ? `, quiet ${q[0]}:00 to ${q[1]}:00` : ''}${this.get('warnOff') ? ', no get-ready alerts' : ''}`);
  }
}

const HELP = `<b>How it works</b>
• I watch the 15-minute candles on EUR/USD.
• When one moves at least twice the normal size for that hour, I send the opposite side: HIGHER or LOWER.
• You open a 15-minute trade on normal EUR/USD (not OTC), within 1 minute.
• After 15 minutes I tell you if it was right.

👀 About 1 minute before, I warn you if a signal looks likely. Not every warning becomes a signal.

Expect about 55% right over time, not 80%. Skip a trade when the payout is under 86%.

/score  /last  /status
/quiet 23 6  no alerts at night
/pause  /resume  /test

I only send messages. I never place trades. Not financial advice.`;

async function secret(kind, token) {
  const h = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(kind + ':' + token));
  return [...new Uint8Array(h)].map(b => b.toString(16).padStart(2, '0')).join('').slice(0, 48);
}
const brain = env => env.BRAIN.get(env.BRAIN.idFromName('main'), { locationHint: 'weur' });

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url), token = String(env.TELEGRAM_BOT_TOKEN || '').replace(/\s+/g, '').replace(/^bot/i, '');
    if (url.pathname === '/tg' && req.method === 'POST') {
      if (!token || req.headers.get('x-telegram-bot-api-secret-token') !== await secret('hook', token)) return new Response('no', { status: 403 });
      const u = await req.json().catch(() => null);
      if (u) ctx.waitUntil(brain(env).update(u).catch(e => console.log('update failed', e && e.message)));
      return new Response('ok');
    }
    if (url.pathname === '/setup') {
      if (!token) return Response.json({ ok: false, error: 'TELEGRAM_BOT_TOKEN is not set yet' }, { status: 503 });
      if (req.headers.get('x-pass') !== await secret('setup', token)) return Response.json({ ok: false, error: 'wrong pass' }, { status: 403 });
      try { return Response.json(await brain(env).setup(url.origin)); } catch (e) { return Response.json({ ok: false, error: String(e.message || e) }, { status: 500 }); }
    }
    if (url.pathname === '/probe') return new Response(JSON.stringify(await brain(env).probe(), null, 1));
    try { return Response.json({ bot: 'EUR/USD 15-minute signals', ...(await brain(env).health()) }, { headers: { 'cache-control': 'no-store' } }); } catch (e) { return Response.json({ running: false, error: String(e.message || e) }, { status: 500 }); }
  },
  // safety net: if the schedule ever stops, this starts it again
  async scheduled(ev, env, ctx) { ctx.waitUntil(brain(env).arm()); },
};
