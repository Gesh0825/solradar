// EUR/USD 15-minute signal bot (Cloudflare Worker + Telegram)
// Rule: when a 15-minute candle moves at least 2x the normal size for that hour, bet against it for 15 minutes.
// It only sends messages and keeps score. It never trades and never touches a broker account.
import { DurableObject } from 'cloudflare:workers';
import { SEED } from './seed.js';

const PIP = 0.0001, FRESH = 120000;                                   // a price older than 2 minutes means the market is asleep
export const RULE = { need: 2.0, warn: 1.7, firstHour: 3, lastHour: 22, days: 60, minDays: 20 };
// three independent live prices, no login needed
const SWISSQUOTE = 'https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/EUR/USD';
const TRUEFX = 'https://webrates.truefx.com/rates/connect.html?f=csv&c=EUR/USD';
const DERIV = ['https://api-core.deriv.com/options/v1/ws/public', 'https://api.derivws.com/trading/v1/options/ws/public'];
const NAME = { S: 'Swissquote', F: 'TrueFX', D: 'Deriv' };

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
// rows: [{day, hour, ss: sum of squared moves in pips, n: how many}], oldest day first, finished days only. Returns the normal move for each hour.
export function normals(rows) {
  const by = Array.from({ length: 24 }, () => []);
  for (const r of rows) by[r.hour].push(r.ss / r.n);
  return by.map(m => { const d = m.slice(-RULE.days); return d.length < RULE.minDays ? null : Math.sqrt(d.reduce((a, x) => a + x, 0) / d.length) * PIP; });
}
export const seedRows = () => Object.entries(SEED).flatMap(([d, row]) => row.flatMap((v, hour) => v ? [{ day: `20${d.slice(0, 2)}-${d.slice(2, 4)}-${d.slice(4)}`, hour, ss: Array.isArray(v) ? v[0] : v, n: Array.isArray(v) ? v[1] : 4 }] : []));
// one finished (or almost finished) candle: how big was the move, and is it a signal?
export function judge(start, move, norm) {
  const k = clock(start), n = norm && norm[k.hour];
  if (!k.open || !n) return { ok: false, x: 0, hour: k.hour, n: n || 0 };
  return { ok: k.hour >= RULE.firstHour && k.hour <= RULE.lastHour, x: Math.abs(move) / n, hour: k.hour, n, side: move > 0 ? 'LOWER' : 'HIGHER' };
}

// ---------- prices ----------
export const median = a => { const s = [...a].sort((x, y) => x - y), n = s.length; return n % 2 ? s[(n - 1) / 2] : (s[n / 2 - 1] + s[n / 2]) / 2; };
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
async function deriv(env, reqs, ms) {
  const urls = env.DERIV_URL ? [env.DERIV_URL] : [goodUrl, ...DERIV.filter(u => u !== goodUrl)];
  const errs = [];
  for (const u of urls) { try { const r = await derivOnce(u, reqs, ms); goodUrl = u; return r; } catch (e) { errs.push(new URL(u).host + ': ' + (e.message || e)); } }
  throw new Error(errs.join(' | '));
}
// the last price at or before each moment ('latest' = now)
async function derivTicks(env, when, ms = 2500) {
  const r = await deriv(env, when.map(w => ({ ticks_history: 'frxEURUSD', adjust_start_time: 1, count: 1, end: w === 'latest' ? w : String(Math.floor(w / 1000)), style: 'ticks' })), ms);
  return r.map(m => ({ p: +m.history.prices.at(-1), t: m.history.times.at(-1) * 1000 }));
}
const sane = (q, who) => { if (!(q.p > 0.5 && q.p < 2.5 && q.t > 0)) throw new Error(who + ' sent an odd price'); return q; };
async function swissquote(env) {
  const r = await fetch(env.SQ_URL || SWISSQUOTE, { signal: AbortSignal.timeout(3000), headers: { 'cache-control': 'no-cache' } });
  if (!r.ok) throw new Error('Swissquote answered ' + r.status);
  const all = (await r.json()).filter(x => x.spreadProfilePrices && x.spreadProfilePrices.length).sort((a, b) => b.ts - a.ts);
  if (!all.length) throw new Error('Swissquote sent no price');
  const q = [...all[0].spreadProfilePrices].sort((a, b) => (a.ask - a.bid) - (b.ask - b.bid))[0];
  return sane({ p: (q.bid + q.ask) / 2, t: all[0].ts }, 'Swissquote');
}
async function truefx(env) {
  const r = await fetch(env.TFX_URL || TRUEFX, { signal: AbortSignal.timeout(3000), headers: { 'cache-control': 'no-cache' } });
  if (!r.ok) throw new Error('TrueFX answered ' + r.status);
  const f = (await r.text()).trim().split(/[\r\n]+/)[0].split(',');       // EUR/USD,time,1.05,935,1.05,937,...
  if (f[0] !== 'EUR/USD') throw new Error('TrueFX sent no price');
  return sane({ p: (+(f[2] + f[3]) + +(f[4] + f[5])) / 2, t: +f[1] }, 'TrueFX');
}
const err = e => ({ e: String(e && e.message || e) });

// ---------- the always-on part ----------
export class Brain extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.size = +(env.CANDLE_MS || 900000);
    ctx.blockConcurrencyWhile(async () => {
      this.sql.exec('CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)');
      this.sql.exec('CREATE TABLE IF NOT EXISTS tasks(type TEXT, ref INTEGER, at INTEGER, PRIMARY KEY(type, ref))');
      this.sql.exec('CREATE TABLE IF NOT EXISTS moves(day TEXT, hour INTEGER, ss REAL, n INTEGER, PRIMARY KEY(day, hour))');
      if (!this.sql.exec('SELECT COUNT(*) AS n FROM moves').one().n) for (const r of seedRows()) this.sql.exec('INSERT INTO moves(day,hour,ss,n) VALUES(?,?,?,?)', r.day, r.hour, r.ss, r.n);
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

  // ----- how big is a normal move? worked out once a day from the finished days -----
  table() {
    if (this.env.TEST_NORM) return Array(24).fill(+this.env.TEST_NORM);
    const today = clock(Date.now()).day, saved = this.get('norm');
    if (saved && saved.day === today && saved.days) return saved.v;
    const rows = this.sql.exec('SELECT day, hour, ss, n FROM moves WHERE day<? ORDER BY day', today).toArray(), v = normals(rows);
    this.put('norm', { day: today, v, days: new Set(rows.map(r => r.day)).size, upTo: rows.length ? rows.at(-1).day : null });
    this.sql.exec('DELETE FROM moves WHERE day<?', new Date(Date.now() - 200 * 86400000).toISOString().slice(0, 10));
    return v;
  }
  learn(start, move) {
    const k = clock(start);
    if (k.open) this.sql.exec('INSERT INTO moves(day,hour,ss,n) VALUES(?,?,?,1) ON CONFLICT(day,hour) DO UPDATE SET ss=ss+excluded.ss, n=n+1', k.day, k.hour, (move / PIP) ** 2);
  }
  // ----- the move since `start`, measured by up to three sources. The middle one counts, so one bad price can't make a signal -----
  // `end` is the close of the candle; without it this is the move so far
  async look(start, end) {
    const t0 = Date.now(), old = this.get('smp') || {}, had = old.at === start ? old : {};
    const [s, f, d] = await Promise.all([swissquote(this.env), truefx(this.env), Promise.race([derivTicks(this.env, end ? ['latest', end, start] : ['latest', start]), late(1800, 'Deriv')])].map(p => p.catch(err)));
    const now = Date.now(), fresh = q => !!q && !q.e && now - q.t < FRESH, dNow = Array.isArray(d) ? d[0] : d, px = {}, mv = {};
    let slip = 0;                                                       // if the check itself ran late, take off what the price did since the close
    if (fresh(dNow)) {
      const b = d.at(-1), c = end ? d[1] : dNow; px.D = c.p;
      if (start - b.t < FRESH && (!end || end - c.t < FRESH)) mv.D = c.p - b.p;
      if (end && t0 - end > 5000) slip = dNow.p - c.p;
    }
    if (fresh(s)) { px.S = s.p - slip; if (had.S) mv.S = px.S - had.S; }
    if (fresh(f)) { px.F = f.p - slip; if (had.F) mv.F = px.F - had.F; }
    const note = q => q.e || (fresh(q) ? 'OK' : 'no new price since ' + hhmm(q.t)), said = [s, f, dNow].filter(q => !q.e), asleep = !Object.keys(px).length && said.length > 0;
    this.put('feed', { t: now, S: note(s), F: note(f), D: note(dNow), asleep });
    return { got: Object.keys(mv).length ? { move: median(Object.values(mv)), close: median(Object.values(px)), src: Object.keys(mv).map(k => NAME[k]).join(', ') } : null, any: Object.keys(px).length > 0, asleep, smp: { at: end, S: px.S, F: px.F } };
  }
  // price at one moment, by source: live when the moment is now, from Deriv's history when it has passed
  async priceAt(ms) {
    const out = {}, live = Date.now() - ms < 8000, put = (k, ref) => q => { if (Math.abs(ref - q.t) < FRESH) out[k] = q.p; };
    await Promise.allSettled([live && swissquote(this.env).then(put('S', Date.now())), live && truefx(this.env).then(put('F', Date.now())), derivTicks(this.env, [ms]).then(([q]) => put('D', ms)(q))]);
    if (!Object.keys(out).length) throw new Error('no price for that moment');
    return out;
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
    const q = (await Promise.all([swissquote(this.env), truefx(this.env)].map(p => p.catch(err)))).filter(x => !x.e && Date.now() - x.t < FRESH).map(x => x.p);
    if (q.length) return median(q);
    const [d] = await derivTicks(this.env, ['latest']); return d.p;
  }

  // ----- one minute before the close: get ready -----
  async warn(T) {
    if (Date.now() > T) return;
    const start = T - this.size, k = clock(start);
    if (!k.open || k.hour < RULE.firstHour || k.hour > RULE.lastHour) return;
    const { got } = await this.look(start);
    if (!got) return;
    const j = judge(start, got.move, this.table());
    if (!j.ok || j.x < RULE.warn) return;
    this.put('warned', T);
    if (this.alertsOn() && this.get('warnOff') !== true) await this.say(`👀 <b>Get ready.</b> ${j.side} may come at ${hhmm(T)}.\nOpen EUR/USD (not OTC), set 15 min, and wait for the signal.`);
  }
  // ----- the candle just closed: signal or not -----
  async close(T) {
    const start = T - this.size, k = clock(start), warned = this.get('warned') === T;
    if (!clock(T).open && !k.open) return;
    const { got, any, asleep, smp } = await this.look(start, T);
    this.put('smp', smp);                                                // the next candle is measured from these prices
    if (!any) return asleep ? undefined : this.down(warned);
    if (got) { await this.decide(T, judge(start, got.move, this.table()), got, warned); this.learn(start, got.move); }
    else if (warned && this.alertsOn()) await this.say('✖️ No signal: I could not measure this candle.');
    if (this.get('downSince')) { this.put('downSince', null); if (this.get('downTold')) { this.put('downTold', false); await this.say('✅ Prices are back. Signals are running again.'); } }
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
      this.put('e' + T, p);
      this.sql.exec('UPDATE signals SET entry=? WHERE id=?', median(Object.values(p)), T);
      this.sql.exec('INSERT OR REPLACE INTO tasks(type,ref,at) VALUES(?,?,?)', 'exit', T, at + this.size);
    });
  }
  async exit(T) {
    const s = this.sql.exec('SELECT * FROM signals WHERE id=?', T).toArray()[0], at = T + this.part(10000) + this.size;
    if (!s || s.res !== 'open' || !s.entry) return;
    await this.scoring('exit', T, at, async q => {
      const was = this.get('e' + T) || {}, same = Object.keys(q).filter(k => was[k]);      // compare each source with itself
      const p = s.entry + (same.length ? median(same.map(k => q[k] - was[k])) : median(Object.values(q)) - s.entry);
      this.sql.exec('DELETE FROM kv WHERE k=?', 'e' + T);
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
    if (!c || now - c.t > 60000 || !c.prices) {
      this.put('chk', { ...(c || {}), t: now });
      const show = q => q.e || q.p.toFixed(5) + ' at ' + iso(q.t), [S, F, D] = await Promise.all([swissquote(this.env), truefx(this.env), derivTicks(this.env, ['latest']).then(d => d[0])].map(p => p.catch(err)));
      this.put('chk', c = { t: now, prices: { Swissquote: show(S), TrueFX: show(F), Deriv: show(D) } });
      this.table();
      if (!this.sql.exec('SELECT COUNT(*) AS n FROM tasks').one().n) await this.arm();
    }
    const l = this.get('last'), n = this.get('norm'), at = this.sql.exec('SELECT MIN(at) AS a FROM tasks').one().a, e = this.get('tgError'), x = this.get('lastError'), day = t => !!t && now - t < 86400000;
    return { running: !!at && at > now - 60000, nextCheck: iso(at), prices: c.prices, checkedAt: iso(c.t), normalMoves: n && n.days ? `${n.days} days, up to ${n.upTo}` : 'not worked out yet', lastCandle: l && { closedAt: iso(l.T), price: +l.close.toFixed(5), timesNormal: +l.x.toFixed(2), from: l.src }, connected: !!this.get('since'), telegramProblem: day(e && e.t), lastError: day(x && x.t) ? iso(x.t) + ' ' + x.e : null };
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
    this.table();
    let price; try { price = (await this.price()).toFixed(5); } catch (e) { price = 'no price: ' + (e.message || e); }
    const told = this.get('owner') ? await this.say('🚀 EUR/USD signal bot is installed and running. /help') : null;
    if (told && told.ok) this.begin();
    return { ok: true, price, normalMovesFrom: this.get('norm') ? this.get('norm').days + ' days' : 'test', owner: !!this.get('owner'), messageSent: !!(told && told.ok) };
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
    if (c === '/raw') return this.say('<code>' + JSON.stringify({ feed: this.get('feed'), last: this.get('last'), norm: { ...(this.get('norm') || {}), v: undefined }, err: this.get('lastError'), tg: this.get('tgError'), tasks: this.sql.exec('SELECT type, at FROM tasks ORDER BY at').toArray().map(t => t.type + ' ' + hhmmss(t.at)) }, null, 1).replace(/[<&]/g, '') + '</code>');
    return this.say('I don’t know that one. /help shows what I can do.');
  }
  score() {
    const all = this.tally(0), now = Date.now(), d0 = Math.floor((now + 4 * 3600000) / 86400000) * 86400000 - 4 * 3600000, today = this.tally(d0), month = this.tally(now - 30 * 86400000), pay = this.get('payout') || 89, stake = this.get('stake') || 10, n = all.right + all.wrong, need = 100 / (1 + pay / 100);
    const money = o => { const v = o.right * stake * pay / 100 - o.wrong * stake; return (v < 0 ? '-$' : '+$') + Math.abs(v).toFixed(2); };
    if (!n && !all.tie) return this.say('📊 No finished signals yet. Expect about 3 or 4 a day.');
    const f = o => `${o.right} right, ${o.wrong} wrong${o.tie ? `, ${o.tie} tie` : ''}${o.right + o.wrong ? ` (${(100 * o.right / (o.right + o.wrong)).toFixed(0)}%)` : ''}`;
    return this.say(`📊 <b>Score since ${dMon(this.get('since') || now)}</b>\nAll: ${f(all)}\nLast 30 days: ${f(month)}\nToday: ${f(today)}\n\nAt $${stake} a trade and ${pay}% payout: <b>${money(all)}</b>\nBreak-even is ${need.toFixed(1)}%.${n < 100 ? '\n\nUnder 100 signals, luck still decides a lot. My test over 5,000 trades gave about 55%.' : ''}`);
  }
  async status() {
    let p = 'no price'; try { p = (await this.price()).toFixed(5); } catch {}
    const now = Date.now(), k = clock(now), T = (Math.floor(now / this.size) + 1) * this.size, norm = this.table(), n = norm && norm[k.hour], f = this.get('feed') || {}, bad = Object.keys(NAME).filter(x => f[x] && f[x] !== 'OK').map(x => NAME[x]), l = this.get('last'), q = this.get('quiet');
    const hours = k.open && k.hour >= RULE.firstHour && k.hour <= RULE.lastHour;
    return this.say(`${!k.open ? '😴 Market closed for the weekend' : f.asleep ? '😴 EUR/USD is not moving, probably a holiday' : this.get('downSince') ? '⚠️ Can’t read the candles' : hours ? '🟢 Running' : '😴 Resting hours (signals run from about 5am to 1am)'}\nEUR/USD ${p}\n${f.asleep ? '' : `Price feeds: ${f.t ? `${3 - bad.length} of 3 working${bad.length ? ` (not ${bad.join(', ')})` : ''}` : 'first check is coming'}\n`}${n ? `Normal move this hour: ${(n / PIP).toFixed(1)} pips, so a signal needs ${(2 * n / PIP).toFixed(1)}\n` : ''}${l ? `Last candle (${hhmm(l.T)}): ${l.move > 0 ? '+' : ''}${(l.move / PIP).toFixed(1)} pips, ${l.x.toFixed(1)}x normal\n` : ''}Next check: ${hhmm(T)}\nAlerts: ${this.get('paused') ? 'off (/resume)' : 'on'}${q ? `, quiet ${q[0]}:00 to ${q[1]}:00` : ''}${this.get('warnOff') ? ', no get-ready alerts' : ''}`);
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
    try { return Response.json({ bot: 'EUR/USD 15-minute signals', ...(await brain(env).health()) }, { headers: { 'cache-control': 'no-store' } }); } catch (e) { return Response.json({ running: false, error: String(e.message || e) }, { status: 500 }); }
  },
  // safety net: if the schedule ever stops, this starts it again
  async scheduled(ev, env, ctx) { ctx.waitUntil(brain(env).arm()); },
};
