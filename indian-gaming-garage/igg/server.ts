import http from 'node:http';
import { readFileSync } from 'node:fs';
import { randomBytes, randomInt, createHash } from 'node:crypto';
import { WebSocketServer, WebSocket } from 'ws';
import pg from 'pg';
import { CH1, SPOTS, CHAPTERS, TITLES } from './missions.ts';

const db = new pg.Pool({ connectionString: process.env.DATABASE_URL });
await db.query(`
CREATE TABLE IF NOT EXISTS users(id SERIAL PRIMARY KEY, name TEXT UNIQUE NOT NULL, pass TEXT NOT NULL,
  money INT NOT NULL DEFAULT 500 CHECK(money>=0), reputation INT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user_id INT REFERENCES users, expires TIMESTAMPTZ NOT NULL);
CREATE TABLE IF NOT EXISTS missions(user_id INT PRIMARY KEY REFERENCES users, step INT NOT NULL DEFAULT 0, mistakes INT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS transactions(id SERIAL PRIMARY KEY, user_id INT REFERENCES users, kind TEXT, amount INT, UNIQUE(user_id,kind));`);

await db.query(`CREATE TABLE IF NOT EXISTS campaign(user_id INT PRIMARY KEY REFERENCES users, mission INT NOT NULL DEFAULT 1,
  step INT NOT NULL DEFAULT 0, mistakes INT NOT NULL DEFAULT 0, xp INT NOT NULL DEFAULT 0, earned INT NOT NULL DEFAULT 0)`);
const sha = (s: string) => createHash('sha256').update(s).digest('hex');
type P = WebSocket & { uid?: number; name?: string; room?: string; x: number; z: number; y: number; r: number; t: number; hits: number[] };
const rooms = new Map<string, Set<P>>();
const attempts = new Map<string, number>();
setInterval(() => attempts.clear(), 60000);

const send = (w: WebSocket, m: object) => w.readyState === 1 && w.send(JSON.stringify(m));
const cast = (code: string, m: object) => rooms.get(code)?.forEach(p => send(p, m));
const roster = (code: string) => cast(code, { type: 'roster', code, players: [...rooms.get(code) ?? []].map(p => ({ id: p.uid, name: p.name, x: p.x, y: p.y, z: p.z, r: p.r })) });
function leave(p: P) {
  const set = p.room ? rooms.get(p.room) : undefined;
  if (!set) return;
  set.delete(p);
  set.size ? roster(p.room!) : rooms.delete(p.room!);
  p.room = undefined;
}
async function row(uid: number) {
  await db.query('INSERT INTO campaign(user_id) VALUES($1) ON CONFLICT DO NOTHING', [uid]);
  return (await db.query('SELECT c.*,u.money,u.reputation FROM campaign c JOIN users u ON u.id=user_id WHERE id=$1', [uid])).rows[0];
}
async function state(p: P) {
  const c = await row(p.uid!), m = CH1[c.mission - 1], s = m?.steps[c.step];
  send(p, { type: 'state', money: c.money, reputation: c.reputation, xp: c.xp, earned: c.earned, mission: c.mission, lives: 3 - c.mistakes,
    task: s ? { say: m.say, pay: m.pay, xp: m.xp, q: s.q, o: s.o, cost: s.cost, spot: SPOTS[s.at], seq: Array.isArray(s.a) } : null });
}

async function handle(p: P, m: any, ip: string, wss: WebSocketServer) {
  if (m.type === 'guest' || m.type === 'resume') {
    const n = (attempts.get(ip) ?? 0) + 1; attempts.set(ip, n);
    if (n > 20) throw new Error('Too many attempts. Wait a minute.');
    let user: any, token = String(m.token ?? '');
    if (m.type === 'resume') {
      user = (await db.query(`UPDATE sessions s SET expires=now()+interval '90 days' FROM users u WHERE u.id=s.user_id AND token=$1 AND expires>now() RETURNING u.id,u.name`, [sha(token)])).rows[0];
      if (!user) return send(p, { type: 'expired' });
    } else {
      user = (await db.query(`WITH u AS (INSERT INTO users(name,pass) VALUES($1,'-') RETURNING id,name),
        x AS (INSERT INTO missions(user_id) SELECT id FROM u) SELECT * FROM u`, ['Guest_' + randomBytes(4).toString('hex')])).rows[0];
      token = randomBytes(32).toString('hex');
      await db.query(`INSERT INTO sessions VALUES($1,$2,now()+interval '90 days')`, [sha(token), user.id]);
    }
    for (const o of wss.clients as Set<P>) if (o !== p && o.uid === user.id) { send(o, { type: 'replaced' }); leave(o); o.uid = undefined; o.close(); }
    p.uid = user.id; p.name = user.name;
    send(p, { type: 'auth', token, id: user.id, name: user.name });
    send(p, { type: 'catalog', chapters: CHAPTERS, titles: TITLES, playable: CH1.length });
    return state(p);
  }
  if (!p.uid) throw new Error('Still connecting. Try again.');
  if (m.type === 'create' || m.type === 'join') {
    const code = m.type === 'create' ? randomBytes(4).toString('hex').toUpperCase() : String(m.code ?? '').toUpperCase();
    if (m.type === 'join' && !rooms.has(code)) throw new Error('No room has that code.');
    if (rooms.get(code)?.size! >= 8) throw new Error('That room is full (8 players).');
    leave(p);
    if (!rooms.has(code)) rooms.set(code, new Set());
    Object.assign(p, { room: code, x: randomInt(-3, 4), z: 3, y: 0, r: 0, t: Date.now() });
    rooms.get(code)!.add(p);
    return roster(code);
  }
  if (!p.room) throw new Error('Join a room first.');
  if (m.type === 'move') {
    const { x, y, z, r } = m, now = Date.now();
    if (![x, y, z, r].every(Number.isFinite)) return;
    const max = 9 * Math.min((now - p.t) / 1000, 1) + 0.5;
    if (Math.hypot(x - p.x, z - p.z) > max || Math.abs(x) > 28 || z < -9 || z > 30 || y < 0 || y > 3)
      return send(p, { type: 'snap', x: p.x, z: p.z });
    Object.assign(p, { x, y, z, r, t: now });
    return cast(p.room, { type: 'move', id: p.uid, x, y, z, r });
  }
  if (m.type === 'chat') {
    const now = Date.now();
    p.hits = p.hits.filter(t => now - t < 5000);
    const text = String(m.text ?? '').trim().slice(0, 140);
    if (!text) return;
    if (p.hits.push(now) > 5) throw new Error('Slow down a little.');
    return cast(p.room, { type: 'chat', name: p.name, text });
  }
  if (m.type === 'answer') {
    const c = await row(p.uid), mi = CH1[c.mission - 1], s = mi?.steps[c.step];
    if (!s) return;
    const [x, z] = SPOTS[s.at];
    if (Math.hypot(p.x - x, p.z - z) > 2) throw new Error('Walk to the yellow ring first.');
    if (s.a !== undefined && JSON.stringify(m.choice) !== JSON.stringify(s.a)) {
      const lost = c.mistakes >= 2;
      await db.query('UPDATE campaign SET mistakes=$2, step=$3 WHERE user_id=$1', [p.uid, lost ? 0 : c.mistakes + 1, lost ? 0 : c.step]);
      await state(p);
      throw new Error(lost ? 'Mission failed. Try it again from the start.' : 'That is not right.');
    }
    const order = s.orders && c.earned < s.orders ? 500 : 0;
    const more = order && c.earned + order < s.orders!;
    const done = !more && c.step === mi.steps.length - 1;
    const pay = order + (done ? mi.pay : 0), cost = s.cost ?? 0;
    const r = await db.query(`WITH c AS (UPDATE campaign SET mission=$4, step=$5, mistakes=$6, xp=xp+$7, earned=earned+$8
        WHERE user_id=$1 AND mission=$2 AND step=$3 AND earned=$11 AND (SELECT money FROM users WHERE id=$1)>=$9 RETURNING user_id)
      UPDATE users SET money=money+$8-$9, reputation=reputation+$10 FROM c WHERE id=user_id RETURNING id`,
      [p.uid, c.mission, c.step, done ? c.mission + 1 : c.mission, done ? 0 : more ? c.step : c.step + 1, done ? 0 : c.mistakes,
       done ? mi.xp : 0, pay, cost, done ? 10 : 0, c.earned]);
    if (!r.rowCount) throw new Error(cost > c.money ? 'Not enough money.' : 'Try again.');
    if (done) send(p, { type: 'paid', amount: mi.pay, xp: mi.xp, mission: c.mission });
    return state(p);
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') return res.end('ok');
  res.setHeader('content-type', 'text/html; charset=utf-8');
  res.end(readFileSync(new URL('./public/index.html', import.meta.url)));
});
const wss = new WebSocketServer({ server, maxPayload: 2048 });
wss.on('connection', (ws, req) => {
  const p = ws as P; p.hits = [];
  p.on('message', async raw => {
    try { await handle(p, JSON.parse(String(raw)), String(req.headers['x-forwarded-for'] ?? req.socket.remoteAddress).split(',')[0], wss); }
    catch (e: any) {
      if (e.code) console.error(e);
      send(p, { type: 'error', text: e.code ? 'Server problem. Try again.' : e.message });
    }
  });
  p.on('close', () => leave(p));
});
server.listen(Number(process.env.PORT ?? 3000), () => console.log('Garage open on', process.env.PORT ?? 3000));
