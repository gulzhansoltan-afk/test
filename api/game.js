// Серверная часть сетевого голосования. Хранилище: Upstash Redis (REST API, без зависимостей).
const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TTL = 60 * 60 * 24; // комнаты живут сутки
const PHASES = ["v1", "c0", "c1", "c2", "c3", "c4", "v2"];
const OPTS = ["A", "B", "C", "D"];

async function redis(cmds) {
  const r = await fetch(URL_ + "/pipeline", {
    method: "POST",
    headers: { Authorization: "Bearer " + TOKEN, "Content-Type": "application/json" },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error("redis " + r.status);
  const out = await r.json();
  return out.map((x) => x.result);
}
const toObj = (arr) => { const o = {}; for (let i = 0; arr && i < arr.length; i += 2) o[arr[i]] = arr[i + 1]; return o; };
const rnd = (n, abc) => Array.from({ length: n }, () => abc[Math.floor(Math.random() * abc.length)]).join("");
const clip = (s, n) => String(s == null ? "" : s).slice(0, n);

module.exports = async (req, res) => {
  res.setHeader("Cache-Control", "no-store");
  if (!URL_ || !TOKEN) return res.status(503).json({ error: "storage", message: "Хранилище не подключено" });
  const a = req.query.a;
  const b = req.method === "POST" ? (typeof req.body === "string" ? JSON.parse(req.body || "{}") : req.body || {}) : {};
  const room = clip(req.query.r || b.r, 8).toUpperCase().replace(/[^A-Z0-9]/g, "");
  try {
    if (a === "ping") return res.json({ ok: true });

    if (a === "create" && req.method === "POST") {
      for (let i = 0; i < 5; i++) {
        const code = rnd(4, "ABCDEFGHJKLMNPQRSTUVWXYZ23456789");
        const key = rnd(24, "abcdefghijklmnopqrstuvwxyz0123456789");
        const [ok] = await redis([["HSETNX", "room:" + code, "key", key]]);
        if (ok === 1) {
          await redis([["HSET", "room:" + code, "phase", "", "open", "0", "title", clip(b.title, 80), "created", String(Date.now())], ["EXPIRE", "room:" + code, TTL]]);
          return res.json({ room: code, key });
        }
      }
      return res.status(500).json({ error: "busy" });
    }

    if (!room) return res.status(400).json({ error: "room" });
    const [raw] = await redis([["HGETALL", "room:" + room]]);
    const R = toObj(raw);
    if (!R.key) return res.status(404).json({ error: "notfound", message: "Комната не найдена" });

    if (a === "state") {
      return res.json({ room, phase: R.phase || "", open: R.open === "1", title: R.title || "" });
    }

    if (a === "vote" && req.method === "POST") {
      const phase = String(b.phase || "");
      if (R.open !== "1" || phase !== R.phase) return res.status(409).json({ error: "closed", message: "Голосование закрыто" });
      if (!OPTS.includes(b.choice)) return res.status(400).json({ error: "choice" });
      const voter = clip(b.voter, 40).replace(/[^\w-]/g, "");
      if (!voter) return res.status(400).json({ error: "voter" });
      const rec = JSON.stringify({ c: b.choice, arg: clip(b.arg, 500), name: clip(b.name, 40), group: clip(b.group, 40), t: Date.now() });
      await redis([["HSET", "votes:" + room + ":" + phase, voter, rec], ["EXPIRE", "votes:" + room + ":" + phase, TTL],
        ["HSET", "people:" + room, voter, clip(b.name, 40)], ["EXPIRE", "people:" + room, TTL]]);
      return res.json({ ok: true });
    }

    // ниже — только для ведущего
    if ((b.key || req.query.key) !== R.key) return res.status(403).json({ error: "key" });

    if (a === "set" && req.method === "POST") {
      const phase = PHASES.includes(b.phase) ? b.phase : "";
      await redis([["HSET", "room:" + room, "phase", phase, "open", b.open ? "1" : "0"], ["EXPIRE", "room:" + room, TTL]]);
      return res.json({ ok: true, phase, open: !!b.open });
    }

    if (a === "results") {
      const out = await redis([...PHASES.map((p) => ["HGETALL", "votes:" + room + ":" + p]), ["HLEN", "people:" + room]]);
      const results = {};
      PHASES.forEach((p, i) => {
        const entries = Object.entries(toObj(out[i])).map(([id, s]) => { try { return [id, JSON.parse(s)]; } catch (e) { return null; } }).filter(Boolean);
        const votes = entries.map((e) => e[1]);
        const voters = {}; entries.forEach(([id, v]) => { voters[id] = v.c; });
        const counts = { A: 0, B: 0, C: 0, D: 0 };
        votes.forEach((v) => counts[v.c]++);
        results[p] = { counts, voters, total: votes.length, args: votes.filter((v) => v.arg).sort((x, y) => x.t - y.t).map((v) => ({ c: v.c, arg: v.arg, name: v.name, group: v.group })) };
      });
      return res.json({ phase: R.phase || "", open: R.open === "1", people: out[PHASES.length] || 0, results });
    }

    return res.status(400).json({ error: "action" });
  } catch (e) {
    return res.status(500).json({ error: "server", message: String(e.message || e) });
  }
};
