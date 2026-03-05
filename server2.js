// server.js
// Concurrent Ticket Booking System with Seat Locking (Redis)
// Run: node server.js
// Redis must be running on localhost:6379

const express = require("express");
const { createClient } = require("redis");

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3000;
const REDIS_URL = process.env.REDIS_URL || "redis://127.0.0.1:6379";
const LOCK_TTL_MS = 30_000; // 30 seconds lock

const redis = createClient({ url: REDIS_URL });

// -----------------------------
// Redis keys helpers
// -----------------------------
const bookedKey = (showId, seatId) => `booked:show:${showId}:seat:${seatId}`;
const lockKey = (showId, seatId) => `lock:show:${showId}:seat:${seatId}`;

// -----------------------------
// Lua scripts for atomicity
// -----------------------------

// 1) Lock seat ONLY if not booked and not locked (by anyone)
const LOCK_SCRIPT = `
-- KEYS[1] = bookedKey
-- KEYS[2] = lockKey
-- ARGV[1] = userId
-- ARGV[2] = ttl_ms

if redis.call("EXISTS", KEYS[1]) == 1 then
  return {0, "BOOKED"} -- already booked
end

local lockOwner = redis.call("GET", KEYS[2])
if lockOwner then
  if lockOwner == ARGV[1] then
    -- user already holds lock, refresh TTL
    redis.call("PEXPIRE", KEYS[2], ARGV[2])
    return {1, "LOCK_REFRESHED"}
  else
    return {0, "LOCKED"} -- locked by someone else
  end
end

redis.call("SET", KEYS[2], ARGV[1], "PX", ARGV[2])
return {1, "LOCKED_OK"}
`;

// 2) Confirm booking ONLY if lock belongs to user and seat not already booked
const CONFIRM_SCRIPT = `
-- KEYS[1] = bookedKey
-- KEYS[2] = lockKey
-- ARGV[1] = userId

if redis.call("EXISTS", KEYS[1]) == 1 then
  return {0, "BOOKED"} -- already booked
end

local lockOwner = redis.call("GET", KEYS[2])
if not lockOwner then
  return {0, "NO_LOCK"} -- lock expired / not held
end

if lockOwner ~= ARGV[1] then
  return {0, "NOT_OWNER"} -- someone else holds lock
end

-- mark booked and release lock atomically
redis.call("SET", KEYS[1], ARGV[1])
redis.call("DEL", KEYS[2])
return {1, "BOOKED_OK"}
`;

// 3) Release lock ONLY if lock belongs to user
const RELEASE_SCRIPT = `
-- KEYS[1] = lockKey
-- ARGV[1] = userId

local lockOwner = redis.call("GET", KEYS[1])
if not lockOwner then
  return {0, "NO_LOCK"}
end

if lockOwner ~= ARGV[1] then
  return {0, "NOT_OWNER"}
end

redis.call("DEL", KEYS[1])
return {1, "RELEASED"}
`;

// -----------------------------
// API Routes
// -----------------------------

// Health
app.get("/", (req, res) => {
  res.json({
    message: "Ticket Booking API with Redis Seat Locking is running",
    routes: [
      "POST /shows/:showId/seats/:seatId/lock",
      "POST /shows/:showId/seats/:seatId/confirm",
      "POST /shows/:showId/seats/:seatId/release",
      "GET  /shows/:showId/seats/:seatId/status",
    ],
  });
});

// Seat status
app.get("/shows/:showId/seats/:seatId/status", async (req, res) => {
  const { showId, seatId } = req.params;

  const bKey = bookedKey(showId, seatId);
  const lKey = lockKey(showId, seatId);

  const [bookedBy, lockOwner, lockTtl] = await Promise.all([
    redis.get(bKey),
    redis.get(lKey),
    redis.pttl(lKey), // -2 means key doesn't exist, -1 means no ttl
  ]);

  res.json({
    showId,
    seatId,
    booked: bookedBy ? true : false,
    bookedBy: bookedBy || null,
    locked: lockOwner ? true : false,
    lockedBy: lockOwner || null,
    lockTtlMs: lockOwner ? lockTtl : null,
  });
});

// Lock a seat (seat locking step)
app.post("/shows/:showId/seats/:seatId/lock", async (req, res) => {
  const { showId, seatId } = req.params;
  const { userId, ttlMs } = req.body;

  if (!userId || typeof userId !== "string") {
    return res.status(400).json({ error: "userId (string) is required" });
  }

  const ttl = Number.isFinite(Number(ttlMs)) ? Number(ttlMs) : LOCK_TTL_MS;
  if (ttl < 1000 || ttl > 5 * 60_000) {
    return res.status(400).json({ error: "ttlMs must be between 1000 and 300000" });
  }

  const result = await redis.eval(LOCK_SCRIPT, {
    keys: [bookedKey(showId, seatId), lockKey(showId, seatId)],
    arguments: [userId, String(ttl)],
  });

  const ok = result[0] === 1;
  const code = result[1];

  if (!ok) {
    return res.status(409).json({ ok: false, code, message: "Seat cannot be locked" });
  }

  return res.json({
    ok: true,
    code,
    message: "Seat locked (or lock refreshed)",
    lockTtlMs: ttl,
  });
});

// Confirm booking (payment success step)
app.post("/shows/:showId/seats/:seatId/confirm", async (req, res) => {
  const { showId, seatId } = req.params;
  const { userId } = req.body;

  if (!userId || typeof userId !== "string") {
    return res.status(400).json({ error: "userId (string) is required" });
  }

  const result = await redis.eval(CONFIRM_SCRIPT, {
    keys: [bookedKey(showId, seatId), lockKey(showId, seatId)],
    arguments: [userId],
  });

  const ok = result[0] === 1;
  const code = result[1];

  if (!ok) {
    return res.status(409).json({ ok: false, code, message: "Booking failed" });
  }

  res.json({ ok: true, code, message: "Booking confirmed successfully" });
});

// Release lock (if user cancels)
app.post("/shows/:showId/seats/:seatId/release", async (req, res) => {
  const { showId, seatId } = req.params;
  const { userId } = req.body;

  if (!userId || typeof userId !== "string") {
    return res.status(400).json({ error: "userId (string) is required" });
  }

  const result = await redis.eval(RELEASE_SCRIPT, {
    keys: [lockKey(showId, seatId)],
    arguments: [userId],
  });

  const ok = result[0] === 1;
  const code = result[1];

  if (!ok) {
    return res.status(409).json({ ok: false, code, message: "Release failed" });
  }

  res.json({ ok: true, code, message: "Lock released" });
});

// -----------------------------
// Start
// -----------------------------
async function start() {
  await redis.connect();
  console.log(`Redis connected: ${REDIS_URL}`);
  app.listen(PORT, () => console.log(`API running on http://localhost:${PORT}`));
}

start().catch((err) => {
  console.error("Failed to start:", err);
  process.exit(1);
});