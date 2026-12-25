/**
 * Atomic, versioned Lua scripts for RedisAdapter (F16).
 * All keys within a namespace/pool prefix share the same hash tag `{yavanna:...}`
 * so single-node and hash-slot-scoped Redis Cluster transactions remain atomic.
 *
 * Preconditions are validated BEFORE any mutation (Redis Lua does not auto-rollback on error).
 */

export const LUA_SCRIPT_VERSION = 1;

export const LUA_REGISTER = `
-- KEYS[1]: versions hash, KEYS[2]: version_names set, KEYS[3]: name_versions set, KEYS[4]: active hash
-- ARGV[1]: vKey (name@version), ARGV[2]: name, ARGV[3]: version, ARGV[4]: digest, ARGV[5]: state, ARGV[6]: defJson
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
  local parsed = cjson.decode(existing)
  if parsed.artifactDigest ~= ARGV[4] then
    return {'CONFLICT'}
  end
  return {'EXISTING', parsed.state}
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[6])
redis.call('SADD', KEYS[2], ARGV[2])
redis.call('SADD', KEYS[3], ARGV[3])
if ARGV[5] == 'ACTIVE' and redis.call('HEXISTS', KEYS[4], ARGV[2]) == 0 then
  redis.call('HSET', KEYS[4], ARGV[2], ARGV[3])
end
return {'CREATED', ARGV[5]}
`;

export const LUA_ACTIVATE = `
-- KEYS[1]: versions hash, KEYS[2]: active hash, KEYS[3]: quarantine_reason hash
-- ARGV[1]: name, ARGV[2]: version, ARGV[3]: digest, ARGV[4]: vKey
local raw = redis.call('HGET', KEYS[1], ARGV[4])
if not raw then return {'NOT_FOUND'} end
local def = cjson.decode(raw)
if def.artifactDigest ~= ARGV[3] then return {'DIGEST_MISMATCH'} end
if def.state == 'QUARANTINED' or def.state == 'REJECTED' or def.state == 'RETIRED' then
  return {'INVALID_STATE', def.state}
end
local prevVer = redis.call('HGET', KEYS[2], ARGV[1])
if prevVer and prevVer ~= ARGV[2] then
  local prevKey = ARGV[1] .. '@' .. prevVer
  local prevRaw = redis.call('HGET', KEYS[1], prevKey)
  if prevRaw then
    local prevDef = cjson.decode(prevRaw)
    if prevDef.state == 'ACTIVE' then
      prevDef.state = 'DRAINING'
      redis.call('HSET', KEYS[1], prevKey, cjson.encode(prevDef))
    end
  end
end
def.state = 'ACTIVE'
redis.call('HSET', KEYS[1], ARGV[4], cjson.encode(def))
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HDEL', KEYS[3], ARGV[4])
return {'OK'}
`;

export const LUA_SET_VERSION_STATE = `
-- KEYS[1]: versions hash, KEYS[2]: active hash, KEYS[3]: quarantine_reason hash
-- ARGV[1]: name, ARGV[2]: version, ARGV[3]: vKey, ARGV[4]: state
local raw = redis.call('HGET', KEYS[1], ARGV[3])
if not raw then return {'NOT_FOUND'} end
local def = cjson.decode(raw)
local prevState = def.state
def.state = ARGV[4]
redis.call('HSET', KEYS[1], ARGV[3], cjson.encode(def))
if ARGV[4] == 'ACTIVE' then
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
  redis.call('HDEL', KEYS[3], ARGV[3])
else
  local curActive = redis.call('HGET', KEYS[2], ARGV[1])
  if curActive == ARGV[2] then
    redis.call('HDEL', KEYS[2], ARGV[1])
  end
end
return {'OK', prevState}
`;

export const LUA_ENQUEUE = `
-- KEYS[1]: versions hash
-- KEYS[2]: version_names set
-- KEYS[3]: ns_state hash
-- KEYS[4]: ready zset
-- KEYS[5]: delayed zset
-- KEYS[6]: wv_queued set
-- KEYS[7]: ns_set
-- KEYS[8]: job hash (new job)
-- KEYS[9]: dedup key (or empty string if none)
-- ARGV:
-- 1: id, 2: namespace, 3: worker, 4: version, 5: digest, 6: payloadJson, 7: payloadDigest,
-- 8: payloadBytes, 9: priority, 10: availableAt, 11: now, 12: maxAttempts, 13: timeoutMs,
-- 14: retrySafety, 15: idempotencyKey (or ''), 16: maxPending, 17: maxBytes,
-- 18: highWatermark (or '-1'), 19: lowWatermark (or '-1'), 20: enforceWatermark ('1'|'0'),
-- 21: vKey, 22: prefix (for reading existing dedup job)

local id = ARGV[1]
local ns = ARGV[2]
local worker = ARGV[3]
local version = ARGV[4]
local digest = ARGV[5]
local payloadJson = ARGV[6]
local payloadDigest = ARGV[7]
local payloadBytes = tonumber(ARGV[8])
local priority = tonumber(ARGV[9])
local availableAt = tonumber(ARGV[10])
local now = tonumber(ARGV[11])
local maxAttempts = tonumber(ARGV[12])
local timeoutMs = tonumber(ARGV[13])
local retrySafety = ARGV[14]
local idemKey = ARGV[15]
local maxPending = tonumber(ARGV[16])
local maxBytes = tonumber(ARGV[17])
local highWm = tonumber(ARGV[18])
local lowWm = tonumber(ARGV[19])
local enforceWm = ARGV[20] == '1'
local vKey = ARGV[21]
local prefix = ARGV[22]

-- 1. Idempotent dedup never consumes capacity
if idemKey ~= '' then
  local existingId = redis.call('GET', KEYS[9])
  if existingId then
    local existingJobKey = prefix .. ':job:' .. existingId
    if redis.call('EXISTS', existingJobKey) == 1 then
      local exDigest = redis.call('HGET', existingJobKey, 'payloadDigest')
      if exDigest ~= payloadDigest then
        return {'IDEMPOTENCY_CONFLICT'}
      end
      local exStatus = redis.call('HGET', existingJobKey, 'status')
      local exVer = redis.call('HGET', existingJobKey, 'version')
      local exArt = redis.call('HGET', existingJobKey, 'digest')
      local exCreated = redis.call('HGET', existingJobKey, 'createdAt')
      local curMode = redis.call('HGET', KEYS[3], 'admission_mode') or 'OPEN'
      return {'DUPLICATE', existingId, exVer, exArt, exStatus, exCreated, curMode}
    else
      redis.call('DEL', KEYS[9])
    end
  end
end

-- 2. Atomic registry availability check
local defRaw = redis.call('HGET', KEYS[1], vKey)
if not defRaw then
  if redis.call('SISMEMBER', KEYS[2], worker) == 1 then
    return {'WORKER_UNAVAILABLE', 'version not found'}
  end
  return {'UNKNOWN_WORKER'}
end
local def = cjson.decode(defRaw)
if def.artifactDigest ~= digest then
  return {'WORKER_UNAVAILABLE', 'artifact_digest_mismatch'}
end
if def.state == 'QUARANTINED' then
  return {'WORKER_UNAVAILABLE', 'quarantined'}
end
if def.state == 'DRAINING' or def.state == 'RETIRED' or def.state == 'REJECTED' then
  return {'WORKER_UNAVAILABLE', 'state=' .. def.state}
end

-- 3. Read current namespace counters & watermark hysteresis
local prevMode = redis.call('HGET', KEYS[3], 'admission_mode') or 'OPEN'
local pending = tonumber(redis.call('HGET', KEYS[3], 'pending_count') or '0')
local running = tonumber(redis.call('HGET', KEYS[3], 'running_count') or '0')
local qBytes = tonumber(redis.call('HGET', KEYS[3], 'queue_bytes') or '0')
local total = pending + running

if highWm >= 0 then
  redis.call('HSET', KEYS[3], 'high_watermark', tostring(highWm), 'low_watermark', tostring(lowWm), 'enforce_watermark', enforceWm and '1' or '0')
else
  local sh = redis.call('HGET', KEYS[3], 'high_watermark')
  if sh then
    highWm = tonumber(sh)
    lowWm = tonumber(redis.call('HGET', KEYS[3], 'low_watermark') or '0')
    enforceWm = (redis.call('HGET', KEYS[3], 'enforce_watermark') == '1')
  end
end

local function evalMode(cur, tot, qb)
  if tot >= maxPending or qb >= maxBytes then return 'CLOSED' end
  if not enforceWm or highWm < 0 then return 'OPEN' end
  if cur == 'CLOSED' or cur == 'THROTTLED' then
    if tot <= lowWm then return 'OPEN' end
    return 'THROTTLED'
  end
  if tot >= highWm then return 'THROTTLED' end
  return 'OPEN'
end

-- Hard limits
if total >= maxPending then
  redis.call('HSET', KEYS[3], 'admission_mode', 'CLOSED')
  return {'QUEUE_FULL', 'hard_limit'}
end
if qBytes + payloadBytes > maxBytes then
  redis.call('HSET', KEYS[3], 'admission_mode', 'CLOSED')
  return {'QUEUE_FULL', 'hard_limit'}
end

-- Watermark enforcement
if enforceWm and highWm >= 0 then
  local curMode = evalMode(prevMode, total, qBytes)
  if curMode == 'CLOSED' or curMode == 'THROTTLED' then
    redis.call('HSET', KEYS[3], 'admission_mode', curMode)
    return {'QUEUE_FULL', 'watermark'}
  end
  if total + 1 > highWm then
    redis.call('HSET', KEYS[3], 'admission_mode', 'THROTTLED')
    return {'QUEUE_FULL', 'watermark'}
  end
end

-- 4. All preconditions satisfied — commit atomically
redis.call('HSET', KEYS[8],
  'id', id,
  'namespace', ns,
  'worker', worker,
  'version', version,
  'digest', digest,
  'payload', payloadJson,
  'payloadDigest', payloadDigest,
  'payloadBytes', tostring(payloadBytes),
  'priority', tostring(priority),
  'status', 'PENDING',
  'attempts', '0',
  'maxAttempts', tostring(maxAttempts),
  'availableAt', tostring(availableAt),
  'createdAt', tostring(now),
  'updatedAt', tostring(now),
  'generation', '0',
  'idempotencyKey', idemKey,
  'retrySafety', retrySafety,
  'timeoutMs', tostring(timeoutMs)
)

local score = (-priority * 1000000000000) + now
if availableAt > now then
  redis.call('ZADD', KEYS[5], availableAt, id)
else
  redis.call('ZADD', KEYS[4], score, id)
end
redis.call('SADD', KEYS[6], id)
redis.call('SADD', KEYS[7], ns)
if idemKey ~= '' then
  redis.call('SET', KEYS[9], id)
end

local newPending = pending + 1
local newBytes = qBytes + payloadBytes
local nextMode = evalMode(prevMode, newPending + running, newBytes)
redis.call('HSET', KEYS[3],
  'pending_count', tostring(newPending),
  'queue_bytes', tostring(newBytes),
  'admission_mode', nextMode
)
return {'OK', id, nextMode, prevMode}
`;

export const LUA_CLAIM = `
-- KEYS[1]: versions hash, KEYS[2]: ready zset, KEYS[3]: delayed zset, KEYS[4]: leased zset
-- ARGV[1]: now, ARGV[2]: owner, ARGV[3]: leaseToken, ARGV[4]: leaseMs, ARGV[5]: prefix, ARGV[6]: matchesJson (or '')
local now = tonumber(ARGV[1])
local owner = ARGV[2]
local token = ARGV[3]
local leaseMs = tonumber(ARGV[4])
local prefix = ARGV[5]
local matchesRaw = ARGV[6]

-- Promote up to 50 due delayed jobs into ready
local due = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now, 'LIMIT', 0, 50)
for _, jid in ipairs(due) do
  local jk = prefix .. ':job:' .. jid
  local st = redis.call('HGET', jk, 'status')
  if st == 'PENDING' or st == 'RETRY_WAIT' then
    local prio = tonumber(redis.call('HGET', jk, 'priority') or '0')
    local created = tonumber(redis.call('HGET', jk, 'createdAt') or tostring(now))
    local score = (-prio * 1000000000000) + created
    redis.call('ZADD', KEYS[2], score, jid)
  end
  redis.call('ZREM', KEYS[3], jid)
end

local matches = nil
if matchesRaw ~= '' then
  matches = cjson.decode(matchesRaw)
end

local function isMatch(w, v, d)
  if not matches or #matches == 0 then return true end
  for _, m in ipairs(matches) do
    if m.name == w and (m.version == nil or m.version == v) and (m.digest == nil or m.digest == d) then
      return true
    end
  end
  return false
end

local candidates = redis.call('ZRANGE', KEYS[2], 0, 49)
for _, jid in ipairs(candidates) do
  local jk = prefix .. ':job:' .. jid
  local st = redis.call('HGET', jk, 'status')
  if st == 'PENDING' or st == 'RETRY_WAIT' then
    local w = redis.call('HGET', jk, 'worker')
    local v = redis.call('HGET', jk, 'version')
    local d = redis.call('HGET', jk, 'digest')
    if isMatch(w, v, d) then
      local defRaw = redis.call('HGET', KEYS[1], w .. '@' .. v)
      if defRaw then
        local def = cjson.decode(defRaw)
        if def.artifactDigest == d and def.state ~= 'QUARANTINED' and def.state ~= 'REJECTED' and def.state ~= 'RETIRED' then
          local gen = tonumber(redis.call('HGET', jk, 'generation') or '0') + 1
          local leaseUntil = now + leaseMs
          redis.call('HSET', jk,
            'status', 'LEASED',
            'generation', tostring(gen),
            'leaseOwner', owner,
            'leaseToken', token,
            'leaseUntil', tostring(leaseUntil),
            'updatedAt', tostring(now)
          )
          redis.call('ZREM', KEYS[2], jid)
          redis.call('ZADD', KEYS[4], leaseUntil, jid)
          return redis.call('HGETALL', jk)
        end
      end
    end
  else
    -- Stale index entry
    redis.call('ZREM', KEYS[2], jid)
  end
end
return nil
`;

export const LUA_MARK_RUNNING = `
-- KEYS[1]: job hash, KEYS[2]: ns_state hash, KEYS[3]: wv_queued set
-- ARGV[1]: owner, ARGV[2]: token, ARGV[3]: generation, ARGV[4]: now, ARGV[5]: jobId
local st = redis.call('HGET', KEYS[1], 'status')
if st ~= 'LEASED' then return 0 end
if redis.call('HGET', KEYS[1], 'leaseOwner') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'leaseToken') ~= ARGV[2] then return 0 end
if redis.call('HGET', KEYS[1], 'generation') ~= ARGV[3] then return 0 end
redis.call('HSET', KEYS[1], 'status', 'RUNNING', 'updatedAt', ARGV[4])
redis.call('HINCRBY', KEYS[1], 'attempts', 1)
local p = tonumber(redis.call('HGET', KEYS[2], 'pending_count') or '0')
if p > 0 then redis.call('HSET', KEYS[2], 'pending_count', tostring(p - 1)) end
redis.call('HINCRBY', KEYS[2], 'running_count', 1)
redis.call('SREM', KEYS[3], ARGV[5])
return 1
`;

export const LUA_RELEASE_CLAIM = `
-- KEYS[1]: job hash, KEYS[2]: ready zset, KEYS[3]: leased zset
-- ARGV[1]: owner, ARGV[2]: token, ARGV[3]: generation, ARGV[4]: now, ARGV[5]: jobId
if redis.call('HGET', KEYS[1], 'status') ~= 'LEASED' then return 0 end
if redis.call('HGET', KEYS[1], 'leaseOwner') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'leaseToken') ~= ARGV[2] then return 0 end
if redis.call('HGET', KEYS[1], 'generation') ~= ARGV[3] then return 0 end
redis.call('HSET', KEYS[1], 'status', 'PENDING', 'availableAt', ARGV[4], 'updatedAt', ARGV[4])
redis.call('HDEL', KEYS[1], 'leaseOwner', 'leaseToken', 'leaseUntil')
local prio = tonumber(redis.call('HGET', KEYS[1], 'priority') or '0')
local created = tonumber(redis.call('HGET', KEYS[1], 'createdAt') or ARGV[4])
redis.call('ZADD', KEYS[2], (-prio * 1000000000000) + created, ARGV[5])
redis.call('ZREM', KEYS[3], ARGV[5])
return 1
`;

export const LUA_RENEW = `
-- KEYS[1]: job hash, KEYS[2]: leased zset
-- ARGV[1]: owner, ARGV[2]: token, ARGV[3]: generation, ARGV[4]: now, ARGV[5]: leaseUntil, ARGV[6]: jobId
local st = redis.call('HGET', KEYS[1], 'status')
if st ~= 'LEASED' and st ~= 'RUNNING' then return 0 end
if redis.call('HGET', KEYS[1], 'leaseOwner') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'leaseToken') ~= ARGV[2] then return 0 end
if redis.call('HGET', KEYS[1], 'generation') ~= ARGV[3] then return 0 end
redis.call('HSET', KEYS[1], 'leaseUntil', ARGV[5], 'updatedAt', ARGV[4])
redis.call('ZADD', KEYS[2], tonumber(ARGV[5]), ARGV[6])
return 1
`;

const REFRESH_ADMISSION_HELPER = `
local function refreshAdmission(nsKey, maxPending, maxBytes)
  local cur = redis.call('HGET', nsKey, 'admission_mode') or 'OPEN'
  local p = tonumber(redis.call('HGET', nsKey, 'pending_count') or '0')
  local r = tonumber(redis.call('HGET', nsKey, 'running_count') or '0')
  local qb = tonumber(redis.call('HGET', nsKey, 'queue_bytes') or '0')
  local tot = p + r
  if tot >= maxPending or qb >= maxBytes then
    redis.call('HSET', nsKey, 'admission_mode', 'CLOSED')
    return
  end
  local enforce = redis.call('HGET', nsKey, 'enforce_watermark') == '1'
  local sh = redis.call('HGET', nsKey, 'high_watermark')
  if not enforce or not sh then
    redis.call('HSET', nsKey, 'admission_mode', 'OPEN')
    return
  end
  local highWm = tonumber(sh)
  local lowWm = tonumber(redis.call('HGET', nsKey, 'low_watermark') or '0')
  local nextMode = cur
  if cur == 'CLOSED' or cur == 'THROTTLED' then
    if tot <= lowWm then nextMode = 'OPEN' else nextMode = 'THROTTLED' end
  elseif tot >= highWm then
    nextMode = 'THROTTLED'
  else
    nextMode = 'OPEN'
  end
  redis.call('HSET', nsKey, 'admission_mode', nextMode)
end
`;

export const LUA_COMPLETE =
  REFRESH_ADMISSION_HELPER +
  `
-- KEYS[1]: job hash, KEYS[2]: ns_state hash, KEYS[3]: leased zset, KEYS[4]: terminal zset, KEYS[5]: wv_queued set
-- ARGV[1]: owner, ARGV[2]: token, ARGV[3]: generation, ARGV[4]: resultJson, ARGV[5]: now, ARGV[6]: jobId, ARGV[7]: maxPending, ARGV[8]: maxBytes
if redis.call('EXISTS', KEYS[1]) == 0 then return {'INVALID_STATE'} end
if redis.call('HGET', KEYS[1], 'leaseOwner') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'leaseToken') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'generation') ~= ARGV[3] then
  return {'LEASE_LOST'}
end
local st = redis.call('HGET', KEYS[1], 'status')
if st ~= 'RUNNING' then return {'INVALID_STATE'} end
local pBytes = tonumber(redis.call('HGET', KEYS[1], 'payloadBytes') or '0')
redis.call('HSET', KEYS[1], 'status', 'COMPLETED', 'result', ARGV[4], 'payloadBytes', '0', 'updatedAt', ARGV[5])
redis.call('HDEL', KEYS[1], 'error', 'leaseOwner', 'leaseToken', 'leaseUntil')
redis.call('ZREM', KEYS[3], ARGV[6])
redis.call('ZADD', KEYS[4], tonumber(ARGV[5]), ARGV[6])
redis.call('SREM', KEYS[5], ARGV[6])
local r = tonumber(redis.call('HGET', KEYS[2], 'running_count') or '0')
if r > 0 then redis.call('HSET', KEYS[2], 'running_count', tostring(r - 1)) end
local qb = tonumber(redis.call('HGET', KEYS[2], 'queue_bytes') or '0')
redis.call('HSET', KEYS[2], 'queue_bytes', tostring(math.max(0, qb - pBytes)))
refreshAdmission(KEYS[2], tonumber(ARGV[7]), tonumber(ARGV[8]))
return {'OK'}
`;

export const LUA_FAIL =
  REFRESH_ADMISSION_HELPER +
  `
-- KEYS[1]: job hash, KEYS[2]: ns_state hash, KEYS[3]: leased zset, KEYS[4]: delayed zset, KEYS[5]: terminal zset, KEYS[6]: wv_queued set
-- ARGV[1]: owner, ARGV[2]: token, ARGV[3]: generation, ARGV[4]: errorJson, ARGV[5]: retryable ('1'|'0'),
-- ARGV[6]: unknownOutcome ('1'|'0'), ARGV[7]: now, ARGV[8]: jobId, ARGV[9]: maxPending, ARGV[10]: maxBytes
if redis.call('EXISTS', KEYS[1]) == 0 then return {'INVALID_STATE'} end
if redis.call('HGET', KEYS[1], 'leaseOwner') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'leaseToken') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'generation') ~= ARGV[3] then
  return {'LEASE_LOST'}
end
local st = redis.call('HGET', KEYS[1], 'status')
if st ~= 'RUNNING' and st ~= 'LEASED' then return {'INVALID_STATE'} end
local now = tonumber(ARGV[7])
local attempts = tonumber(redis.call('HGET', KEYS[1], 'attempts') or '0')
local maxAttempts = tonumber(redis.call('HGET', KEYS[1], 'maxAttempts') or '1')
local retrySafety = redis.call('HGET', KEYS[1], 'retrySafety') or 'unknown'
local pBytes = tonumber(redis.call('HGET', KEYS[1], 'payloadBytes') or '0')

local nextStatus = 'FAILED'
local availAt = now
if ARGV[6] == '1' then
  nextStatus = 'UNKNOWN_OUTCOME'
elseif ARGV[5] == '1' and attempts < maxAttempts and (retrySafety == 'idempotent' or retrySafety == 'checkpointed') then
  nextStatus = 'RETRY_WAIT'
  local exp = math.min(30000, 250 * (2 ^ math.max(0, attempts - 1)))
  availAt = now + exp
end

redis.call('HDEL', KEYS[1], 'leaseOwner', 'leaseToken', 'leaseUntil')
redis.call('ZREM', KEYS[3], ARGV[8])

if st == 'RUNNING' then
  local r = tonumber(redis.call('HGET', KEYS[2], 'running_count') or '0')
  if r > 0 then redis.call('HSET', KEYS[2], 'running_count', tostring(r - 1)) end
else
  local p = tonumber(redis.call('HGET', KEYS[2], 'pending_count') or '0')
  if p > 0 then redis.call('HSET', KEYS[2], 'pending_count', tostring(p - 1)) end
end

if nextStatus == 'RETRY_WAIT' then
  redis.call('HSET', KEYS[1], 'status', 'RETRY_WAIT', 'error', ARGV[4], 'availableAt', tostring(availAt), 'updatedAt', tostring(now))
  redis.call('ZADD', KEYS[4], availAt, ARGV[8])
  redis.call('SADD', KEYS[6], ARGV[8])
  redis.call('HINCRBY', KEYS[2], 'pending_count', 1)
else
  redis.call('HSET', KEYS[1], 'status', nextStatus, 'error', ARGV[4], 'payloadBytes', '0', 'updatedAt', tostring(now))
  redis.call('ZADD', KEYS[5], now, ARGV[8])
  redis.call('SREM', KEYS[6], ARGV[8])
  local qb = tonumber(redis.call('HGET', KEYS[2], 'queue_bytes') or '0')
  redis.call('HSET', KEYS[2], 'queue_bytes', tostring(math.max(0, qb - pBytes)))
  refreshAdmission(KEYS[2], tonumber(ARGV[9]), tonumber(ARGV[10]))
end
return {'OK', nextStatus}
`;

export const LUA_CANCEL =
  REFRESH_ADMISSION_HELPER +
  `
-- KEYS[1]: job hash, KEYS[2]: ns_state hash, KEYS[3]: ready zset, KEYS[4]: delayed zset, KEYS[5]: leased zset, KEYS[6]: terminal zset, KEYS[7]: wv_queued set
-- ARGV[1]: now, ARGV[2]: jobId, ARGV[3]: maxPending, ARGV[4]: maxBytes
if redis.call('EXISTS', KEYS[1]) == 0 then return {'NOT_FOUND'} end
local st = redis.call('HGET', KEYS[1], 'status')
if st == 'COMPLETED' or st == 'FAILED' or st == 'DEAD_LETTER' or st == 'CANCELLED' or st == 'UNKNOWN_OUTCOME' then
  return {'ALREADY_TERMINAL', st}
end
if st == 'PENDING' or st == 'RETRY_WAIT' or st == 'LEASED' then
  local pBytes = tonumber(redis.call('HGET', KEYS[1], 'payloadBytes') or '0')
  redis.call('HSET', KEYS[1], 'status', 'CANCELLED', 'payloadBytes', '0', 'updatedAt', ARGV[1])
  redis.call('HDEL', KEYS[1], 'leaseOwner', 'leaseToken', 'leaseUntil')
  redis.call('ZREM', KEYS[3], ARGV[2])
  redis.call('ZREM', KEYS[4], ARGV[2])
  redis.call('ZREM', KEYS[5], ARGV[2])
  redis.call('SREM', KEYS[7], ARGV[2])
  redis.call('ZADD', KEYS[6], tonumber(ARGV[1]), ARGV[2])
  local p = tonumber(redis.call('HGET', KEYS[2], 'pending_count') or '0')
  if p > 0 then redis.call('HSET', KEYS[2], 'pending_count', tostring(p - 1)) end
  local qb = tonumber(redis.call('HGET', KEYS[2], 'queue_bytes') or '0')
  redis.call('HSET', KEYS[2], 'queue_bytes', tostring(math.max(0, qb - pBytes)))
  refreshAdmission(KEYS[2], tonumber(ARGV[3]), tonumber(ARGV[4]))
  return {'CANCELLED'}
end
return {'UNCERTAIN', st}
`;

export const LUA_QUARANTINE_AND_RECONCILE =
  REFRESH_ADMISSION_HELPER +
  `
-- KEYS[1]: versions hash, KEYS[2]: active hash, KEYS[3]: quarantine_reason hash, KEYS[4]: ns_set
-- ARGV[1]: name, ARGV[2]: version, ARGV[3]: vKey, ARGV[4]: reason, ARGV[5]: policy ('dead-letter'|'wait'),
-- ARGV[6]: batchLimit, ARGV[7]: now, ARGV[8]: prefix, ARGV[9]: maxPending, ARGV[10]: maxBytes, ARGV[11]: errorJson
local raw = redis.call('HGET', KEYS[1], ARGV[3])
if not raw then return {'NOT_FOUND'} end
local def = cjson.decode(raw)
local prevState = def.state
def.state = 'QUARANTINED'
redis.call('HSET', KEYS[1], ARGV[3], cjson.encode(def))
redis.call('HSET', KEYS[3], ARGV[3], ARGV[4])
local curActive = redis.call('HGET', KEYS[2], ARGV[1])
if curActive == ARGV[2] then
  redis.call('HDEL', KEYS[2], ARGV[1])
end

local prefix = ARGV[8]
local namespaces = redis.call('SMEMBERS', KEYS[4])
if ARGV[5] == 'wait' then
  local rem = 0
  for _, ns in ipairs(namespaces) do
    rem = rem + redis.call('SCARD', prefix .. ':ns:' .. ns .. ':wv_queued:' .. ARGV[3])
  end
  return {'OK', prevState, tostring(rem)}
end

local limit = tonumber(ARGV[6])
local now = tonumber(ARGV[7])
local maxPending = tonumber(ARGV[9])
local maxBytes = tonumber(ARGV[10])
local reconciled = {}
local remaining = 0

for _, ns in ipairs(namespaces) do
  local qSet = prefix .. ':ns:' .. ns .. ':wv_queued:' .. ARGV[3]
  local members = redis.call('SMEMBERS', qSet)
  local touched = false
  for _, jid in ipairs(members) do
    local jk = prefix .. ':job:' .. jid
    local st = redis.call('HGET', jk, 'status')
    if st == 'PENDING' or st == 'RETRY_WAIT' or st == 'LEASED' then
      local jd = redis.call('HGET', jk, 'digest')
      if jd == def.artifactDigest then
        if #reconciled < limit then
          local pBytes = tonumber(redis.call('HGET', jk, 'payloadBytes') or '0')
          redis.call('HSET', jk, 'status', 'DEAD_LETTER', 'error', ARGV[11], 'payloadBytes', '0', 'updatedAt', tostring(now))
          redis.call('HDEL', jk, 'leaseOwner', 'leaseToken', 'leaseUntil')
          redis.call('ZREM', prefix .. ':ns:' .. ns .. ':ready', jid)
          redis.call('ZREM', prefix .. ':ns:' .. ns .. ':delayed', jid)
          redis.call('ZREM', prefix .. ':ns:' .. ns .. ':leased', jid)
          redis.call('ZADD', prefix .. ':ns:' .. ns .. ':terminal', now, jid)
          redis.call('SREM', qSet, jid)
          local nsKey = prefix .. ':ns:' .. ns .. ':state'
          local p = tonumber(redis.call('HGET', nsKey, 'pending_count') or '0')
          if p > 0 then redis.call('HSET', nsKey, 'pending_count', tostring(p - 1)) end
          local qb = tonumber(redis.call('HGET', nsKey, 'queue_bytes') or '0')
          redis.call('HSET', nsKey, 'queue_bytes', tostring(math.max(0, qb - pBytes)))
          touched = true
          table.insert(reconciled, jid)
        else
          remaining = remaining + 1
        end
      end
    else
      redis.call('SREM', qSet, jid)
    end
  end
  if touched then
    refreshAdmission(prefix .. ':ns:' .. ns .. ':state', maxPending, maxBytes)
  end
end

local out = {'OK', prevState, tostring(remaining)}
for _, jid in ipairs(reconciled) do
  table.insert(out, jid)
end
return out
`;

export const LUA_RECOVER_EXPIRED =
  REFRESH_ADMISSION_HELPER +
  `
-- KEYS[1]: leased zset, KEYS[2]: ready zset, KEYS[3]: terminal zset, KEYS[4]: ns_state hash
-- ARGV[1]: now, ARGV[2]: limit, ARGV[3]: prefix, ARGV[4]: ns, ARGV[5]: maxPending, ARGV[6]: maxBytes
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local prefix = ARGV[3]
local ns = ARGV[4]
local maxPending = tonumber(ARGV[5])
local maxBytes = tonumber(ARGV[6])

local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now - 1, 'LIMIT', 0, limit)
local recovered = 0
local unknown = 0
local dead = 0
local touched = false

for _, jid in ipairs(expired) do
  local jk = prefix .. ':job:' .. jid
  local st = redis.call('HGET', jk, 'status')
  if st == 'LEASED' or st == 'RUNNING' then
    local lu = tonumber(redis.call('HGET', jk, 'leaseUntil') or '0')
    if lu < now then
      local wasRunning = (st == 'RUNNING')
      local retrySafety = redis.call('HGET', jk, 'retrySafety') or 'unknown'
      local attempts = tonumber(redis.call('HGET', jk, 'attempts') or '0')
      local maxAttempts = tonumber(redis.call('HGET', jk, 'maxAttempts') or '1')
      local pBytes = tonumber(redis.call('HGET', jk, 'payloadBytes') or '0')
      local w = redis.call('HGET', jk, 'worker')
      local v = redis.call('HGET', jk, 'version')
      local qSet = prefix .. ':ns:' .. ns .. ':wv_queued:' .. w .. '@' .. v

      redis.call('HDEL', jk, 'leaseOwner', 'leaseToken', 'leaseUntil')
      redis.call('ZREM', KEYS[1], jid)

      if wasRunning then
        local r = tonumber(redis.call('HGET', KEYS[4], 'running_count') or '0')
        if r > 0 then redis.call('HSET', KEYS[4], 'running_count', tostring(r - 1)) end
      else
        local p = tonumber(redis.call('HGET', KEYS[4], 'pending_count') or '0')
        if p > 0 then redis.call('HSET', KEYS[4], 'pending_count', tostring(p - 1)) end
      end

      if wasRunning and retrySafety == 'unknown' then
        local errJson = cjson.encode({ code = 'LEASE_EXPIRED', message = 'Lease expired while running with unknown retry safety', retryable = false, unknownOutcome = true })
        redis.call('HSET', jk, 'status', 'UNKNOWN_OUTCOME', 'error', errJson, 'payloadBytes', '0', 'updatedAt', tostring(now))
        redis.call('ZADD', KEYS[3], now, jid)
        redis.call('SREM', qSet, jid)
        local qb = tonumber(redis.call('HGET', KEYS[4], 'queue_bytes') or '0')
        redis.call('HSET', KEYS[4], 'queue_bytes', tostring(math.max(0, qb - pBytes)))
        unknown = unknown + 1
        touched = true
      elseif wasRunning and attempts >= maxAttempts then
        local errJson = cjson.encode({ code = 'LEASE_EXPIRED', message = 'Lease expired; max attempts exhausted', retryable = false })
        redis.call('HSET', jk, 'status', 'DEAD_LETTER', 'error', errJson, 'payloadBytes', '0', 'updatedAt', tostring(now))
        redis.call('ZADD', KEYS[3], now, jid)
        redis.call('SREM', qSet, jid)
        local qb = tonumber(redis.call('HGET', KEYS[4], 'queue_bytes') or '0')
        redis.call('HSET', KEYS[4], 'queue_bytes', tostring(math.max(0, qb - pBytes)))
        dead = dead + 1
        touched = true
      else
        redis.call('HSET', jk, 'status', 'PENDING', 'availableAt', tostring(now), 'updatedAt', tostring(now))
        local prio = tonumber(redis.call('HGET', jk, 'priority') or '0')
        local created = tonumber(redis.call('HGET', jk, 'createdAt') or tostring(now))
        redis.call('ZADD', KEYS[2], (-prio * 1000000000000) + created, jid)
        redis.call('SADD', qSet, jid)
        redis.call('HINCRBY', KEYS[4], 'pending_count', 1)
        recovered = recovered + 1
      end
    end
  else
    redis.call('ZREM', KEYS[1], jid)
  end
end

if touched then
  refreshAdmission(KEYS[4], maxPending, maxBytes)
end
return {recovered, unknown, dead}
`;
