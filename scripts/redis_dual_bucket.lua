-- One Redis hash key per tenant/tier, e.g. quota:{tenant}:pro.
-- ARGV: rpm_capacity, tpm_capacity, rpm_per_second, tpm_per_second,
--       estimated_token_cost, ttl_ms. Return: allowed, retry_ms, rpm, tpm.
-- Redis TIME avoids callers selecting different wall clocks. Deployment must
-- constrain callers; a quota-changing caller can otherwise reset policy.
local rc, tc, rr, tr, cost, ttl = tonumber(ARGV[1]), tonumber(ARGV[2]),
  tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
if not rc or not tc or not rr or not tr or not cost or not ttl or
   rc < 1 or tc < 1 or rr <= 0 or tr <= 0 or cost < 1 or ttl < 1 then
  return redis.error_reply('invalid quota arguments')
end
if ttl < math.ceil(math.max(rc / rr, tc / tr) * 1000) then
  return redis.error_reply('TTL must cover full refill horizon')
end
if cost > tc then return {0, -1, 0, 0} end -- impossible request, do not retry
local nowparts = redis.call('TIME')
local now = tonumber(nowparts[1]) * 1000 + tonumber(nowparts[2]) / 1000
local old = redis.call('HMGET', KEYS[1], 'rpm', 'tpm', 'last_ms')
local last = tonumber(old[3]) or now
local effective = math.max(now, last) -- never move stored time backward
local elapsed = (effective - last) / 1000
local r = math.min(rc, (tonumber(old[1]) or rc) + elapsed * rr)
local t = math.min(tc, (tonumber(old[2]) or tc) + elapsed * tr)
local allowed, wait = 0, 0
if r >= 1 and t >= cost then
  allowed = 1
  r, t = r - 1, t - cost
else
  wait = math.ceil(math.max(0, (1-r)/rr, (cost-t)/tr) * 1000)
end
redis.call('HSET', KEYS[1], 'rpm', r, 'tpm', t, 'last_ms', effective)
redis.call('PEXPIRE', KEYS[1], ttl)
return {allowed, wait, math.floor(r), math.floor(t)}
