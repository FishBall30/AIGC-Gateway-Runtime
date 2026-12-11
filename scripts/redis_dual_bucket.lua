-- One Redis hash key per tenant/tier, e.g. quota:{tenant}:pro.
-- ARGV: rpm_capacity, tpm_capacity, rpm_per_second, tpm_per_second,
--       estimated_token_cost, ttl_ms. Return: allowed, retry_ms, rpm, tpm.
-- Redis TIME avoids callers selecting different wall clocks. Deployment must
-- constrain callers; a quota-changing caller can otherwise reset policy.
if #KEYS ~= 1 or #ARGV ~= 6 then
  return redis.error_reply('expected one key and six arguments')
end
local function finite(x)
  return x and x == x and x ~= math.huge and x ~= -math.huge
end
local function positive_integer(x)
  return finite(x) and x >= 1 and x <= 9007199254740991 and x == math.floor(x)
end
local rc, tc, rr, tr, cost, ttl = tonumber(ARGV[1]), tonumber(ARGV[2]),
  tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
if not positive_integer(rc) or not positive_integer(tc) or not positive_integer(cost) or
   not positive_integer(ttl) or ttl > 2147483647 or
   not finite(rr) or not finite(tr) or rr <= 0 or tr <= 0 then
  return redis.error_reply('invalid quota arguments')
end
if ttl < math.ceil(math.max(rc / rr, tc / tr) * 1000) then
  return redis.error_reply('TTL must cover full refill horizon')
end
if cost > tc then return {0, -1, 0, 0} end -- impossible request, do not retry
local nowparts = redis.call('TIME')
local now = tonumber(nowparts[1]) * 1000 + tonumber(nowparts[2]) / 1000
local old = redis.call('HMGET', KEYS[1], 'rpm', 'tpm', 'last_ms')
local present = 0
for i = 1, 3 do
  if old[i] then present = present + 1 end
  if old[i] and (not finite(tonumber(old[i])) or tonumber(old[i]) < 0) then
    return redis.error_reply('corrupt bucket state')
  end
end
if present ~= 0 and present ~= 3 then
  return redis.error_reply('incomplete bucket state')
end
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
