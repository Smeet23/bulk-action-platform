"""Per-account rate limiting: a sliding-window log weighted by batch size.

Why not a token bucket: a bucket of capacity L refilling at L/min lets up to
~2L through in one rolling minute (stored burst + refill). The brief says no
account may exceed L per minute, so we keep an exact rolling window instead.

Each grant is one ZSET entry (score = grant time ms, member = "<count>:<nonce>").
Entries are per batch, not per entity, so the set stays small (L / batch size).
The check-and-record runs as one Lua script on Redis's clock: atomic across all
workers, immune to worker clock skew.
"""

import random
import uuid

import redis.asyncio as aioredis

from app.config import Settings

# KEYS[1] window key
# ARGV: limit, window_ms, requested, nonce
# Returns 0 if granted (and recorded), else ms until enough capacity frees up.
_LUA = """
local key       = KEYS[1]
local limit     = tonumber(ARGV[1])
local window    = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local t         = redis.call('TIME')
local now       = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local entries = redis.call('ZRANGE', key, 0, -1, 'WITHSCORES')
local used = 0
for i = 1, #entries, 2 do
  used = used + tonumber(string.match(entries[i], '^(%d+):'))
end

if used + requested <= limit then
  redis.call('ZADD', key, now, requested .. ':' .. ARGV[4])
  redis.call('PEXPIRE', key, window)
  return 0
end

-- Walk oldest-first until enough would have expired.
local freed = 0
for i = 1, #entries, 2 do
  freed = freed + tonumber(string.match(entries[i], '^(%d+):'))
  if used - freed + requested <= limit then
    return math.max(tonumber(entries[i + 1]) + window - now, 1)
  end
end
return window
"""

_USAGE_LUA = """
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[1]))
local entries = redis.call('ZRANGE', KEYS[1], 0, -1)
local used = 0
for i = 1, #entries do
  used = used + tonumber(string.match(entries[i], '^(%d+):'))
end
return used
"""


class SlidingWindowRateLimiter:
    def __init__(self, redis: aioredis.Redis, settings: Settings) -> None:
        self.redis = redis
        self.settings = settings
        self._acquire = redis.register_script(_LUA)
        self._usage = redis.register_script(_USAGE_LUA)

    @staticmethod
    def key(account_id: str) -> str:
        return f"ratelimit:{account_id}"

    async def acquire(self, account_id: str, n: int) -> int:
        """Try to take `n` units for the account. Returns 0 if granted, else the
        ms to wait (with jitter, so parked batches don't all wake together)."""
        limit = self.settings.rate_limit_for(account_id)
        n = min(n, limit)  # a request larger than the limit could never succeed
        wait = int(
            await self._acquire(
                keys=[self.key(account_id)],
                args=[limit, self.settings.rate_limit_window_ms, n, uuid.uuid4().hex],
            )
        )
        if wait == 0:
            return 0
        return wait + random.randint(0, self.settings.rate_limit_jitter_ms)  # noqa: S311 (jitter, not security)

    async def usage(self, account_id: str) -> dict:
        used = int(await self._usage(keys=[self.key(account_id)], args=[self.settings.rate_limit_window_ms]))
        limit = self.settings.rate_limit_for(account_id)
        return {
            "accountId": account_id,
            "limit": limit,
            "windowSeconds": self.settings.rate_limit_window_ms / 1000,
            "used": used,
            "remaining": max(limit - used, 0),
        }
