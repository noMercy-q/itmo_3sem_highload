from dataclasses import dataclass

from client import RedisError


@dataclass(frozen=True)
class Decision:
    allowed: bool
    count: int
    ttl_ms: int
    error: str = ""


def rate_limit(client, script_sha, key, limit=20, window_seconds=60):
    if limit < 1 or window_seconds < 1:
        raise ValueError("limit and window must be positive")

    try:
        allowed, count, ttl = client.command("EVALSHA", script_sha, 1, key, limit, window_seconds)
        if allowed not in (0, 1) or count < 1 or ttl < 0:
            raise RedisError("invalid limiter result or missing expiry")

        return Decision(bool(allowed), count, ttl)
    except (RedisError, OSError, ValueError, TypeError) as error:
        return Decision(False, 0, -1, f"{type(error).__name__}: {error}")
