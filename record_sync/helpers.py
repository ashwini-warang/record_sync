from datetime import datetime, timezone
import time


class ValidationError(Exception):
    pass


class SyncError(Exception):
    def __init__(self, message, retryable=False, status_code=None):
        super().__init__(message)
        self.retryable = retryable
        self.status_code = status_code


def parse_time(value):
    if not isinstance(value, str) or not value:
        raise ValidationError("expected ISO datetime string")

    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def to_time_string(value):
    if isinstance(value, str):
        value = parse_time(value)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class Clock:
    def now_ms(self):
        return int(time.monotonic() * 1000)

    def sleep(self, ms):
        time.sleep(ms / 1000)


class FixedWindowRateLimiter:
    def __init__(self, clock=None):
        self.clock = clock or Clock()
        self.calls = {}

    def acquire(self, key, limit, window_ms):
        if not limit or not window_ms:
            return 0

        bucket = self.calls.setdefault(key, [])
        waited = 0

        while True:
            now = self.clock.now_ms()
            while bucket and bucket[0] <= now - window_ms:
                bucket.pop(0)

            if len(bucket) < limit:
                bucket.append(now)
                return waited

            wait_ms = max(1, bucket[0] + window_ms - now)
            waited += wait_ms
            self.clock.sleep(wait_ms)
