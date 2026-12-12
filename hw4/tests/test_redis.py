import io
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'redis'))
from client import Redis, RedisError
from limiter import rate_limit
from load import percentile


class StubClient:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    def command(self, *args):
        self.calls.append(args)
        if self.error:
            raise self.error

        return self.result


class RedisTests(unittest.TestCase):
    def test_allow_and_deny_at_boundary(self):
        for count, allowed in ((20, 1), (21, 0)):
            client = StubClient([allowed, count, 59000])
            decision = rate_limit(client, 'sha', 'user:1')
            self.assertEqual(decision.allowed, bool(allowed))
            self.assertEqual(decision.count, count)
            self.assertFalse(decision.error)
            self.assertEqual(client.calls, [('EVALSHA', 'sha', 1, 'user:1', 20, 60)])

    def test_redis_errors_fail_closed_without_retry(self):
        for error in (
            RedisError('OOM command not allowed'),
            RedisError('NOSCRIPT'),
            OSError('connection lost'),
        ):
            with self.subTest(error=error):
                client = StubClient(error=error)
                decision = rate_limit(client, 'sha', 'user:1')
                self.assertFalse(decision.allowed)
                self.assertTrue(decision.error)
                self.assertEqual(len(client.calls), 1)

    def test_missing_ttl_fails_closed(self):
        decision = rate_limit(StubClient([1, 1, -1]), 'sha', 'user:1')
        self.assertFalse(decision.allowed)
        self.assertIn('missing expiry', decision.error)

    def test_resp2_nested_values(self):
        client = object.__new__(Redis)
        client.reader = io.BytesIO(b'*4\r\n:1\r\n$3\r\nfoo\r\n$-1\r\n+OK\r\n')
        self.assertEqual(client._read(), [1, 'foo', None, 'OK'])

    def test_resp_error_and_truncation(self):
        for response in (b'-OOM memory limit\r\n', b'$8\r\nshort', b''):
            client = object.__new__(Redis)
            client.reader = io.BytesIO(response)
            with self.assertRaises(RedisError):
                client._read()

    def test_nearest_rank_percentiles(self):
        self.assertEqual(percentile(list(range(1, 101)), .50), 50)
        self.assertEqual(percentile(list(range(1, 101)), .95), 95)
        self.assertEqual(percentile(list(range(1, 101)), .99), 99)


if __name__ == '__main__':
    unittest.main()
