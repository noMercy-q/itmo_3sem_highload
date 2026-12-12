import hashlib
import io
import os
import shutil
import subprocess
import tempfile
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'hadoop'))
from aggregate import aggregate
from events import parse_event
from fsck import fsck_stats
from generate import generate
from mapper import map_events
from verify import extract_counters, verify


class PipelineTests(unittest.TestCase):
    def test_decimal_cents_are_exact_and_bad_rows_counted(self):
        source = io.StringIO(
            '1,1,purchase,2026-01-01T00:00:00Z,0.10\n'
            '2,2,purchase,2026-01-01T00:00:00Z,0.20\n'
            'broken,row\n'
        )
        mapped, counters = io.StringIO(), io.StringIO()
        map_events(source, mapped, counters)

        reduced = io.StringIO()
        aggregate(io.StringIO(mapped.getvalue()), reduced)

        self.assertEqual(reduced.getvalue(), 'purchase\t2\t30\n')
        self.assertEqual(counters.getvalue(), 'reporter:counter:HW4,BadRows,1\n')

    def test_streaming_imports_across_separate_cache_directories(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            work = base / 'task-cwd'
            work.mkdir()

            for name in ('mapper.py', 'events.py'):
                cache = base / (name + '-cache')
                cache.mkdir()
                target = cache / name
                shutil.copy2(ROOT / 'hadoop' / name, target)
                (work / name).symlink_to(target)

            result = subprocess.run(
                ['python3', 'mapper.py'], cwd=work,
                env={**os.environ, 'PYTHONPATH': '.'},
                input='1,1,purchase,2026-01-01T00:00:00Z,0.10\n',
                capture_output=True, text=True, check=False,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, 'purchase\t1\t10\n')

    def test_invalid_event_fields(self):
        valid = ['1', '1', 'purchase', '2026-01-01T00:00:00Z', '1.00']

        for field, value in (
            (0, '0'), (0, '¹'), (1, '100001'), (1, '-1'),
            (2, 'unknown'), (3, '2026-02-30T00:00:00Z'),
            (3, '2026-01-01'), (4, 'NaN'), (4, '1.001'), (4, '-1.00'),
        ):
            with self.subTest(field=field, value=value):
                fields = valid.copy()
                fields[field] = value
                with self.assertRaises(ValueError):
                    parse_event(','.join(fields))

    def test_combiner_may_run_zero_once_or_multiple_times(self):
        chunks = [
            io.StringIO('click\t1\t0\npurchase\t1\t10\npurchase\t1\t20\n'),
            io.StringIO('click\t1\t0\npurchase\t1\t70\n'),
        ]
        combined = []
        raw = []

        for chunk in chunks:
            raw.extend(chunk.getvalue().splitlines())
            result = io.StringIO()
            aggregate(chunk, result)
            combined.extend(result.getvalue().splitlines())

        expected = io.StringIO()
        aggregate(io.StringIO('\n'.join(sorted(raw)) + '\n'), expected)
        once = io.StringIO()
        aggregate(io.StringIO('\n'.join(sorted(combined)) + '\n'), once)
        twice = io.StringIO()
        aggregate(io.StringIO(once.getvalue()), twice)

        self.assertEqual(expected.getvalue(), once.getvalue())
        self.assertEqual(expected.getvalue(), twice.getvalue())
        self.assertEqual(expected.getvalue(), 'click\t2\t0\npurchase\t3\t100\n')

    def test_generator_manifest_agrees_with_independent_mapper(self):
        stream = io.BytesIO()
        manifest = generate(700000, stream)
        payload = stream.getvalue()

        self.assertGreaterEqual(len(payload), 700000)
        self.assertLess(len(payload), 700100)
        self.assertGreater(manifest['bad_rows'], 0)
        self.assertEqual(manifest['sha256'], hashlib.sha256(payload).hexdigest())

        mapped, counters = io.StringIO(), io.StringIO()
        map_events(io.StringIO(payload.decode()), mapped, counters)
        totals = {}

        for line in mapped.getvalue().splitlines():
            kind, count, cents = line.split('\t')
            entry = totals.setdefault(kind, {'count': 0, 'cents': 0})
            entry['count'] += int(count)
            entry['cents'] += int(cents)

        self.assertEqual(totals, manifest['totals'])
        self.assertEqual(len(counters.getvalue().splitlines()), manifest['bad_rows'])

    def test_counter_parser_uses_final_counters_and_rejects_mismatch(self):
        counters = extract_counters(
            ' Map output records=3\n Map output records=20\n'
            ' Reduce input records=20\n BadRows=2\n'
        )
        manifest = {
            'valid_rows': 20,
            'bad_rows': 2,
            'totals': {'click': {'count': 20, 'cents': 0}},
        }
        verify(manifest, manifest['totals'], counters, False)

        counters['BadRows'] = 1
        with self.assertRaises(ValueError):
            verify(manifest, manifest['totals'], counters, False)

    def test_fsck_parser_requires_real_metrics(self):
        output = (
            'Status: HEALTHY\nTotal blocks (validated): 7\n'
            'Under-replicated blocks: 7\nMissing blocks: 0\nCorrupt blocks: 0\n'
        )
        self.assertEqual(
            fsck_stats(output),
            {'blocks': 7, 'under_replicated': 7, 'missing': 0, 'corrupt': 0, 'healthy': True},
        )

        with self.assertRaises(ValueError):
            fsck_stats('Status: HEALTHY')


if __name__ == '__main__':
    unittest.main()
