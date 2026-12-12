import ast
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from capture import Recorder, MAX_BATCH_SAMPLES, MAX_ACTIVE_WINDOWS

HELPERS = Path(__file__).parent / 'test_helpers'
ANALYZER = HELPERS / 'analyzer_acceptance.py'
CRASH_WRITER = HELPERS / 'crash_writer.py'
MEMORY_BUDGET = 16 * 1024 * 1024
DISK_BUDGET = 768 * 1024


def directory_bytes(directory):
    total = 0
    for name in os.listdir(directory):
        path = os.path.join(directory, name)
        if os.path.isfile(path):
            total += os.path.getsize(path)
    return total


def wait_for(path, timeout=10):
    deadline = time.monotonic() + timeout
    while not os.path.exists(path):
        if time.monotonic() > deadline:
            raise TimeoutError(path)
        time.sleep(0.005)


class BoundedUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'capture'

    def tearDown(self):
        self.tmp.cleanup()

    def test_capacity_bounds_and_reopen_quota(self):
        with self.assertRaises(ValueError):
            Recorder(self.path, max_samples=7)
        with self.assertRaises(ValueError):
            Recorder(self.path, max_samples=65537)
        recorder = Recorder(self.path, max_samples=8)
        with self.assertRaises(ValueError):
            Recorder(self.path, max_samples=16)
        reopened = Recorder(self.path, max_samples=8)
        self.assertEqual(reopened.max_samples, 8)
        Recorder(self.path)  # omitted argument reuses stored quota
        legacy = Path(self.tmp.name) / 'legacy'
        with self.assertRaises(RuntimeError):
            with Recorder(legacy).capture_many(['x']) as rows:
                pass

    def test_recycle_oldest_unprotected_and_capacity_error(self):
        recorder = Recorder(self.path, max_samples=8)
        with recorder.batch() as editor:
            for seq in range(8):
                editor.feed(seq, seq * 10)
            editor.trigger('keep', 3, 1, 0)  # protects 2,3
        # The ring is full; the next feed recycles the oldest unprotected seq.
        with recorder.batch() as editor:
            editor.feed(8, 80)
            editor.feed(9, 90)
        self.assertEqual(recorder.capture('keep'), (3, True, (20, 30)))
        with recorder.batch() as editor:
            editor.trigger('late', 8, 2, 0)  # {6,7,8} all retained
        self.assertEqual(recorder.capture('late'), (8, True, (60, 70, 80)))
        # Retained {2..9}, protected {2,3,6,7,8}: only two recyclable slots.
        # A window promising five future coordinates cannot be honoured.
        with self.assertRaisesRegex(ValueError, 'capacity'):
            with recorder.batch() as editor:
                editor.trigger('grow', 9, 0, 5)
        # Existing windows survive the rejected batch.
        self.assertEqual(recorder.capture('keep'), (3, True, (20, 30)))
        self.assertEqual(recorder.capture('late'), (8, True, (60, 70, 80)))

    def test_release_frees_protection_and_name_can_be_reregistered(self):
        recorder = Recorder(self.path, max_samples=8)
        with recorder.batch() as editor:
            for seq in range(4):
                editor.feed(seq, seq + 1)
            editor.trigger('a', 1, 1, 1)
        with self.assertRaises(KeyError):
            with recorder.batch() as editor:
                editor.release('ghost')
        with recorder.batch() as editor:
            editor.release('a')
            for seq in range(4, 7):
                editor.feed(seq, seq + 1)
        with self.assertRaises(KeyError):
            recorder.capture('a')
        with recorder.batch() as editor:
            editor.trigger('a', 6, 1, 0)
        self.assertEqual(recorder.capture('a'), (6, True, (6, 7)))

    def test_expired_has_priority_but_missing_pivot_keeps_legacy_wording(self):
        recorder = Recorder(self.path, max_samples=8)
        with recorder.batch() as editor:
            for seq in range(8):
                editor.feed(seq, seq)
        with self.assertRaisesRegex(ValueError, 'pivot'):
            with recorder.batch() as editor:
                editor.trigger('a', 99, 0, 0)
        with recorder.batch() as editor:
            editor.trigger('guard', 7, 0, 0)
            for seq in range(8, 11):
                editor.feed(seq, seq)  # recycles 0,1,2; retained {3..10}
        # Pivot is still present, but the pre-window crosses a recycled gap.
        with self.assertRaisesRegex(ValueError, 'expired'):
            with recorder.batch() as editor:
                editor.trigger('b', 3, 3, 0)  # needs recycled seqs 0,1,2
        # A capacity breach on the same attempt must not mask 'expired'.
        with self.assertRaisesRegex(ValueError, 'expired'):
            with recorder.batch() as editor:
                editor.trigger('b', 3, 3, 256)

    def test_batch_limits_and_retry_rules(self):
        recorder = Recorder(self.path, max_samples=64)
        with self.assertRaises(ValueError):
            with recorder.batch() as editor:
                for seq in range(MAX_BATCH_SAMPLES + 1):
                    editor.feed(seq, seq)
        with recorder.batch() as editor:
            for seq in range(MAX_BATCH_SAMPLES):
                editor.feed(seq, seq)
        with self.assertRaises(ValueError):
            with recorder.batch() as editor:
                editor.feed(255, 1)  # next must be 256
        with recorder.batch() as editor:
            editor.trigger('same', 200, 2, 2)
            editor.trigger('same', 200, 2, 2)  # idempotent retry
        self.assertEqual(recorder.capture('same'),
                         (200, True, (198, 199, 200, 201, 202)))
        # A differing retry is rejected even when the window is still partial.
        with self.assertRaisesRegex(ValueError, 'differs'):
            with recorder.batch() as editor:
                editor.trigger('same', 200, 2, 3)
        self.assertEqual(recorder.capture('same'),
                         (200, True, (198, 199, 200, 201, 202)))

    def test_active_window_limit(self):
        recorder = Recorder(self.path, max_samples=65536)
        needed = MAX_ACTIVE_WINDOWS + 2
        seq = 0
        while seq < needed:
            with recorder.batch() as editor:
                for _ in range(min(MAX_BATCH_SAMPLES, needed - seq)):
                    editor.feed(seq, seq)
                    seq += 1
        with self.assertRaises(ValueError):
            with recorder.batch() as editor:
                for index in range(MAX_ACTIVE_WINDOWS + 1):
                    editor.trigger(f't{index:04d}', index + 1, 0, 0)
        # The whole batch rolled back: no window exists.
        with self.assertRaises(KeyError):
            recorder.capture('t0000')

    def test_capture_many_contract(self):
        recorder = Recorder(self.path, max_samples=16)
        with recorder.batch() as editor:
            for seq in range(6):
                editor.feed(seq, seq * 100)
            editor.trigger('a', 2, 1, 2)
            editor.trigger('b', 3, 0, 1)
        with recorder.capture_many(['b', 'a']) as rows:
            self.assertEqual(list(rows), [
                ('b', 3, True, (300, 400)),
                ('a', 2, True, (100, 200, 300, 400)),
            ])
        # Recycling the tail shortens the readable prefix without deleting
        # the trigger definition; the guard keeps seq 0 alive.
        with recorder.batch() as editor:
            editor.trigger('guard', 0, 0, 0)
            for seq in range(6, 10):
                editor.feed(seq, seq * 100)
        self.assertEqual(recorder.capture('a'),
                         (2, True, (100, 200, 300, 400)))
        self.assertEqual(recorder.capture('guard'), (0, True, (0,)))
        with self.assertRaises(ValueError):
            with recorder.capture_many([]) as rows:
                pass
        with self.assertRaises(ValueError):
            with recorder.capture_many(['a', 'a']) as rows:
                pass
        with self.assertRaises(KeyError):
            with recorder.capture_many(['a', 'nope']) as rows:
                pass

    def test_capture_many_freeze_survives_reuse_in_same_process(self):
        recorder = Recorder(self.path, max_samples=8)
        with recorder.batch() as editor:
            for seq in range(4):
                editor.feed(seq, seq)
            editor.trigger('a', 2, 1, 1)
        with recorder.capture_many(['a']) as rows:
            first = next(rows)
            with recorder.batch() as editor:
                editor.release('a')
                for seq in range(4, 8):
                    editor.feed(seq, seq)
                editor.trigger('a', 7, 1, 0)
            self.assertEqual(first, ('a', 2, True, (1, 2, 3)))
            self.assertEqual(recorder.capture('a'), (7, True, (6, 7)))

    def test_failed_batch_changes_nothing(self):
        recorder = Recorder(self.path, max_samples=8)
        with recorder.batch() as editor:
            for seq in range(8):
                editor.feed(seq, seq)
        # Pin every retained coordinate so nothing is recyclable.
        with recorder.batch() as editor:
            for seq in range(8):
                editor.trigger(f'p{seq}', seq, 0, 0)
        # A window reaching beyond the retained set cannot fit anywhere.
        with self.assertRaisesRegex(ValueError, 'capacity'):
            with recorder.batch() as editor:
                editor.trigger('b', 7, 0, 1)  # would commit coordinate 8
        # Nothing moved: trigger set, ring generation and progress all unchanged.
        for seq in range(8):
            self.assertEqual(recorder.capture(f'p{seq}'), (seq, True, (seq,)))
        with self.assertRaises(KeyError):
            recorder.capture('b')
        with recorder.batch() as editor:
            editor.feed(8, 8)  # next seq is still 8; this batch is fine
        self.assertEqual(recorder.capture('p0'), (0, True, (0,)))

    def test_legacy_store_remains_unbounded_sqlite(self):
        legacy = Path(self.tmp.name) / 'legacy'
        recorder = Recorder(legacy)
        with recorder.batch() as editor:
            for seq in range(856):
                editor.feed(seq, seq)
            editor.trigger('old', 599, 256, 256)
        pivot, complete, values = recorder.capture('old')
        self.assertEqual((pivot, complete), (599, True))
        self.assertEqual(len(values), 513)
        self.assertEqual(values[0], 343)
        with sqlite3.connect(legacy) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM samples').fetchone()[0], 856)


class BoundedAcceptanceTests(unittest.TestCase):
    def test_two_thousand_windows_ring_disk_and_memory_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'waveforms'
            count, width, stride, capacity = 2048, 513, 1, 4096
            recorder = Recorder(path, max_samples=capacity)
            total = (count - 1) * stride + width
            seq = 0
            while seq < total:
                with recorder.batch() as editor:
                    for _ in range(min(MAX_BATCH_SAMPLES, total - seq)):
                        editor.feed(seq, seq % 65536 - 32768)
                        seq += 1
            with recorder.batch() as editor:
                for index in range(count):
                    pivot = index * stride + (width - 1)
                    editor.trigger(f'w{index:04d}', pivot, width - 1, 0)
            with recorder.capture_many([f'w{i:04d}' for i in range(count)]) as probe:
                for window in probe:
                    name, pivot, complete, values = window
            self.assertTrue(complete)

            paused = Path(tmp) / 'paused'
            resume = Path(tmp) / 'resume'
            done = Path(tmp) / 'done'
            analyzer = subprocess.Popen(
                [sys.executable, '-I', str(ANALYZER), str(path), str(count),
                 str(width), str(stride), str(paused), str(resume), str(done)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            wait_for(paused)
            lines = paused.read_text().splitlines()
            first = ast.literal_eval(lines[0])
            baseline_rss = int(lines[1])
            self.assertEqual(first[0], 'w0000')
            self.assertTrue(first[2])
            self.assertEqual(len(first[3]), width)
            self.assertEqual(first[3],
                             tuple(k % 65536 - 32768 for k in range(width)))

            with recorder.batch() as editor:
                for index in range(count):
                    editor.release(f'w{index:04d}')
            start = (count - 1) * stride + width
            for batch_index in range(128):
                with recorder.batch() as editor:
                    for offset in range(MAX_BATCH_SAMPLES):
                        seq = start + batch_index * MAX_BATCH_SAMPLES + offset
                        editor.feed(seq, seq % 65536 - 32768)
                used = directory_bytes(tmp)
                self.assertLessEqual(
                    used, DISK_BUDGET,
                    f'batch {batch_index} uses {used} bytes')
            new_pivot = start + 128 * MAX_BATCH_SAMPLES - 1
            with recorder.batch() as editor:
                editor.trigger('w0000', new_pivot, 512, 0)
            self.assertEqual(recorder.capture('w0000'),
                             (new_pivot, True,
                              tuple(seq % 65536 - 32768
                                    for seq in range(new_pivot - 512, new_pivot + 1))))

            # Analyzer's resident growth while parked, then let it finish.
            status = Path('/proc') / str(analyzer.pid) / 'status'
            peak = baseline_rss
            for _ in range(10):
                for line in status.read_text().splitlines():
                    if line.startswith('VmRSS:'):
                        peak = max(peak, int(line.split()[1]) * 1024)
                time.sleep(0.02)
            self.assertLessEqual(peak - baseline_rss, MEMORY_BUDGET)
            resume.write_text('go')
            stdout, stderr = analyzer.communicate(timeout=30)
            self.assertEqual(analyzer.returncode, 0, stderr.decode())
            wait_for(done)
            self.assertEqual(done.read_text(), 'ok')

            # Only one generation remains in the directory after cleanup.
            ring_files = [n for n in os.listdir(tmp) if n.endswith('.dat')]
            self.assertEqual(len(ring_files), 1)
            tmp_files = [n for n in os.listdir(tmp) if n.endswith('.tmp')]
            self.assertEqual(tmp_files, [])

    def test_capacity_eight_overlap_crash_and_retire_contract(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'waveforms'
            recorder = Recorder(path, max_samples=8)
            with recorder.batch() as editor:
                for seq in range(9):
                    editor.feed(seq, seq * 10)
                editor.trigger('w0', 5, 4, 0)  # 1..5
                editor.trigger('w1', 6, 3, 0)  # 3..6
                editor.trigger('w2', 8, 4, 0)  # 4..8
            # Union {1..8} is exactly 8 coordinates; seq 0 gets recycled.
            with self.assertRaisesRegex(ValueError, 'capacity'):
                with recorder.batch() as editor:
                    editor.feed(9, 90)  # feed the new coordinate first ...
                    editor.trigger('w3', 9, 0, 0)  # ... then try to commit it
            with self.assertRaisesRegex(ValueError, 'expired'):
                with recorder.batch() as editor:
                    editor.trigger('w4', 1, 1, 0)  # needs recycled seq 0

            writer = subprocess.run(
                [sys.executable, '-I', str(CRASH_WRITER), str(path), '78'],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            self.assertEqual(writer.returncode, 78)

            reopened = Recorder(path, max_samples=8)
            self.assertEqual(reopened.capture('w0'),
                             (5, True, (10, 20, 30, 40, 50)))
            with self.assertRaises(ValueError):
                with reopened.batch() as editor:
                    editor.feed(8, 80)  # progress resumes at seq 9
            with reopened.batch() as editor:
                editor.feed(9, 90)
            self.assertEqual(reopened.capture('w1'),
                             (6, True, (30, 40, 50, 60)))
            self.assertEqual(reopened.capture('w2'),
                             (8, True, (40, 50, 60, 70, 80)))

            with reopened.batch() as editor:
                editor.release('w0')
            with self.assertRaises(KeyError):
                reopened.capture('w0')
            # The other two windows still deliver their full waveforms.
            self.assertEqual(reopened.capture('w1'),
                             (6, True, (30, 40, 50, 60)))
            self.assertEqual(reopened.capture('w2'),
                             (8, True, (40, 50, 60, 70, 80)))


if __name__ == '__main__':
    unittest.main(verbosity=2)
