from pathlib import Path
import struct
import tempfile
import tracemalloc
import unittest
import zlib

from capture import Recorder, open_archive, ARCHIVE_BODY, ARCHIVE_WINDOW

WIDTH = ARCHIVE_WINDOW


class Sink:
    """A sink that accepts at most ``limit`` bytes per call."""

    def __init__(self, limit=None):
        self.data = bytearray()
        self.limit = limit
        self.calls = 0

    def write(self, data):
        self.calls += 1
        if self.limit is not None:
            data = data[:self.limit]
        self.data += bytes(data)
        return len(data)


class Source:
    """A source that returns at most ``step`` bytes per short read."""

    def __init__(self, data, step=6):
        self.data = data
        self.pos = 0
        self.step = step

    def read(self, count):
        count = min(count, self.step, len(self.data) - self.pos)
        chunk = self.data[self.pos:self.pos + count]
        self.pos += count
        return chunk


def value(seq):
    return (seq * 37 + 11) % 2000 - 1000


def window(pivot):
    return tuple(value(seq) for seq in range(pivot - 512, pivot + 513))


def record_start(data):
    rows, columns = data[4], data[5]
    return 4 + 2 + rows * columns * 48 + 4, rows * columns, rows, columns


def damage(data, positions):
    data = bytearray(data)
    start, _, _, _ = record_start(data)
    for position in positions:
        data[start + position * (ARCHIVE_BODY + 4)] ^= 0xff
    return bytes(data)


class ArchiveUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'store'

    def build(self, count, stride=1, cap=65536):
        recorder = Recorder(self.path, max_samples=cap)
        pivots = [512 + index * stride for index in range(count)]
        total = pivots[-1] + 513
        seq = 0
        while seq < total:
            with recorder.batch() as editor:
                for _ in range(min(256, total - seq)):
                    editor.feed(seq, value(seq))
                    seq += 1
        with recorder.batch() as editor:
            for index, pivot in enumerate(pivots):
                editor.trigger(f'w{index:04d}', pivot, 512, 512)
        return recorder, pivots

    def test_archive_roundtrip_through_trickling_sink_and_short_source(self):
        recorder, pivots = self.build(16)
        names = [f'w{index:04d}' for index in range(16)]
        sink = Sink(limit=5)
        self.assertEqual(recorder.archive(names, 4, sink), 16)
        self.assertGreater(sink.calls, 1)
        with open_archive(Source(bytes(sink.data), step=3)) as volume:
            for index in range(16):
                self.assertEqual(volume.wave(index), window(pivots[index]))

    def test_archive_rejects_bad_shape_and_windows_without_writing(self):
        recorder, pivots = self.build(8)
        with recorder.batch() as editor:
            editor.trigger('odd', pivots[3], 511, 512)
            editor.trigger('short', pivots[3], 0, 512)
        names = [f'w{index:04d}' for index in range(8)]
        for rows in (1, 65, 0, True, '4'):
            sink = Sink()
            with self.assertRaises(ValueError):
                recorder.archive(names, rows, sink)
            self.assertEqual(sink.data, b'')
        sink = Sink()
        with self.assertRaises(ValueError):
            recorder.archive(names[:-1], 4, sink)  # 7 is not a rectangle
        self.assertEqual(sink.data, b'')
        sink = Sink()
        with self.assertRaises(KeyError):
            recorder.archive(['w0000', 'ghost', 'w0002', 'w0003'], 2, sink)
        self.assertEqual(sink.data, b'')
        for bad in (['w0000', 'odd', 'w0002', 'w0003'],
                    ['w0000', 'short', 'w0002', 'w0003']):
            sink = Sink()
            with self.assertRaises(ValueError):
                recorder.archive(bad, 2, sink)
            self.assertEqual(sink.data, b'')

    def test_archive_snapshot_survives_retire_and_reuse(self):
        recorder, pivots = self.build(4, cap=8192)
        names = [f'w{index:04d}' for index in range(4)]

        class PausingSink(Sink):
            def __init__(sink):
                super().__init__(limit=1024)
                sink.paused = False

            def write(sink, data):
                if not sink.paused:
                    sink.paused = True
                    with recorder.batch() as editor:
                        for name in names:
                            editor.release(name)
                        next_seq = pivots[-1] + 513
                        for index in range(4):
                            editor.feed(next_seq + index, 7)
                        editor.trigger('w0000', next_seq + 3, 512, 512)
                return super().write(data)

        sink = PausingSink()
        recorder.archive(names, 2, sink)
        with open_archive(Source(bytes(sink.data))) as volume:
            self.assertEqual(volume.wave(0), window(pivots[0]))
            self.assertEqual(volume.wave(3), window(pivots[3]))

    def test_open_rejects_invalid_truncated_and_padded_volumes(self):
        recorder, _ = self.build(4)
        names = [f'w{index:04d}' for index in range(4)]
        sink = Sink()
        recorder.archive(names, 2, sink)
        good = bytes(sink.data)
        for bad in (
                b'X' + good[1:],
                good[:-1],
                good + b'\0',
                good[:4] + bytes([3]) + good[5:],
        ):
            with self.assertRaisesRegex(ValueError, 'archive'):
                open_archive(Source(bad))

    def test_record_loss_is_relative_and_contradictions_are_rejected(self):
        recorder, pivots = self.build(4)
        names = [f'w{index:04d}' for index in range(4)]
        sink = Sink()
        recorder.archive(names, 2, sink)
        good = bytes(sink.data)
        start, count, rows, columns = record_start(good)
        # Lose wave 1, row 0's check, and column 1's check.
        data = damage(good, [1, count + 0, count + rows + 1])
        with open_archive(Source(data)) as volume:
            self.assertIsNone(volume.wave(1))
            self.assertEqual(volume.wave(0), window(pivots[0]))
            self.assertEqual(volume.wave(2), window(pivots[2]))
        # A forged check whose CRC is valid must be caught as a contradiction.
        forged = bytearray(good)
        offset = start + (count + 1) * (ARCHIVE_BODY + 4)
        blob = bytes([0x55] * ARCHIVE_BODY)
        forged[offset:offset + ARCHIVE_BODY] = blob
        forged[offset + ARCHIVE_BODY:offset + ARCHIVE_BODY + 4] = struct.pack(
            '<I', zlib.crc32(blob) & 0xffffffff)
        with self.assertRaisesRegex(ValueError, 'archive'):
            open_archive(Source(bytes(forged)))

    def test_stack_selection_errors_do_not_poison_the_volume(self):
        recorder, pivots = self.build(6, stride=600, cap=8192)
        names = [f'w{index:04d}' for index in range(6)]
        sink = Sink()
        recorder.archive(names, 3, sink)
        with open_archive(Source(bytes(sink.data))) as volume:
            for k in (0, 2, 32, '3', True):
                with self.assertRaisesRegex(ValueError, 'selection'):
                    volume.stack([1] * 6, k)
            with self.assertRaisesRegex(ValueError, 'selection'):
                volume.stack([0] * 6, 1)
            with self.assertRaisesRegex(ValueError, 'selection'):
                volume.stack([1] * 5, 1)
            with self.assertRaisesRegex(ValueError, 'selection'):
                volume.stack([1] * 6, 5)  # only 3 can coexist at stride 600
            chosen, _ = volume.stack([1] * 6, 3)
            self.assertEqual(len(chosen), 3)
            self.assertEqual(len({pivots[i] for i in chosen}), 3)

    def test_partially_damaged_rectangle_recovers_one_window(self):
        pivots = {2: 512, 6: 1600, 3: 2688, 7: 1056, 8: 3800}
        weights = {2: 7, 6: 9, 3: 10, 7: 14, 8: 1}
        recorder = Recorder(self.path, max_samples=65536)
        cells = [5001 + 700 * index for index in range(16)]
        for cell, pivot in pivots.items():
            cells[cell] = pivot
        total = max(cells) + 513
        seq = 0
        while seq < total:
            with recorder.batch() as editor:
                for _ in range(min(256, total - seq)):
                    editor.feed(seq, value(seq))
                    seq += 1
        with recorder.batch() as editor:
            for index, pivot in enumerate(cells):
                editor.trigger(f'w{index:02d}', pivot, 512, 512)
        sink = Sink()
        recorder.archive([f'w{index:02d}' for index in range(16)], 4, sink)
        good = bytes(sink.data)
        start, count, rows, columns = record_start(good)
        lost = [0, 1, 4, 5, 6, 10, 11, 14, 15]
        weighted = [1] * 16
        for index, weight in weights.items():
            weighted[index] = weight
        first = damage(good, lost + [count + 2])
        with open_archive(Source(first)) as volume:
            self.assertEqual(volume.wave(6), window(cells[6]))
            chosen, median = volume.stack(weighted, 3)
            self.assertEqual(chosen, (2, 6, 3))
            self.assertEqual(median, self.expected_median(cells, chosen))
        second = damage(good, lost + [count + 2, count + 0])
        with open_archive(Source(second)) as volume:
            self.assertIsNone(volume.wave(6))
            chosen, median = volume.stack(weighted, 3)
            self.assertEqual(chosen, (7, 3, 8))
            self.assertEqual(median, self.expected_median(cells, chosen))

    @staticmethod
    def expected_median(cells, chosen):
        return tuple(sorted(value(cells[index] - 512 + offset)
                            for index in chosen)[1]
                     for offset in range(WIDTH))


class ArchiveAcceptanceTests(unittest.TestCase):
    def test_large_damaged_volume_memory_budget(self):
        rows, columns = 32, 64
        count = rows * columns
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'store'
            recorder = Recorder(path, max_samples=65536)
            pivots = [512 + 16 * index for index in range(count)]
            total = pivots[-1] + 513
            seq = 0
            while seq < total:
                with recorder.batch() as editor:
                    for _ in range(min(256, total - seq)):
                        editor.feed(seq, value(seq))
                        seq += 1
            with recorder.batch() as editor:
                for index, pivot in enumerate(pivots):
                    editor.trigger(f'w{index:04d}', pivot, 512, 512)
            sink = Sink()
            recorder.archive([f'w{index:04d}' for index in range(count)],
                             rows, sink)
            damaged_source = self.damaged(bytes(sink.data), rows, columns)
            weights = [1] * count
            weights[3] = 5
            del recorder, sink

        tracemalloc.start()
        base = tracemalloc.get_traced_memory()[0]
        with open_archive(Source(damaged_source, step=13)) as volume:
            self.assertEqual(len(volume.wave(5 * columns + 60)), WIDTH)
            chosen, median = volume.stack(weights, 31)
            self.assertEqual(len(chosen), 31)
            self.assertEqual(len(median), WIDTH)
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        self.assertLessEqual(peak - base, 3 * 1024 * 1024)
        ordered = sorted(chosen, key=lambda index: pivots[index])
        self.assertEqual(tuple(ordered), chosen)
        for left, right in zip(chosen, chosen[1:]):
            self.assertGreater(pivots[right] - pivots[left], WIDTH - 1)

    @staticmethod
    def damaged(data, rows, columns):
        lost = set()
        for row in range(16):
            for column in range(32):
                lost.add(row * columns + column)
        for row in range(16, 32):
            for column in range(32, 64):
                lost.add(row * columns + column)
        lost.add(5 * columns + 60)  # one more window, still recoverable
        start, _, _, _ = record_start(data)
        data = bytearray(data)
        for position in lost:
            data[start + position * (ARCHIVE_BODY + 4)] ^= 0xff
        return bytes(data)


if __name__ == '__main__':
    unittest.main(verbosity=2)
