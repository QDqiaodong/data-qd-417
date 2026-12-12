"""Analyzer side of the big bounded-mode acceptance scenario.

Runs in a fresh interpreter with -I so it never imports from cwd tricks.
Enters capture_many, reads exactly one row, then parks until the writer
signals that it has retired every window and rewritten many batches.
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from capture import Recorder

def _read_rss():
    with open('/proc/self/status') as stream:
        for line in stream:
            if line.startswith('VmRSS:'):
                return int(line.split()[1]) * 1024
    raise RuntimeError('VmRSS unavailable')


path, count, width, stride, paused, resume, done = sys.argv[1:8]
count, width, stride = int(count), int(width), int(stride)

names = [f'w{i:04d}' for i in range(count)]

recorder = Recorder(path)
with recorder.capture_many(names) as rows:
    first = next(rows)
    rss = _read_rss()
    with open(paused, 'w') as marker:
        marker.write(f'{first}\n{rss}')
    deadline = time.monotonic() + 30
    while not os.path.exists(resume):
        if time.monotonic() > deadline:
            sys.exit('writer never resumed')
        time.sleep(0.005)
    for index, row in enumerate(rows):
        name, pivot, complete, values = row
        window_index = index + 1
        expected_pivot = window_index * stride + width - 1
        if name != names[window_index] or pivot != expected_pivot:
            sys.exit(f'row mismatch at {index}: {name} {pivot} != {expected_pivot}')
        if not complete or len(values) != width:
            sys.exit(f'incomplete frozen row {name}: {complete} {len(values)}')
        first_seq = expected_pivot - (width - 1)
        expected = tuple((first_seq + k) % 65536 - 32768 for k in range(width))
        if values != expected:
            sys.exit(f'frozen values changed for {name}')
open(done, 'w').write('ok')
