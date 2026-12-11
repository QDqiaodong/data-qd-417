from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import unittest
from capture import Recorder
from demo import main


class CaptureTests(unittest.TestCase):
    def test_resume_after_process_exit(self):
        main()

    def test_concurrent_duplicate_sequence_commits_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            recorder = Recorder(Path(tmp) / 'capture')
            def submit(value):
                try:
                    with recorder.batch() as editor:
                        editor.feed(0, value)
                        editor.trigger('first', 0, 0, 0)
                    return value
                except ValueError:
                    return None
            with ThreadPoolExecutor(max_workers=2) as pool:
                accepted = list(pool.map(submit, (5, 8)))
            self.assertEqual(accepted.count(None), 1)
            self.assertEqual(recorder.capture('first'), (0, True, tuple(v for v in accepted if v is not None)))

    def test_bad_trigger_retry_rolls_back_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            recorder = Recorder(Path(tmp) / 'capture')
            with recorder.batch() as editor:
                editor.feed(0, 5)
                editor.trigger('first', 0, 0, 1)
            with self.assertRaisesRegex(ValueError, 'differs'), recorder.batch() as editor:
                editor.feed(1, 7)
                editor.trigger('first', 0, 0, 2)
            self.assertEqual(recorder.capture('first'), (0, False, (5,)))
