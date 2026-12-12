"""Writer side of the crash-recovery scenario: exit inside an open batch."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from capture import Recorder

path, exit_code = sys.argv[1], int(sys.argv[2])
recorder = Recorder(path)
with recorder.batch() as editor:
    editor.release('w0')
    editor.feed(9, 900)
    os._exit(exit_code)
