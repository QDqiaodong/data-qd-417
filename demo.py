import os
from pathlib import Path
import subprocess
import sys
import tempfile
from capture import Recorder


def main():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / 'waveforms'
        store = Recorder(path)
        with store.batch() as editor:
            for seq in range(5):
                editor.feed(seq, seq * 2)
            editor.trigger('early', 3, 2, 2)
            editor.trigger('late', 4, 1, 2)
        child = subprocess.run([sys.executable, '-B', __file__, 'interrupt', str(path)], timeout=5)
        assert child.returncode == 78
        store = Recorder(path)
        assert store.capture('early') == (3, False, (2, 4, 6, 8))
        with store.batch() as editor:
            editor.feed(5, 10)
            editor.feed(6, 12)
        assert store.capture('early') == (3, True, (2, 4, 6, 8, 10))
        assert store.capture('late') == (4, True, (6, 8, 10, 12))
        print('Exit 78 preserved pending windows; two overlapping captures completed on restart')


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'interrupt':
        with Recorder(sys.argv[2]).batch() as editor:
            editor.feed(5, 99)
            os._exit(78)
    else:
        main()
