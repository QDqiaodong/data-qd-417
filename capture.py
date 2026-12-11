"""Durable pre/post-trigger waveform windows with overlapping sample reuse."""
from contextlib import closing, contextmanager
import re
import sqlite3

LIMIT = 2**63 - 1


class Recorder:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS samples(seq INTEGER PRIMARY KEY, value INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS triggers(name TEXT PRIMARY KEY, pivot INTEGER, pre INTEGER, post INTEGER);
            ''')

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def batch(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield Editor(db)

    def capture(self, name):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN')
            row = db.execute('SELECT pivot,pre,post FROM triggers WHERE name=?', (name,)).fetchone()
            if row is None:
                raise KeyError(name)
            pivot, pre, post = row
            values = tuple(n for n, in db.execute('SELECT value FROM samples WHERE seq BETWEEN ? AND ? ORDER BY seq',
                                                  (pivot - pre, pivot + post)))
            return pivot, len(values) == pre + post + 1, values


class Editor:
    def __init__(self, db):
        self.db = db

    def feed(self, seq, value):
        if type(seq) is not int or not 0 <= seq <= LIMIT or type(value) is not int or not -32768 <= value <= 32767:
            raise ValueError('invalid sample')
        (last,) = self.db.execute('SELECT coalesce(max(seq),-1) FROM samples').fetchone()
        if seq != last + 1:
            raise ValueError('sample index is not contiguous')
        self.db.execute('INSERT INTO samples VALUES (?,?)', (seq, value))

    def trigger(self, name, pivot, pre, post):
        if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,40}', name):
            raise ValueError('invalid trigger name')
        if any(type(n) is not int for n in (pivot, pre, post)) or not (0 <= pre <= 256 and 0 <= post <= 256
                                                                      and 0 <= pivot - pre and pivot + post <= LIMIT):
            raise ValueError('invalid trigger window')
        fields = pivot, pre, post
        prior = self.db.execute('SELECT pivot,pre,post FROM triggers WHERE name=?', (name,)).fetchone()
        if prior:
            if prior != fields:
                raise ValueError('trigger retry differs')
            return
        if not self.db.execute('SELECT 1 FROM samples WHERE seq=?', (pivot,)).fetchone():
            raise ValueError('trigger pivot has not been captured')
        self.db.execute('INSERT INTO triggers VALUES (?,?,?,?)', (name, *fields))
