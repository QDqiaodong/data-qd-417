"""Durable pre/post-trigger waveform windows with overlapping sample reuse.

Two retention modes share the same trigger semantics:

* legacy mode (``Recorder(path)``) keeps every sample and trigger in SQLite;
* bounded mode (``Recorder(path, max_samples=N)``) keeps at most *N* sample
  coordinates.  Active trigger windows protect the coordinates they cover;
  unprotected samples are recycled oldest first.  Sample bytes live in a
  fixed-size ring file so a long-lived reader never forces the SQLite WAL to
  grow, while SQLite remains the source of truth for triggers, the ring
  pointer and the confirmed acquisition progress.
"""
from contextlib import closing, contextmanager
import os
import re
import sqlite3
import struct

LIMIT = 2**63 - 1
MIN_CAPACITY = 8
MAX_CAPACITY = 65536
MAX_BATCH_SAMPLES = 256
MAX_ACTIVE_WINDOWS = 2048
MAX_WINDOW_SIDE = 512
NAME_RE = re.compile(r'[A-Za-z0-9_-]{1,40}')

_RING_MAGIC = b'RING0002'
_RING_HEADER = struct.Struct('>8sIQ')  # magic, capacity, next_seq
_RING_PREFIX = '-ring-'
_RING_TMP_SUFFIX = '.tmp'
_STAMP_EMPTY = 2**64 - 1
_STAMP = struct.Struct('<Q')


def _validate_sample(seq, value):
    if type(seq) is not int or not 0 <= seq <= LIMIT:
        raise ValueError('invalid sample')
    if type(value) is not int or not -32768 <= value <= 32767:
        raise ValueError('invalid sample')


def _validate_window(name, pivot, pre, post, max_side=256):
    if not isinstance(name, str) or not NAME_RE.fullmatch(name):
        raise ValueError('invalid trigger name')
    if any(type(n) is not int for n in (pivot, pre, post)):
        raise ValueError('invalid trigger window')
    if not (0 <= pre <= max_side and 0 <= post <= max_side and 0 <= pivot - pre
            and pivot + post <= LIMIT):
        raise ValueError('invalid trigger window')


class Ring:
    """In-memory snapshot of one generation of the bounded sample ring.

    Every slot stores the full sequence number it currently holds so that a
    coordinate overwritten by a later generation reads as absent instead of
    returning the wrong sample.
    """

    def __init__(self, raw):
        self.raw = raw
        magic, self.capacity, self.next_seq = _RING_HEADER.unpack(raw[:_RING_HEADER.size])
        if magic != _RING_MAGIC:
            raise RuntimeError('corrupt ring file')
        self.stamps_offset = _RING_HEADER.size
        self.values_offset = self.stamps_offset + self.capacity * _STAMP.size

    def has(self, seq):
        if seq < 0 or seq >= self.next_seq:
            return False
        index = seq % self.capacity
        stamp = _STAMP.unpack_from(self.raw, self.stamps_offset + index * _STAMP.size)[0]
        return stamp == seq

    def get(self, seq):
        index = seq % self.capacity
        return struct.unpack_from('<h', self.raw, self.values_offset + index * 2)[0]

    def valid_seqs(self):
        for seq in range(self.next_seq):
            if self.has(seq):
                yield seq


def _build_ring(capacity, next_seq, retained):
    raw = bytearray(_RING_HEADER.size + capacity * (_STAMP.size + 2))
    _RING_HEADER.pack_into(raw, 0, _RING_MAGIC, capacity, next_seq)
    stamps_offset = _RING_HEADER.size
    values_offset = stamps_offset + capacity * _STAMP.size
    for offset in range(capacity):
        _STAMP.pack_into(raw, stamps_offset + offset * _STAMP.size, _STAMP_EMPTY)
    for seq, value in retained.items():
        index = seq % capacity
        _STAMP.pack_into(raw, stamps_offset + index * _STAMP.size, seq)
        struct.pack_into('<h', raw, values_offset + index * 2, value)
    return bytes(raw)


class Recorder:
    def __init__(self, path, max_samples=None):
        self.path = str(path)
        self.directory = os.path.dirname(os.path.abspath(self.path))
        self.base = os.path.basename(self.path)
        if max_samples is not None and not (MIN_CAPACITY <= max_samples <= MAX_CAPACITY):
            raise ValueError('max_samples out of range')
        with closing(self._connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS samples(seq INTEGER PRIMARY KEY, value INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS triggers(name TEXT PRIMARY KEY, pivot INTEGER, pre INTEGER, post INTEGER);
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            ''')
            stored = db.execute("SELECT value FROM meta WHERE key='max_samples'").fetchone()
            if stored is None:
                if max_samples is None:
                    self.bounded = False
                    self.max_samples = None
                else:
                    self._initialize_bounded(db, max_samples)
                    self.bounded = True
                    self.max_samples = max_samples
            else:
                capacity = int(stored[0])
                if max_samples is not None and max_samples != capacity:
                    raise ValueError('max_samples differs from existing store')
                self.bounded = True
                self.max_samples = capacity
        if self.bounded:
            self._recover_ring_files()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    # ------------------------------------------------------------------ rings
    def _ring_path(self, name):
        return os.path.join(self.directory, name)

    def _ring_name(self, generation):
        return f'{self.base}{_RING_PREFIX}{generation}.dat'

    def _write_ring_file(self, generation, capacity, next_seq, retained):
        """Durably stage a new ring generation, then atomically publish it."""
        data = _build_ring(capacity, next_seq, retained)
        tmp_name = f'{self.base}{_RING_PREFIX}{generation}.{os.getpid()}{_RING_TMP_SUFFIX}'
        tmp_path = os.path.join(self.directory, tmp_name)
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            with os.fdopen(fd, 'wb') as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            final_name = self._ring_name(generation)
            os.rename(tmp_path, self._ring_path(final_name))
            self._fsync_directory()
            return final_name
        except BaseException:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise

    def _fsync_directory(self):
        flags = os.O_RDONLY
        if hasattr(os, 'O_DIRECTORY'):
            flags |= os.O_DIRECTORY
        fd = os.open(self.directory, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _initialize_bounded(self, db, capacity):
        db.execute('BEGIN IMMEDIATE')
        name = self._ring_name(0)
        with open(self._ring_path(name), 'wb') as stream:
            stream.write(_build_ring(capacity, 0, {}))
            stream.flush()
            os.fsync(stream.fileno())
        self._fsync_directory()
        db.executemany('INSERT INTO meta(key,value) VALUES(?,?)',
                       (('max_samples', str(capacity)), ('next_seq', '0'), ('ring', name)))
        db.commit()

    def _recover_ring_files(self, keep=None):
        with closing(self._connect()) as db:
            row = db.execute("SELECT value FROM meta WHERE key='ring'").fetchone()
        current = keep if keep is not None else (row[0] if row else None)
        if current is None or not os.path.exists(self._ring_path(current)):
            raise RuntimeError('confirmed ring file is missing')
        prefix = f'{self.base}{_RING_PREFIX}'
        for name in os.listdir(self.directory):
            if not name.startswith(prefix):
                continue
            if name == current:
                continue
            # Staging files and orphaned generations from interrupted batches.
            if name.endswith(_RING_TMP_SUFFIX) or name.endswith('.dat'):
                try:
                    os.unlink(self._ring_path(name))
                except FileNotFoundError:
                    pass

    def _load_ring(self, db):
        name = db.execute("SELECT value FROM meta WHERE key='ring'").fetchone()[0]
        path = self._ring_path(name)
        # Open while the transaction still pins the generation: a concurrent
        # batch can unlink the name, but not this open file description.
        stream = open(path, 'rb')
        with stream:
            return name, Ring(stream.read())

    # ------------------------------------------------------------------ batches
    @contextmanager
    def batch(self):
        if not self.bounded:
            with closing(self._connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                yield Editor(db)
            return
        db = self._connect()
        committed = False
        keep_ring = None
        try:
            db.execute('BEGIN IMMEDIATE')
            editor = BoundedEditor(self, db)
            yield editor
            published_name = editor._commit()
            keep_ring = published_name or editor.ring_name
            db.commit()
            committed = True
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        except BaseException:
            # The ring write may already be staged; meta never named it, so
            # remove every generation except the currently confirmed one.
            try:
                self._recover_ring_files()
            except Exception:
                pass
            raise
        finally:
            db.close()
            if committed:
                # Only the published generation remains referenced; readers of
                # older generations keep their inode alive after unlink.
                self._recover_ring_files(keep=keep_ring)

    # ------------------------------------------------------------------- reads
    def capture(self, name):
        if not self.bounded:
            with closing(self._connect()) as db, db:
                db.execute('BEGIN')
                row = db.execute('SELECT pivot,pre,post FROM triggers WHERE name=?', (name,)).fetchone()
                if row is None:
                    raise KeyError(name)
                pivot, pre, post = row
                values = tuple(n for n, in db.execute(
                    'SELECT value FROM samples WHERE seq BETWEEN ? AND ? ORDER BY seq',
                    (pivot - pre, pivot + post)))
                return pivot, len(values) == pre + post + 1, values
        with closing(self._connect()) as db:
            db.execute('BEGIN')
            row = db.execute('SELECT pivot,pre,post FROM triggers WHERE name=?', (name,)).fetchone()
            if row is None:
                raise KeyError(name)
            pivot, pre, post = row
            _, ring = self._load_ring(db)
        return self._window_tuple(ring, pivot, pre, post)

    @staticmethod
    def _window_tuple(ring, pivot, pre, post):
        values = []
        for seq in range(pivot - pre, pivot + post + 1):
            if not ring.has(seq):
                break
            values.append(ring.get(seq))
        values = tuple(values)
        return pivot, len(values) == pre + post + 1, values

    @contextmanager
    def capture_many(self, names):
        if not self.bounded:
            raise RuntimeError('capture_many requires a bounded recorder')
        if not isinstance(names, (list, tuple)) or not (1 <= len(names) <= MAX_ACTIVE_WINDOWS):
            raise ValueError('capture_many expects 1 to %d names' % MAX_ACTIVE_WINDOWS)
        if any(not isinstance(name, str) for name in names) or len(set(names)) != len(names):
            raise ValueError('capture_many names must be distinct strings')
        with closing(self._connect()) as db:
            db.execute('BEGIN')
            rows = db.execute('SELECT name,pivot,pre,post FROM triggers').fetchall()
            ring_name, ring = self._load_ring(db)
        specs = dict((name, spec) for name, *spec in rows)
        for name in names:
            if name not in specs:
                raise KeyError(name)
        # Keep the small ring snapshot; each window tuple is materialized lazily.
        yield _ManyRows(names, specs, ring)


class _ManyRows:
    """Iterator over the frozen prefixes resolved when capture_many entered."""

    def __init__(self, names, specs, ring):
        self._names = list(names)
        self._specs = specs
        self._ring = ring
        self._index = 0

    def __iter__(self):
        return self

    def __next__(self):
        if self._index >= len(self._names):
            raise StopIteration
        name = self._names[self._index]
        self._index += 1
        pivot, pre, post = self._specs[name]
        return (name, *Recorder._window_tuple(self._ring, pivot, pre, post))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False


class Editor:
    def __init__(self, db):
        self.db = db

    def feed(self, seq, value):
        _validate_sample(seq, value)
        (last,) = self.db.execute('SELECT coalesce(max(seq),-1) FROM samples').fetchone()
        if seq != last + 1:
            raise ValueError('sample index is not contiguous')
        self.db.execute('INSERT INTO samples VALUES (?,?)', (seq, value))

    def trigger(self, name, pivot, pre, post):
        _validate_window(name, pivot, pre, post)
        fields = pivot, pre, post
        prior = self.db.execute('SELECT pivot,pre,post FROM triggers WHERE name=?', (name,)).fetchone()
        if prior:
            if prior != fields:
                raise ValueError('trigger retry differs')
            return
        if not self.db.execute('SELECT 1 FROM samples WHERE seq=?', (pivot,)).fetchone():
            raise ValueError('trigger pivot has not been captured')
        self.db.execute('INSERT INTO triggers VALUES (?,?,?,?)', (name, *fields))


class BoundedEditor:
    def __init__(self, recorder, db):
        self.recorder = recorder
        self.db = db
        self.capacity = recorder.max_samples
        meta = dict(db.execute('SELECT key,value FROM meta').fetchall())
        self.next_seq = int(meta['next_seq'])
        self.ring_name = meta['ring']
        generation = int(self.ring_name[len(recorder.base) + len(_RING_PREFIX):-len('.dat')])
        self.generation = generation
        with open(recorder._ring_path(self.ring_name), 'rb') as stream:
            self.ring = Ring(stream.read())
        self.active = dict((name, tuple(spec))
                           for name, *spec in db.execute('SELECT name,pivot,pre,post FROM triggers'))
        self.pending = {}       # newly registered (or re-registered) names
        self.released = set()   # names retired during this batch
        self.feeds = []         # (seq, value) in feed order

    # ------------------------------------------------------------- operations
    def feed(self, seq, value):
        _validate_sample(seq, value)
        if len(self.feeds) >= MAX_BATCH_SAMPLES:
            raise ValueError('at most %d samples per batch' % MAX_BATCH_SAMPLES)
        expected = self.next_seq + len(self.feeds)
        if seq != expected:
            raise ValueError('sample index is not contiguous')
        self.feeds.append((seq, value))

    def trigger(self, name, pivot, pre, post):
        _validate_window(name, pivot, pre, post, max_side=MAX_WINDOW_SIDE)
        fields = pivot, pre, post
        if name in self.released:
            # A retired name may be registered again within the same batch.
            self.released.discard(name)
            self.pending[name] = fields
        elif name in self.pending:
            if self.pending[name] != fields:
                raise ValueError('trigger retry differs')
            return
        elif name in self.active:
            if self.active[name] != fields:
                raise ValueError('trigger retry differs')
            return
        else:
            if self._active_count_after_registration() >= MAX_ACTIVE_WINDOWS:
                raise ValueError('at most %d active windows' % MAX_ACTIVE_WINDOWS)
            self.pending[name] = fields
        self._require_readable(name, pivot, pre)

    def release(self, name):
        if not isinstance(name, str):
            raise KeyError(name)
        if name in self.pending:
            del self.pending[name]
            self.released.discard(name)
        elif name in self.active and name not in self.released:
            self.released.add(name)
        else:
            raise KeyError(name)

    # --------------------------------------------------------------- validation
    def _active_count_after_registration(self):
        return len(self.active) - len(self.released) + len(self.pending)

    def _readable(self, seq):
        if self.ring.has(seq):
            return True
        return any(seq == fed_seq for fed_seq, _ in self.feeds)

    def _require_readable(self, name, pivot, pre):
        if not self._readable(pivot):
            raise ValueError('trigger pivot has not been captured')
        for seq in range(pivot - pre, pivot):
            if not self._readable(seq):
                # Expired samples take priority over capacity complaints.
                raise ValueError('expired')

    # ----------------------------------------------------------------- commit
    def _commit(self):
        final_active = {name: spec for name, spec in self.active.items()
                        if name not in self.released}
        final_active.update(self.pending)

        protected = set()
        for pivot, pre, post in final_active.values():
            protected.update(range(pivot - pre, pivot + post + 1))

        universe = set(self.ring.valid_seqs())
        fed_values = {}
        for seq, value in self.feeds:
            universe.add(seq)
            fed_values[seq] = value

        occupied = universe | protected
        overflow = len(occupied) - self.capacity
        recyclable = [seq for seq in sorted(universe) if seq not in protected]
        if overflow > len(recyclable):
            raise ValueError('capacity')
        dropped = set(recyclable[:max(overflow, 0)])

        retained = {}
        for seq in universe:
            if seq in dropped:
                continue
            if seq in fed_values:
                retained[seq] = fed_values[seq]
            else:
                retained[seq] = self.ring.get(seq)

        new_next_seq = self.next_seq + len(self.feeds)
        for name in self.released:
            self.db.execute('DELETE FROM triggers WHERE name=?', (name,))
        self.db.executemany('INSERT OR REPLACE INTO triggers VALUES (?,?,?,?)',
                            ((name, *spec) for name, spec in self.pending.items()))
        if self.feeds:
            new_name = self.recorder._write_ring_file(
                self.generation + 1, self.capacity, new_next_seq, retained)
            self.db.execute("UPDATE meta SET value=? WHERE key='ring'", (new_name,))
        else:
            new_name = self.ring_name
        self.db.execute("UPDATE meta SET value=? WHERE key='next_seq'", (str(new_next_seq),))
        return new_name if new_name != self.ring_name else None
