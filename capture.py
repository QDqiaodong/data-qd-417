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
import array
import os
import re
import sqlite3
import struct
import sys
import tempfile
import zlib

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

ARCHIVE_MAGIC = b'WXG1'
ARCHIVE_ROWS_MIN = 2
ARCHIVE_ROWS_MAX = 64
ARCHIVE_MAX_WINDOWS = 2048
ARCHIVE_SIDE = 512
ARCHIVE_WINDOW = 2 * ARCHIVE_SIDE + 1
ARCHIVE_BODY = 2 * ARCHIVE_WINDOW
ARCHIVE_NAME = 40
ARCHIVE_HEADER = struct.Struct('<4sBB')
ARCHIVE_ENTRY = struct.Struct('<40sQ')
ARCHIVE_U32 = struct.Struct('<I')
ARCHIVE_ENTRY_BYTES = ARCHIVE_NAME + 8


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


def _write_all_at_least(sink, data):
    """Deliver all of ``data`` through ``sink.write``, honouring short writes.

    The payload is snapshotted into an immutable ``bytes`` once, so a sink
    that retains what it was handed never observes a buffer reused by the
    next record.  Retries slice a memoryview of that snapshot, keeping a sink
    that accepts only a few bytes at a time linear rather than quadratic.
    """
    payload = memoryview(bytes(data))
    while payload:
        accepted = sink.write(payload)
        if type(accepted) is not int or accepted <= 0 or accepted > len(payload):
            raise ValueError('sink refused bytes')
        payload = payload[accepted:]


def _write_record(sink, body):
    _write_all_at_least(sink, body)
    _write_all_at_least(sink, ARCHIVE_U32.pack(zlib.crc32(body) & 0xffffffff))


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

    # ----------------------------------------------------------------- archive
    def archive(self, names, rows, sink):
        """Stream an independent redundant volume of complete trigger windows.

        ``names`` are resolved and frozen exactly like ``capture_many``: the
        requested order is preserved, unknown names raise ``KeyError`` and bad
        shape/duplicate/name arguments raise ``ValueError`` before a single
        byte is written.  Every window must be centred on its trigger point
        with 512 samples on each side and must be fully retained.

        ``sink.write(data)`` must return a positive count of bytes accepted; a
        short write is retried with the remainder.  The ring snapshot is taken
        before anything is written, so the capture side may keep feeding,
        retire names and reuse them while a delivery stalls; this volume is
        unaffected.
        """
        if not self.bounded:
            raise RuntimeError('archive requires a bounded recorder')
        if not isinstance(names, (list, tuple)) or not (
                1 <= len(names) <= ARCHIVE_MAX_WINDOWS):
            raise ValueError('archive expects 1 to %d names' % ARCHIVE_MAX_WINDOWS)
        if any(not isinstance(name, str) for name in names) or len(set(names)) != len(names):
            raise ValueError('archive names must be distinct strings')
        if type(rows) is not int or not (ARCHIVE_ROWS_MIN <= rows <= ARCHIVE_ROWS_MAX):
            raise ValueError('archive rows out of range')
        if len(names) % rows:
            raise ValueError('archive rectangle is not filled')
        columns = len(names) // rows
        if not (ARCHIVE_ROWS_MIN <= columns <= ARCHIVE_ROWS_MAX):
            raise ValueError('archive columns out of range')
        with closing(self._connect()) as db:
            db.execute('BEGIN')
            specs = dict((name, tuple(spec)) for name, *spec
                         in db.execute('SELECT name,pivot,pre,post FROM triggers'))
            _, ring = self._load_ring(db)
        for name in names:
            if name not in specs:
                raise KeyError(name)
        # Validate every window before emitting the first byte.
        for name in names:
            pivot, pre, post = specs[name]
            if pre != ARCHIVE_SIDE or post != ARCHIVE_SIDE:
                raise ValueError('archive windows must span 512 on each side')
            for seq in range(pivot - ARCHIVE_SIDE, pivot + ARCHIVE_SIDE + 1):
                if not ring.has(seq):
                    raise ValueError('archive window is not fully captured')

        header = bytearray(ARCHIVE_HEADER.size)
        ARCHIVE_HEADER.pack_into(header, 0, ARCHIVE_MAGIC, rows, columns)
        for name in names:
            header += ARCHIVE_ENTRY.pack(name.encode('ascii').ljust(ARCHIVE_NAME, b'\0'),
                                         specs[name][0])
        header += ARCHIVE_U32.pack(zlib.crc32(header) & 0xffffffff)
        _write_all_at_least(sink, header)

        row_checks = [0] * rows
        col_checks = [0] * columns
        body = bytearray(ARCHIVE_BODY)
        for index, name in enumerate(names):
            pivot = specs[name][0]
            # The snapshot is frozen, so re-reading cannot observe new feeds.
            for offset, seq in enumerate(range(pivot - ARCHIVE_SIDE,
                                               pivot + ARCHIVE_SIDE + 1)):
                struct.pack_into('<h', body, offset * 2, ring.get(seq))
            value = int.from_bytes(body, 'little')
            row_checks[index // columns] ^= value
            col_checks[index % columns] ^= value
            _write_record(sink, body)
        for vector in row_checks:
            _write_record(sink, vector.to_bytes(ARCHIVE_BODY, 'little'))
        for vector in col_checks:
            _write_record(sink, vector.to_bytes(ARCHIVE_BODY, 'little'))
        return len(names)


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


# ------------------------------------------------------------------ archives
def open_archive(source):
    """Open a WXG1 volume whose ``source.read(n)`` may return short chunks."""
    archive = Archive(source)
    archive._parse()
    return archive


def _to_array(body):
    wave = array.array('h')
    wave.frombytes(body)
    if sys.byteorder != 'little':
        wave.byteswap()
    return wave


def _reduce_line(basis, slot, missing, fixed, axis, count, columns):
    """Fold one trusted check line into the GF(2) basis of lost cells.

    ``missing`` is the trusted check XOR every known wave of its line, so it
    equals the XOR of that line's lost waves.  Its coefficient mask is those
    lost cells, read from ``slot``.  An empty mask with a nonzero residual
    means two trusted records contradict each other.
    """
    mask = 0
    if axis == 0:
        start = fixed * columns
        for index in range(start, start + columns):
            bit = slot.get(index)
            if bit is not None:
                mask |= 1 << bit
    else:
        for index in range(fixed, count, columns):
            bit = slot.get(index)
            if bit is not None:
                mask |= 1 << bit
    while mask:
        pivot = mask.bit_length() - 1
        entry = basis.get(pivot)
        if entry is None:
            basis[pivot] = (mask, missing)
            return
        mask ^= entry[0]
        missing ^= entry[1]
    if missing:
        raise ValueError('archive')


class Archive:
    """Reader for one independent redundant WXG1 volume.

    Opening checks the magic, rectangle, every directory entry and the header
    CRC, then reads each record exactly once.  A record whose CRC differs is
    wholly lost; every other record is trusted.  Truncation and trailing bytes
    reject the volume.

    Trusted wave bodies are spooled to an anonymous temporary file, so the
    retained heap holds only the (at most 128) check equations.  A lost cell
    is recovered only from the volume's own checks: each trusted row or column
    check contributes a GF(2) equation over the lost cells, and a wave is
    determined exactly when its unit vector reduces to zero against that
    basis.  Overlapping sample coordinates are never treated as evidence.
    """

    def __init__(self, source):
        self._source = source
        self._spool = None
        self._count = 0
        self._rows = 0
        self._columns = 0
        self._pivots = ()
        self._present = ()
        self._slot = {}
        self._basis = {}

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self._close()
        return False

    def _close(self):
        spool, self._spool = self._spool, None
        if spool is not None:
            spool.close()

    def __del__(self):
        try:
            self._close()
        except Exception:
            pass

    # --------------------------------------------------------------- opening
    @staticmethod
    def _read_exact(source, count):
        chunks = []
        remaining = count
        while remaining:
            chunk = source.read(remaining)
            if not chunk:
                raise ValueError('archive')
            chunks.append(chunk)
            remaining -= len(chunk)
        return chunks[0] if len(chunks) == 1 else b''.join(chunks)

    def _parse(self):
        source = self._source
        head = self._read_exact(source, ARCHIVE_HEADER.size)
        magic, rows, columns = ARCHIVE_HEADER.unpack(head)
        if magic != ARCHIVE_MAGIC:
            raise ValueError('archive')
        if not (ARCHIVE_ROWS_MIN <= rows <= ARCHIVE_ROWS_MAX
                and ARCHIVE_ROWS_MIN <= columns <= ARCHIVE_ROWS_MAX):
            raise ValueError('archive')
        count = rows * columns
        directory = self._read_exact(source, count * ARCHIVE_ENTRY_BYTES)
        if struct.unpack_from('<I', self._read_exact(source, 4), 0)[0] != (
                zlib.crc32(head + directory) & 0xffffffff):
            raise ValueError('archive')
        pivots = array.array('Q')
        seen = set()
        entry = ARCHIVE_ENTRY
        for index in range(count):
            raw, pivot = entry.unpack_from(directory, index * ARCHIVE_ENTRY_BYTES)
            name = raw.rstrip(b'\0')
            if not name or b'\0' in name or name in seen:
                raise ValueError('archive')
            if not NAME_RE.fullmatch(name.decode('ascii', 'replace')):
                raise ValueError('archive')
            if not ARCHIVE_SIDE <= pivot <= LIMIT - ARCHIVE_SIDE:
                raise ValueError('archive')
            seen.add(name)
            pivots.append(pivot)
        del directory, seen

        # Wave bodies go to disk as they stream past; a lost body's slot is
        # simply never trusted again.
        spool = tempfile.TemporaryFile(buffering=0)
        present = bytearray(count)
        slot = {}
        row_known = [0] * rows
        col_known = [0] * columns
        basis = {}
        size = ARCHIVE_BODY + 4
        try:
            for position in range(count + rows + columns):
                raw = self._read_exact(source, size)
                body = raw[:ARCHIVE_BODY]
                valid = struct.unpack_from('<I', raw, ARCHIVE_BODY)[0] == (
                    zlib.crc32(body) & 0xffffffff)
                if position < count:
                    spool.write(body)
                    if not valid:
                        slot[position] = len(slot)
                        continue
                    present[position] = 1
                    value = int.from_bytes(body, 'little')
                    row, column = divmod(position, columns)
                    row_known[row] ^= value
                    col_known[column] ^= value
                elif valid and position < count + rows:
                    fixed = position - count
                    _reduce_line(basis, slot, int.from_bytes(body, 'little')
                                 ^ row_known[fixed], fixed, 0, count, columns)
                elif valid:
                    fixed = position - count - rows
                    _reduce_line(basis, slot, int.from_bytes(body, 'little')
                                 ^ col_known[fixed], fixed, 1, count, columns)
            # The declared record area is the whole volume; nothing may follow.
            if source.read(1) not in (b'', b''):
                raise ValueError('archive')
        except BaseException:
            spool.close()
            raise
        self._spool = spool
        self._count, self._rows, self._columns = count, rows, columns
        self._pivots = pivots
        self._present = bytes(present)
        self._slot = slot
        self._basis = basis

    # --------------------------------------------------------------- reading
    def _body(self, index):
        if not self._present[index]:
            return None
        self._spool.seek(index * ARCHIVE_BODY)
        return self._spool.read(ARCHIVE_BODY)

    def _wave(self, index):
        """Trusted or uniquely determined ``array('h')`` for a wave, or None."""
        body = self._body(index)
        if body is not None:
            return _to_array(body)
        bit = self._slot.get(index)
        if bit is None:
            return None
        mask = 1 << bit
        solved = 0
        while mask:
            pivot = mask.bit_length() - 1
            entry = self._basis.get(pivot)
            if entry is None:
                return None  # the checks do not pin this cell down
            mask ^= entry[0]
            solved ^= entry[1]
        return _to_array(solved.to_bytes(ARCHIVE_BODY, 'little'))

    def wave(self, index):
        if type(index) is not int or not 0 <= index < self._count:
            raise IndexError(index)
        wave = self._wave(index)
        return None if wave is None else tuple(wave)

    # ------------------------------------------------------------- selection
    def stack(self, weights, k):
        try:
            weights = list(weights)
        except TypeError:
            raise ValueError('selection') from None
        if (len(weights) != self._count
                or any(type(weight) is not int or not 1 <= weight <= 65535
                       for weight in weights)):
            raise ValueError('selection')
        if type(k) is not int or not (1 <= k <= 31) or k % 2 == 0:
            raise ValueError('selection')
        order = [index for index in range(self._count)
                 if self._wave(index) is not None]
        order.sort(key=lambda index: (self._pivots[index], index))
        chosen = _choose(order, self._pivots, weights, k)
        if chosen is None:
            raise ValueError('selection')
        return tuple(chosen), _median(chosen, self._wave, k)


def _choose(order, pivots, weights, k):
    """Indices of ``k`` pairwise non-overlapping eligible windows.

    Maximises total weight; ties go to the lexicographically smallest sorted
    index tuple.  ``order`` is sorted by trigger point.  Two windows overlap
    iff their triggers are within 1024 samples.
    """
    total = len(order)
    if k > total:
        return None
    ordered_pivots = [pivots[index] for index in order]
    next_free = [total] * total
    position = 0
    for index in range(total):
        if position < index + 1:
            position = index + 1
        while (position < total
               and ordered_pivots[position] <= ordered_pivots[index] + 1024):
            position += 1
        next_free[index] = position
    # best[count][index]: greatest weight of ``count`` windows in index..end.
    best = [array.array('i', [-1]) * (total + 1) for _ in range(k + 1)]
    for index in range(total + 1):
        best[0][index] = 0
    for count in range(1, k + 1):
        row = best[count]
        lower = best[count - 1]
        for index in range(total - 1, -1, -1):
            skip = row[index + 1]
            further = lower[next_free[index]]
            if further >= 0:
                take = further + weights[order[index]]
                row[index] = take if take > skip else skip
            else:
                row[index] = skip
    if best[k][0] < 0:
        return None
    # Reconstruct the lexicographically smallest index tuple in trigger order.
    chosen = []
    start = 0
    target = best[k][0]
    for remaining in range(k, 0, -1):
        chosen_index = None
        chosen_position = None
        for position in range(start, total):
            further = best[remaining - 1][next_free[position]]
            if (further >= 0
                    and further + weights[order[position]] == target):
                index = order[position]
                if chosen_index is None or index < chosen_index:
                    chosen_index = index
                    chosen_position = position
        if chosen_position is None:
            return None
        chosen.append(chosen_index)
        target -= weights[chosen_index]
        start = next_free[chosen_position]
    return tuple(chosen)


def _median(chosen, wave, k):
    """Align waves at their triggers and take per-position medians."""
    waves = [wave(index) for index in chosen]
    result = array.array('h', bytes(ARCHIVE_BODY))
    column = []
    for offset in range(ARCHIVE_WINDOW):
        column.clear()
        for samples in waves:
            column.append(samples[offset])
        column.sort()
        result[offset] = column[k // 2]
    return tuple(result)
