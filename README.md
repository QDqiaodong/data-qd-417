# Durable triggered waveform capture

`Recorder` stores a contiguous signed 16-bit stream in SQLite WAL. A named trigger fixes an existing pivot and up to 256 preceding and following positions. Multiple triggers share the same source rows, and a snapshot read returns the available prefix and a completion flag. Feed and trigger changes can commit atomically. Clients can retry the same trigger without changing its extent.

## Bounded retention

`Recorder(path, max_samples=N)` (8 ≤ N ≤ 65536) caps the number of retained
sample coordinates. The quota is stored in the database: reopening without the
argument keeps it, and passing a different value raises `ValueError`.

* Samples live in a fixed-size ring file beside the database; SQLite keeps
  triggers, the ring pointer and the confirmed progress. A batch is visible
  only after it commits, so a process that dies inside `batch()` leaves the
  store exactly at the previous confirmed batch (orphan staging files are
  removed on reopen, and the next sample number continues from confirmed
  progress).
* Each active window protects every coordinate it covers; overlapping windows
  share coordinates. New samples or new window commitments that would exceed
  the quota recycle the oldest **unprotected** samples first. If protected
  coordinates cannot all fit, the operation is rejected with
  `ValueError('capacity')`.
* `Editor.release(name)` retires a window (`KeyError` for unknown names) and
  frees its protection; the name can be registered again afterwards. Retrying
  an active name with different fields still raises
  `ValueError('trigger retry differs')`.
* Registering a window requires its full pre-window plus pivot to be readable.
  A recycled gap in that range raises `ValueError('expired')`, which takes
  priority over `capacity`; a pivot that was never captured keeps the legacy
  `'trigger pivot has not been captured'` message.
* At most 2048 windows may be active and one batch writes at most 256 samples.
  Bounded windows may span up to 512 coordinates on either side of the pivot.
* `with recorder.capture_many(names) as rows` takes a snapshot of 1–2048
  distinct active names (duplicates or bad counts raise `ValueError`, an
  unknown name rejects the whole group with `KeyError`). Rows arrive in
  request order as `(name, pivot, complete, values)`; the available prefix is
  frozen on entry, so another process may retire, recycle and reuse names
  while a reader is still iterating. Recycled coordinates that an older
  reader can still see no longer count against the quota and cannot back a new
  window.

## Redundant archives

`recorder.archive(names, rows, sink)` streams an independent WXG1 volume of
complete windows (each 512 samples before and after its trigger, fully
retained). `names` follow `capture_many`'s ordering and validation: 1–2048
distinct names, unknown ones raise `KeyError`, and a bad rectangle or a window
that is not exactly ±512 and fully captured raises `ValueError`. All checks
run before the first byte, so a rejected call writes nothing; `sink` only
needs `write(data)` returning the positive number of bytes it accepted. The
ring snapshot and every needed window are captured before delivery starts, so
the capture side may keep feeding, retire and reuse names while a delivery
stalls without changing the volume.

`capture.open_archive(source)` opens such a volume from a `read(n)` that may
return short chunks; the object supports `with`. A bad header, truncation,
trailing bytes or trusted records that contradict each other raise
`ValueError('archive')`; source errors propagate unchanged. A record with a
wrong CRC is treated as wholly lost while other records remain trusted.
`volume.wave(i)` returns the row-major window's sample tuple, or `None` when
the trusted records cannot uniquely determine it. Recovery uses only the
volume's row/column XOR relations, never the fact that windows may overlap in
sample coordinates.

`volume.stack(weights, k)` takes one integer weight (1–65535) per window and
an odd `k` from 1 to 31. It chooses exactly `k` usable windows that share no
sample coordinate, maximising total weight and breaking ties by the
lexicographically smallest trigger-ordered index tuple, then returns that
tuple and the per-position median of the trigger-aligned windows. No valid
selection raises `ValueError('selection')` and leaves the volume usable.
WXG1 multibyte fields are little endian; CRCs match `zlib.crc32`.

Python 3.11 with SQLite. The synthetic demo interrupts a process during a write, then completes two overlapping windows after reopening the store.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
