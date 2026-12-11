# Durable triggered waveform capture

`Recorder` stores a contiguous signed 16-bit stream in SQLite WAL. A named trigger fixes an existing pivot and up to 256 preceding and following positions. Multiple triggers share the same source rows, and a snapshot read returns the available prefix and a completion flag. Feed and trigger changes can commit atomically. All samples and triggers are retained. Clients can retry the same trigger without changing its extent.

Python 3.11 with SQLite. The synthetic demo interrupts a process during a write, then completes two overlapping windows after reopening the store.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
