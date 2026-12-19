# lsmkv: a log-structured merge-tree key-value store in Python

A small, durable storage engine built the way LevelDB and RocksDB are: write-ahead log, in-memory
memtable, immutable sorted tables on disk, bloom filters and compaction. Pure Python, no dependencies.

```python
from lsmkv import DB
db = DB("data")
db.put(b"user:1", b"raghav"); db.get(b"user:1"); db.delete(b"user:1")
db.scan(b"user:", b"user;")          # sorted range scan across memory and disk
```

## Design
| Part | What it does |
|---|---|
| Write-ahead log | Every write is appended with a CRC32 and fsynced before it is acknowledged. On restart the log is replayed; a torn record at the tail fails its checksum and is truncated. |
| Memtable | In-memory map; flushed to a sorted table at 1 MB. |
| SSTable | Sorted entries, a sparse index (every 16th key) for one bisect plus a short scan, a bloom filter, and a footer. Written to a temp file, fsynced, then renamed, so a table is either complete or absent. |
| Bloom filter | 10 bits per key, k = 7, double hashing on BLAKE2b. Skips tables that cannot hold the key. |
| Manifest | The list of live tables, replaced atomically (temp file, fsync, rename, directory fsync). Files not in it are cleaned up on open. |
| Compaction | Size-tiered: at 4 tables, a k-way heap merge keeps the newest value per key and drops tombstones. |

## Correctness
* **Model-based testing.** Hypothesis generates 300 random sequences of up to 60 puts, deletes, flushes,
  compactions and reopens; after every step, reads and full scans must equal a plain Python dict.
* **Crash testing.** A child process writes continuously and is killed with SIGKILL at a random moment,
  20 times. Every write acknowledged before the kill is present after reopening. In 7 of the 20 runs the
  kill landed mid-flush or mid-compaction.
* Unit tests for tombstones shadowing older tables, sorted multi-level scans, torn log tails and bloom
  filter error rates.

## Benchmarks
100,000 keys of 16 bytes with 100-byte values, single thread, measured in a Linux container.
Absolute numbers depend on the disk; the ratios are the point.

| Measure | Result |
|---|---|
| Bloom filter false-positive rate | 0.81% measured vs 0.82% theoretical |
| Tables probed per missing key (11 tables) | 0.09 with bloom filters, 11.0 without |
| Point reads of present keys, 11 tables | 53,000 per s with bloom vs 19,600 per s without (2.7x) |
| Point reads of missing keys, 11 tables | 68,000 per s with bloom vs 39,000 per s without (1.8x) |
| Point reads after compaction to 1 table | 92,000 per s |
| Writes, fsync per write | 11,000 per s |
| Writes, fsync left to the OS | 205,000 per s |

## Run
```
python -m pytest -q
python bench.py
```

## Limitations
Single process, one writer at a time (a lock guards the engine). Size-tiered compaction rewrites
everything, so write amplification grows with data size; leveled compaction is the natural next step.
