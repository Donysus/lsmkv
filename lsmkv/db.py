"""LSM-tree key-value store.

Write path: WAL append (fsync) -> memtable. When the memtable passes `memtable_bytes`, it is
flushed to a new SSTable, the manifest is rewritten atomically, and the WAL is reset.
Read path: memtable, then SSTables newest to oldest; bloom filters skip files that cannot match.
Compaction: size-tiered. When `compaction_trigger` tables exist, all are merged with a k-way heap
merge, newest value wins, and tombstones are dropped because the merge covers the whole history.
"""
from __future__ import annotations
import heapq, json, os, threading
from .sstable import SSTable, write_sstable, TOMBSTONE
from .wal import WAL, PUT, DEL


class DB:
    def __init__(self, path: str, memtable_bytes: int = 1 << 20, compaction_trigger: int = 4,
                 sync: str = "always", bits_per_key: int = 10):
        os.makedirs(path, exist_ok=True)
        self.path, self.limit, self.trigger, self.bpk = path, memtable_bytes, compaction_trigger, bits_per_key
        self.lock = threading.RLock()
        self.mem: dict[bytes, object] = {}
        self.mem_bytes = 0
        self.stats = {"flushes": 0, "compactions": 0, "bloom_skips": 0, "table_probes": 0}
        man = os.path.join(path, "MANIFEST")
        state = json.load(open(man)) if os.path.exists(man) else {"tables": [], "next_id": 0}
        self.next_id = state["next_id"]
        self.tables = [SSTable(os.path.join(path, t)) for t in state["tables"]]   # newest first
        for f in os.listdir(path):                     # files from an interrupted flush or compaction
            if f.endswith(".sst") and f not in state["tables"] or f.endswith(".tmp"):
                os.remove(os.path.join(path, f))
        self.wal_path = os.path.join(path, "wal.log")
        for op, k, v in WAL.replay(self.wal_path):
            self._apply(k, v if op == PUT else TOMBSTONE)
        self.wal = WAL(self.wal_path, sync)

    # ---------- public API ----------
    def put(self, key: bytes, value: bytes) -> None:
        with self.lock:
            self.wal.append(PUT, key, value)
            self._apply(key, value)
            self._maybe_flush()

    def delete(self, key: bytes) -> None:
        with self.lock:
            self.wal.append(DEL, key)
            self._apply(key, TOMBSTONE)
            self._maybe_flush()

    def get(self, key: bytes):
        with self.lock:
            if key in self.mem:
                v = self.mem[key]
                return None if v is TOMBSTONE else v
            for t in self.tables:
                if not t.bloom.might_contain(key):
                    self.stats["bloom_skips"] += 1
                    continue
                self.stats["table_probes"] += 1
                v = t.get(key)
                if v is not None:
                    return None if v is TOMBSTONE else v
            return None

    def scan(self, start: bytes = b"", end: bytes | None = None):
        """Yield live (key, value) pairs in key order, start inclusive, end exclusive."""
        with self.lock:
            mem = sorted((k, v) for k, v in self.mem.items() if k >= start)
            sources = [iter(mem)] + [t.scan(start) for t in self.tables]
            out = []
            for k, v in _merge_newest_wins(sources):
                if end is not None and k >= end:
                    break
                if v is not TOMBSTONE:
                    out.append((k, v))
            return out

    def flush(self) -> None:
        with self.lock:
            if not self.mem:
                return
            name = self._new_name()
            write_sstable(os.path.join(self.path, name), sorted(self.mem.items()), len(self.mem), self.bpk)
            self.tables.insert(0, SSTable(os.path.join(self.path, name)))
            self._write_manifest()
            self.wal.close()
            open(self.wal_path, "wb").close()          # memtable is durable in the table now
            self.wal = WAL(self.wal_path, self.wal.sync)
            self.mem, self.mem_bytes = {}, 0
            self.stats["flushes"] += 1
            if len(self.tables) >= self.trigger:
                self.compact()

    def compact(self) -> None:
        with self.lock:
            if len(self.tables) < 2:
                return
            name = self._new_name()
            merged = ((k, v) for k, v in _merge_newest_wins([t.scan() for t in self.tables]) if v is not TOMBSTONE)
            n = sum(t.count for t in self.tables)
            write_sstable(os.path.join(self.path, name), merged, n, self.bpk)
            old = self.tables
            self.tables = [SSTable(os.path.join(self.path, name))]
            self._write_manifest()                      # switch over before deleting old files
            for t in old:
                t.close()
                os.remove(t.path)
            self.stats["compactions"] += 1

    def close(self) -> None:
        with self.lock:
            self.wal.close()
            for t in self.tables:
                t.close()

    # ---------- internals ----------
    def _apply(self, key, value):
        old = self.mem.get(key)
        self.mem_bytes += len(key) + (0 if value is TOMBSTONE else len(value)) - \
            (0 if old is None else len(key) + (0 if old is TOMBSTONE else len(old)))
        self.mem[key] = value

    def _maybe_flush(self):
        if self.mem_bytes >= self.limit:
            self.flush()

    def _new_name(self) -> str:
        self.next_id += 1
        return f"{self.next_id:08d}.sst"

    def _write_manifest(self):
        man, tmp = os.path.join(self.path, "MANIFEST"), os.path.join(self.path, "MANIFEST.tmp")
        with open(tmp, "w") as fh:
            json.dump({"tables": [os.path.basename(t.path) for t in self.tables], "next_id": self.next_id}, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, man)
        dfd = os.open(self.path, os.O_RDONLY)          # make the rename itself durable
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)


def _merge_newest_wins(sources):
    """k-way merge of sorted iterators; sources[0] is newest. Yields each key once."""
    heap = []
    for rank, it in enumerate(sources):
        for k, v in it:
            heap.append((k, rank, v, it))
            break
    heapq.heapify(heap)
    last = None
    while heap:
        k, rank, v, it = heapq.heappop(heap)
        if k != last:
            yield k, v
            last = k
        for nk, nv in it:
            heapq.heappush(heap, (nk, rank, nv, it))
            break
