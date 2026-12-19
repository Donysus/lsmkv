"""Immutable sorted string table.

File layout:  entries | sparse index | bloom filter | footer
entry:        op (1) | key length (4) | value length (4) | key | value     (sorted by key)
footer:       index offset (8) | bloom offset (8) | entry count (8) | bloom m (8) | bloom k (4) | magic (4)

Every INDEX_EVERY-th key is kept in a sparse in-memory index, so a lookup is one bisect
plus a scan of at most INDEX_EVERY entries. The bloom filter skips files that cannot hold the key.
"""
from __future__ import annotations
import bisect, os, struct
from .bloom import BloomFilter
from .wal import DEL

_ENT = struct.Struct("<BII")
_FOOT = struct.Struct("<QQQQII")
MAGIC = 0x4C534D31
INDEX_EVERY = 16
TOMBSTONE = object()


def write_sstable(path: str, items, n_hint: int, bits_per_key: int = 10) -> int:
    """items: iterable of (key, value or TOMBSTONE) in ascending key order. Written atomically."""
    bloom = BloomFilter.for_capacity(max(1, n_hint), bits_per_key)
    index, count, tmp = [], 0, path + ".tmp"
    with open(tmp, "wb") as fh:
        for key, val in items:
            if count % INDEX_EVERY == 0:
                index.append((key, fh.tell()))
            op, v = (DEL, b"") if val is TOMBSTONE else (1, val)
            fh.write(_ENT.pack(op, len(key), len(v)) + key + v)
            bloom.add(key)
            count += 1
        idx_off = fh.tell()
        for key, off in index:
            fh.write(struct.pack("<IQ", len(key), off) + key)
        bloom_off = fh.tell()
        fh.write(bloom.bits)
        fh.write(_FOOT.pack(idx_off, bloom_off, count, bloom.m, bloom.k, MAGIC))
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    return count


class SSTable:
    def __init__(self, path: str):
        self.path = path
        self.fh = open(path, "rb")
        size = os.fstat(self.fh.fileno()).st_size
        self.fh.seek(size - _FOOT.size)
        idx_off, bloom_off, self.count, m, k, magic = _FOOT.unpack(self.fh.read(_FOOT.size))
        if magic != MAGIC:
            raise ValueError(f"corrupt sstable {path}")
        self.fh.seek(idx_off)
        raw = self.fh.read(bloom_off - idx_off)
        self.index_keys, self.index_offs, p = [], [], 0
        while p < len(raw):
            klen, off = struct.unpack_from("<IQ", raw, p)
            p += 12
            self.index_keys.append(raw[p:p + klen])
            self.index_offs.append(off)
            p += klen
        self.fh.seek(bloom_off)
        self.bloom = BloomFilter(m, k, bytearray(self.fh.read(size - _FOOT.size - bloom_off)))
        self.data_end = idx_off
        self.min_key = self.index_keys[0] if self.index_keys else b""

    def _read_entry(self):
        op, klen, vlen = _ENT.unpack(self.fh.read(_ENT.size))
        key = self.fh.read(klen)
        val = self.fh.read(vlen)
        return key, (TOMBSTONE if op == DEL else val)

    def get(self, key: bytes):
        """Return value, TOMBSTONE, or None when absent."""
        if not self.index_keys or not self.bloom.might_contain(key):
            return None
        i = bisect.bisect_right(self.index_keys, key) - 1
        if i < 0:
            return None
        self.fh.seek(self.index_offs[i])
        for _ in range(INDEX_EVERY):
            if self.fh.tell() >= self.data_end:
                return None
            k, v = self._read_entry()
            if k == key:
                return v
            if k > key:
                return None
        return None

    def scan(self, start: bytes = b""):
        i = max(0, bisect.bisect_right(self.index_keys, start) - 1) if self.index_keys else 0
        pos = self.index_offs[i] if self.index_offs else self.data_end
        while pos < self.data_end:
            self.fh.seek(pos)
            k, v = self._read_entry()
            pos = self.fh.tell()
            if k >= start:
                yield k, v

    def close(self):
        self.fh.close()
