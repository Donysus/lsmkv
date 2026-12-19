"""Write-ahead log. Every record carries a CRC32, so a torn write at the tail is detected on replay
and cut off instead of being read as data.

Record layout: crc32 (4) | body length (4) | body, where body = op (1) | key length (4) | key | value.
"""
from __future__ import annotations
import os, struct, zlib

PUT, DEL = 1, 2
_HDR = struct.Struct("<II")
_BODY = struct.Struct("<BI")


def encode(op: int, key: bytes, value: bytes) -> bytes:
    body = _BODY.pack(op, len(key)) + key + value
    return _HDR.pack(zlib.crc32(body), len(body)) + body


class WAL:
    def __init__(self, path: str, sync: str = "always"):
        """sync: 'always' fsyncs every write (durable), 'none' leaves it to the OS (fast)."""
        self.path, self.sync = path, sync
        self.fh = open(path, "ab")

    def append(self, op: int, key: bytes, value: bytes = b"") -> None:
        self.fh.write(encode(op, key, value))
        self.fh.flush()
        if self.sync == "always":
            os.fsync(self.fh.fileno())

    def close(self) -> None:
        self.fh.close()

    @staticmethod
    def replay(path: str):
        """Yield (op, key, value) for every intact record; truncate the file at the first bad one."""
        if not os.path.exists(path):
            return
        with open(path, "r+b") as fh:
            data, pos, good = fh.read(), 0, 0
            while pos + _HDR.size <= len(data):
                crc, n = _HDR.unpack_from(data, pos)
                body = data[pos + _HDR.size: pos + _HDR.size + n]
                if len(body) < n or zlib.crc32(body) != crc:
                    break
                op, klen = _BODY.unpack_from(body)
                key = body[_BODY.size:_BODY.size + klen]
                yield op, key, body[_BODY.size + klen:]
                pos += _HDR.size + n
                good = pos
            if good < len(data):
                fh.truncate(good)
                fh.flush()
                os.fsync(fh.fileno())
