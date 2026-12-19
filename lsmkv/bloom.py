"""Bloom filter with double hashing (Kirsch and Mitzenmacher): h_i(x) = h1(x) + i * h2(x) mod m."""
from __future__ import annotations
import hashlib, math


class BloomFilter:
    def __init__(self, m_bits: int, k: int, bits: bytearray | None = None):
        self.m, self.k = max(8, m_bits), max(1, k)
        self.bits = bits if bits is not None else bytearray((self.m + 7) // 8)

    @classmethod
    def for_capacity(cls, n: int, bits_per_key: int = 10) -> "BloomFilter":
        m = max(8, n * bits_per_key)
        return cls(m, max(1, round(bits_per_key * math.log(2))))   # optimal k = (m/n) ln 2

    def _positions(self, key: bytes):
        d = hashlib.blake2b(key, digest_size=16).digest()
        h1, h2 = int.from_bytes(d[:8], "little"), int.from_bytes(d[8:], "little") | 1
        return ((h1 + i * h2) % self.m for i in range(self.k))

    def add(self, key: bytes) -> None:
        for p in self._positions(key):
            self.bits[p >> 3] |= 1 << (p & 7)

    def might_contain(self, key: bytes) -> bool:
        return all(self.bits[p >> 3] & (1 << (p & 7)) for p in self._positions(key))

    @staticmethod
    def theoretical_fpr(bits_per_key: int, k: int) -> float:
        return (1 - math.exp(-k / bits_per_key)) ** k
