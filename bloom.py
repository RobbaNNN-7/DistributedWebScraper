"""
bloom.py — Bloom Filter for URL Deduplication

WHY A BLOOM FILTER?
  A hash set of 10M URLs uses ~400 MB RAM.  A Bloom filter achieving 1% false-positive
  rate for the same set uses only ~95 MB and O(1) lookup time.

  Trade-off accepted:
    False positives → occasionally skip a URL that was NOT actually scraped. (OK)
    False negatives → IMPOSSIBLE by design. We never scrape the same URL twice.

DISTRIBUTED USE:
  Each domain shard has its own BloomFilter.  The gossip protocol merges them
  by OR-ing the bit arrays — if any shard has seen a URL, all shards will soon know.

MATH:
  Optimal bit count  m = -n·ln(p) / (ln2)²
  Optimal hash count k = (m/n)·ln2
  where n = expected items, p = target false-positive rate.
"""

import math
import hashlib
import threading


class BloomFilter:

    def __init__(self, capacity: int = 50_000, error_rate: float = 0.01):
        self.capacity   = capacity
        self.error_rate = error_rate

        # Optimal parameters
        self.bit_count  = max(8, int(-capacity * math.log(error_rate) / (math.log(2) ** 2)))
        self.hash_count = max(1, int((self.bit_count / capacity) * math.log(2)))

        self._bits = bytearray(self.bit_count // 8 + 1)
        self._lock = threading.Lock()
        self._n    = 0   # approximate item count

    def add(self, item: str):
        with self._lock:
            for seed in range(self.hash_count):
                idx = self._hash(item, seed)
                self._bits[idx >> 3] |= (1 << (idx & 7))
            self._n += 1

    def check(self, item: str) -> bool:
        """
        Returns True if item was PROBABLY added before (may false-positive).
        Returns False only if item is DEFINITELY NOT in the set.
        """
        for seed in range(self.hash_count):
            idx = self._hash(item, seed)
            if not (self._bits[idx >> 3] & (1 << (idx & 7))):
                return False
        return True

    def merge_from(self, other: "BloomFilter"):
        """
        Gossip merge: OR the two bit arrays.
        After merge, this filter reflects the union of both sets.
        Requires identical bit_count (same construction parameters).
        """
        if other.bit_count != self.bit_count:
            return  # incompatible filter sizes
        with self._lock:
            with other._lock:
                for i in range(len(self._bits)):
                    self._bits[i] |= other._bits[i]

    @property
    def fill_ratio(self) -> float:
        """Fraction of bits set to 1. Useful for monitoring saturation."""
        set_bits = sum(bin(b).count('1') for b in self._bits)
        return set_bits / self.bit_count

    @property
    def item_count(self):
        return self._n

    def _hash(self, item: str, seed: int) -> int:
        """k independent hash functions via seed prefix."""
        raw = hashlib.sha256(f"{seed}|{item}".encode()).digest()
        # Use first 8 bytes as int, mod bit_count
        return int.from_bytes(raw[:8], 'little') % self.bit_count