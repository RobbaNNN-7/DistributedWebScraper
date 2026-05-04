"""
consistent_hash.py — Domain-Based Sharding with Consistent Hashing

WHY CONSISTENT HASHING?
  In a standard hash (hash(key) % N), adding/removing a node remaps ~100% of keys.
  In consistent hashing, only 1/N of keys are remapped.

IMPLEMENTATION:
  - Hash the domain name onto a ring (0 to 2^32-1).
  - Each physical node is placed at multiple (k=150) "virtual" positions on the ring.
  - This ensures a uniform distribution of domains even with few nodes.
  - To find the shard for a domain: hash(domain) → find the first node clockwise on the ring.
"""

import hashlib
import bisect

class ConsistentHashRing:
    def __init__(self, nodes=None, virtual_nodes=150):
        """
        nodes: list of shard IDs (integers or strings)
        virtual_nodes: number of points on the ring per physical node
        """
        self.virtual_nodes = virtual_nodes
        self.ring = {}        # hash -> node_id
        self.sorted_keys = [] # sorted hashes for binary search

        if nodes:
            for node in nodes:
                self.add_node(node)

    def add_node(self, node_id):
        """Add a node (shard) to the ring with k virtual positions."""
        for i in range(self.virtual_nodes):
            h = self._hash(f"{node_id}:{i}")
            self.ring[h] = node_id
            bisect.insort(self.sorted_keys, h)

    def remove_node(self, node_id):
        """Remove a node and all its virtual positions."""
        for i in range(self.virtual_nodes):
            h = self._hash(f"{node_id}:{i}")
            if h in self.ring:
                del self.ring[h]
                self.sorted_keys.remove(h)

    def get_node(self, key: str):
        """Find the nearest node clockwise for the given key (URL or domain)."""
        if not self.ring:
            return None
        
        h = self._hash(key)
        idx = bisect.bisect_right(self.sorted_keys, h)
        
        # If we reached the end of the ring, wrap around to the first node
        if idx == len(self.sorted_keys):
            idx = 0
            
        return self.ring[self.sorted_keys[idx]]

    def _hash(self, key: str) -> int:
        """32-bit hash for the ring."""
        return int(hashlib.md5(key.encode()).hexdigest(), 16) & 0xFFFFFFFF
