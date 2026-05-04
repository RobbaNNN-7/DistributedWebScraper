"""
clocks.py — Lamport Clocks + Vector Clocks

WHY BOTH?
  Lamport clock:  single integer per node, gives total ordering of all events.
                  Rule: tick on local event; on receive, max(local, recv)+1.
                  Limitation: if L(A)==L(B) we cannot tell if A caused B or they're concurrent.

  Vector clock:   one integer PER NODE. Shows causality precisely.
                  If v1 < v2 (every slot <=, at least one <) then event1 happened-before event2.
                  If neither v1<v2 nor v2<v1, the events are CONCURRENT — a race condition to resolve.

DEMO VALUE: store both in every scraped result.  The MapReduce reducer uses Lamport for
tie-breaking and VectorClock.concurrent() to flag conflicting writes to the same domain.
"""

import threading


class LamportClock:
    """Shared scalar clock. Thread-safe."""

    def __init__(self):
        self._time = 0
        self._lock = threading.Lock()

    def tick(self):
        """Increment for a local event; return new timestamp."""
        with self._lock:
            self._time += 1
            return self._time

    def update(self, received: int):
        """
        Called on receiving a message that carries sender's Lamport timestamp.
        Sets local = max(local, received) + 1.
        """
        with self._lock:
            self._time = max(self._time, received) + 1
            return self._time

    def value(self):
        with self._lock:
            return self._time


class VectorClock:
    """
    Per-node vector clock of size n_nodes.
    Each slot tracks how many events the owning node knows about from node i.
    """

    def __init__(self, node_id: int, n_nodes: int):
        self.node_id = node_id
        self.n       = n_nodes
        self._vec    = [0] * n_nodes
        self._lock   = threading.Lock()

    def tick(self):
        """Local event: increment own slot, return copy of vector."""
        with self._lock:
            self._vec[self.node_id] += 1
            return list(self._vec)

    def update(self, received: list):
        """
        Merge a received vector (element-wise max), then increment own slot.
        Called when receiving a result/message from another node.
        """
        with self._lock:
            for i in range(self.n):
                self._vec[i] = max(self._vec[i], received[i])
            self._vec[self.node_id] += 1
            return list(self._vec)

    def value(self):
        with self._lock:
            return list(self._vec)

    # Static comparison helpers 

    @staticmethod
    def happens_before(v1: list, v2: list) -> bool:
        """True if every slot of v1 <= v2 AND at least one is strictly less (v1 → v2)."""
        return all(a <= b for a, b in zip(v1, v2)) and any(a < b for a, b in zip(v1, v2))

    @staticmethod
    def concurrent(v1: list, v2: list) -> bool:
        """True if neither v1→v2 nor v2→v1.  These events are causally unrelated."""
        hb = VectorClock.happens_before
        return not hb(v1, v2) and not hb(v2, v1)