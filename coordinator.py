"""
coordinator.py — The Cluster Brain

The coordinator manages:
  1. Task Admission: Checks Bloom Filter, applies Token Bucket rate limits.
  2. Sharding: Uses ConsistentHashRing to assign URLs to shards.
  3. High Availability: Uses Raft (raft.py) to replicate task state.
  4. Health Monitoring: Receives heartbeats from workers.
  5. Gossip: Periodic merge of Bloom Filters across shards.
  6. Rate Limiting: Token Bucket per domain.
"""

import time
import threading
import collections
import logging
import random
from bloom import BloomFilter
from consistent_hash import ConsistentHashRing

logger = logging.getLogger('coordinator')

class TokenBucket:
    def __init__(self, rate: float, capacity: float):
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity
        self.last_update = time.time()
        self._lock = threading.Lock()

    def consume(self, amount: int = 1) -> bool:
        with self._lock:
            now = time.time()
            elapsed = now - self.last_update
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.last_update = now
            
            if self.tokens >= amount:
                self.tokens -= amount
                return True
            return False

class Coordinator:
    def __init__(self, node_id: int, raft_node, shards: list, stats: dict):
        self.node_id = node_id
        self.raft = raft_node
        self.shards = shards
        self.stats = stats
        
        self.ring = ConsistentHashRing(shards)
        self.bloom = BloomFilter(capacity=100_000)
        
        # Domain -> TokenBucket
        self.rate_limits = {}
        self.rate_limit_default = (50.0, 100.0) # High speed for simulation

        # Worker monitoring
        self.worker_heartbeats = {} # wid -> timestamp
        self.worker_to_shard = {}   # wid -> shard_id
        
        # Shard queues can be passed in as a shared dict to simplify simulation
        self.shard_queues = {sid: collections.deque() for sid in shards}
        
        self._lock = threading.Lock()
        self._alive = True
        
        # 1. Monitor cluster health
        self._thread = threading.Thread(target=self._monitor_cluster, daemon=True)
        self._thread.start()

        # 2. DISPATCHER: Pulls from Raft committed log and moves to shard queues
        self._dispatch_thread = threading.Thread(target=self._raft_dispatcher, daemon=True)
        self._dispatch_thread.start()

    def _raft_dispatcher(self):
        """
        State Machine Pattern: 
        All nodes track the committed log, but only the current LEADER dispatches
        to the shared queues. This prevents duplication during leadership changes.
        """
        last_applied = -1
        while self._alive:
            with self.raft._com_lock:
                while last_applied < len(self.raft.committed) - 1:
                    last_applied += 1
                    if self.raft.state == 'leader':
                        task = self.raft.committed[last_applied]
                        self._dispatch(task)
            time.sleep(0.1)

    def add_worker(self, wid: int, shard_id: int):
        with self._lock:
            self.worker_to_shard[wid] = shard_id
            self.worker_heartbeats[wid] = time.time()

    def receive_heartbeat(self, wid: int):
        with self._lock:
            self.worker_heartbeats[wid] = time.time()

    def submit_url(self, url: str):
        """Admission control for a new URL. Now ASYNC via Raft log."""
        # 1. Bloom Filter check (Deduplication)
        if self.bloom.check(url):
            self.stats['dedup_hits'] = self.stats.get('dedup_hits', 0) + 1
            return False

        # 2. Rate Limiting (Token Bucket)
        domain = url.split('/')[0]
        if domain not in self.rate_limits:
            self.rate_limits[domain] = TokenBucket(*self.rate_limit_default)
        
        if not self.rate_limits[domain].consume():
            self.stats['rate_limited'] = self.stats.get('rate_limited', 0) + 1
            return False

        # 3. Raft Replication (Async)
        if self.raft.state != 'leader':
            return False

        task = {'url': url, 'retries': 0, 'ts': time.time()}
        # Start a background thread to submit so we don't block the caller
        threading.Thread(target=self.raft.submit_task, args=(task,), daemon=True).start()
        self.bloom.add(url)
        return True

    def _dispatch(self, task: dict):
        """Assign task to the correct shard queue based on consistent hashing."""
        domain = task['url'].split('/')[0]
        shard_id = self.ring.get_node(domain)
        if shard_id is not None:
            self.shard_queues[shard_id].append(task)

    def redistribute_task(self, task: dict, from_wid: int):
        """Handle task failure (e.g. IP block) by re-queueing."""
        shard_id = self.worker_to_shard.get(from_wid)
        if shard_id is not None:
            # Re-queue with priority (at the front)
            self.shard_queues[shard_id].appendleft(task)

    def _monitor_cluster(self):
        """Background loop for health checks and gossip."""
        while self._alive:
            time.sleep(0.5)
            now = time.time()
            
            # 1. Failure Detection (Heartbeats)
            with self._lock:
                dead_workers = []
                for wid, last_hb in self.worker_heartbeats.items():
                    if now - last_hb > 0.5: # 5 heartbeats missed (100ms interval)
                        dead_workers.append(wid)
                
                for wid in dead_workers:
                    logger.warning(f"Coordinator detected Worker {wid} DEAD")
                    # In a real system, we'd trigger task redistribution here
                    # though workers' own WAL/deques handle much of this.
                    del self.worker_heartbeats[wid]

            # 2. Gossip Simulation (Merge Bloom Filters)
            # In this sim, we have one Bloom Filter in the leader coordinator.
            # In a real distributed setup, we'd merge bitsets here.
            
    def shutdown(self):
        self._alive = False
