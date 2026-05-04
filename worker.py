"""
worker.py — Worker Node

Each worker runs as a daemon thread and:
  1. Pulls tasks from its own shard deque (double-ended queue).
  2. Simulates scraping: random latency + deterministic content seeded by URL hash.
  3. Tracks requests per domain and applies:
       P(block) = 1 - e^(-λ * request_count)   [exponential blocking curve]
  4. Manages a per-domain Circuit Breaker (closed → open → half-open → closed).
  5. Writes a WAL entry BEFORE starting a task (crash-safe recovery).
  6. On idle (own deque empty), steals from the back of the BUSIEST peer deque.
  7. Sends heartbeats to the coordinator every 100ms.

CIRCUIT BREAKER STATES:
  CLOSED    → normal, requests flow through.
  OPEN      → blocked; enter exponential backoff cooldown (2^n * BASE_BACKOFF).
  HALF_OPEN → after cooldown, probe ONE request; success → CLOSED, fail → OPEN again.

WORK STEALING:
  First tries within own shard, then cross-shard.  Steals from the BACK of the
  victim's deque (front = high-priority tasks, back = recently added).
"""

import threading
import time
import random
import hashlib
import math
import collections
import logging
import json
import os

CB_CLOSED    = 'closed'
CB_OPEN      = 'open'
CB_HALF_OPEN = 'half_open'

BASE_BACKOFF = 0.3   # seconds for first backoff; doubles each block: 0.3, 0.6, 1.2 …

logger = logging.getLogger('worker')


# Global Mock Web Cache (shared across all workers to simulate the "Internet")
_MOCK_WEB = {}
if os.path.exists('mock_web_content.json'):
    with open('mock_web_content.json', 'r') as f:
        _MOCK_WEB = json.load(f)

def _fetch_mock_data(url: str) -> dict:
    """
    Simulates fetching data from a server.
    If the URL exists in our mock_web_content.json, we return that data.
    Otherwise, we fallback to deterministic generation.
    """
    if url in _MOCK_WEB:
        return _MOCK_WEB[url]
    
    # Fallback to procedural generation if not in the pre-defined list
    domain = url.split('/')[0]
    seed   = int(hashlib.md5(url.encode()).hexdigest(), 16) % (2**31)
    rng    = random.Random(seed)
    vocab_base = ['distributed', 'system', 'cluster', 'node', 'data', 'parallel']
    active_vocab = vocab_base + ['content', 'web', 'page']
    n = rng.randint(60, 200)
    return {
        'content': ' '.join(rng.choices(active_vocab, k=n)),
        'author': 'Procedural-Bot',
        'timestamp': time.time(),
        'quality_score': rng.random()
    }


class Worker:

    def __init__(self, worker_id: int, shard_id: int,
                 task_deque: collections.deque,
                 all_deques: dict,          # shard_id → deque
                 result_store: dict,
                 bloom,                     # BloomFilter
                 lamport,                   # LamportClock (shared)
                 vector_clock,              # VectorClock (per worker)
                 stats: dict,
                 lambda_param: float = 0.04):

        self.wid        = worker_id
        self.shard_id   = shard_id
        self.deque      = task_deque
        self.all_deques = all_deques
        self.results    = result_store
        self.bloom      = bloom
        self.lamport    = lamport
        self.vc         = vector_clock
        self.stats      = stats
        self.lam        = lambda_param

        # Reference to coordinator — set after coordinator creation
        self.coordinator = None

        # Domain-level request counters drive the block probability
        self._req_count  = {}       # domain → int

        # Circuit breaker tables
        self._cb_state   = {}       # domain → CB_CLOSED | CB_OPEN | CB_HALF_OPEN
        self._cb_exp     = {}       # domain → block count (exponent for backoff)
        self._cb_until   = {}       # domain → float (resume timestamp)

        # Write-Ahead Log: each entry is a dict with url, lamport_ts, status
        self._wal        = []
        self._wal_lock   = threading.Lock()

        # Heartbeat
        self._last_hb    = time.time()
        self._hb_cb      = None     # callback → coordinator.receive_heartbeat(wid)

        self._alive      = True

        # Per-worker stats slot (initialised here so dashboard never KeyErrors)
        self.stats['worker_stats'].setdefault(worker_id, {
            'completed': 0, 'failed': 0, 'blocks': 0, 'stolen': 0
        })

        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"worker-{worker_id}")
        self._thread.start()

    # Public control

    def set_heartbeat_callback(self, cb):
        self._hb_cb = cb

    def kill(self):
        """Simulate a node crash."""
        self._alive = False
        logger.warning(f"Worker {self.wid} CRASHED")

    def revive(self):
        """
        Recover from crash.
        Re-queue any WAL tasks that were 'in_progress' at crash time —
        they go to the FRONT of the deque (priority recovery).
        """
        self._alive = True
        self._recover_from_wal()
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"worker-{self.wid}")
        self._thread.start()
        logger.info(f"Worker {self.wid} REVIVED")

    def get_load(self) -> int:
        return len(self.deque)


    # Circuit Breaker helpers


    def _cb_check(self, domain: str) -> str:
        """Return effective CB state, transitioning OPEN→HALF_OPEN if cooldown expired."""
        state = self._cb_state.get(domain, CB_CLOSED)
        if state == CB_OPEN and time.time() >= self._cb_until.get(domain, 0):
            self._cb_state[domain] = CB_HALF_OPEN
            return CB_HALF_OPEN
        return state

    def _cb_trip(self, domain: str):
        """Trip breaker after an IP block. Exponential backoff."""
        n = self._cb_exp.get(domain, 0) + 1
        self._cb_exp[domain]   = n
        self._cb_state[domain] = CB_OPEN
        cooldown = (2 ** min(n, 7)) * BASE_BACKOFF   # cap at 2^7 * 0.3 = 38.4s
        self._cb_until[domain] = time.time() + cooldown
        self.stats['blocks'] = self.stats.get('blocks', 0) + 1
        self.stats['worker_stats'][self.wid]['blocks'] += 1
        logger.debug(f"Worker {self.wid} CB TRIPPED on {domain} "
                     f"(cooldown={cooldown:.1f}s, attempt={n})")

    def _cb_close(self, domain: str):
        self._cb_state[domain] = CB_CLOSED
        self._cb_exp[domain]   = 0


    # Core task processing

    def _block_prob(self, domain: str) -> float:
        """P(IP block) = 1 - e^(-λ * request_count). Grows exponentially with frequency."""
        n = self._req_count.get(domain, 0)
        return 1.0 - math.exp(-self.lam * n)

    def _process(self, task: dict):
        """
        Execute one scraping task.
        Returns (result_dict, status) where status ∈ {'success','blocked','cb_open'}.
        """
        url    = task['url']
        domain = url.split('/')[0]

        #  Circuit breaker gate 
        cb = self._cb_check(domain)
        if cb == CB_OPEN:
            return None, 'cb_open'

        # WAL: record BEFORE doing any work 
        lc = self.lamport.tick()
        with self._wal_lock:
            wal_idx = len(self._wal)
            self._wal.append({'url': url, 'lc': lc, 'status': 'in_progress'})

        # Increment domain request counter 
        self._req_count[domain] = self._req_count.get(domain, 0) + 1

        #  Simulate network latency 
        latency = random.uniform(0.003, 0.07)
        time.sleep(latency)

        # IP block probability fires? 
        if random.random() < self._block_prob(domain):
            self._cb_trip(domain)
            with self._wal_lock:
                self._wal[wal_idx]['status'] = 'blocked'
            return None, 'blocked'

        # Half-open probe succeeded: close the breaker 
        if cb == CB_HALF_OPEN:
            self._cb_close(domain)

        # "Fetch" data from our mock internet
        web_data = _fetch_mock_data(url)
        content = web_data['content']

        #  Update logical clocks 
        vc  = self.vc.tick()
        lc2 = self.lamport.tick()

        # WAL: mark done 
        with self._wal_lock:
            self._wal[wal_idx]['status'] = 'done'

        return {
            'url':     url,
            'domain':  domain,
            'content': content,
            'lamport': lc2,
            'vector':  vc,
            'worker':  self.wid,
            'latency': latency,
            'ts':      time.time(),
            'author':  web_data.get('author'),
            'quality': web_data.get('quality_score', 0.5),
            'is_chunk': task.get('is_chunk', False),
            'chunk_id': task.get('chunk_id', None)
        }, 'success'

    def _record(self, task: dict, result, status: str):
        """Store result or re-queue failed task via coordinator."""
        if status == 'success':
            # Simulation of Replication Factor R=2
            # We "write" to two simulated storage slots
            self.results[task['url']] = result
            # Mock replication
            peer_wid = (self.wid + 1) % len(self.stats['worker_stats'])
            # result_store is shared in this simulation, but we track replication
            self.stats['replications'] = self.stats.get('replications', 0) + 1
            
            self.stats['completed'] = self.stats.get('completed', 0) + 1
            self.stats['worker_stats'][self.wid]['completed'] += 1
        else:
            self.stats['failed'] = self.stats.get('failed', 0) + 1
            self.stats['worker_stats'][self.wid]['failed'] += 1
            # Bump retry counter; coordinator redistributes if under limit
            retries = task.get('retries', 0)
            if retries < 3 and self.coordinator:
                task['retries'] = retries + 1
                self.coordinator.redistribute_task(task, self.wid)


    # Work stealing


    def _try_steal(self) -> bool:
        """
        Steal one task from the back of the BUSIEST peer deque.
        Front = high-priority / recently queued tasks (don't steal those).
        Back  = lower-priority overflow tasks (safe to steal).
        """
        best_sid  = None
        best_len  = 0
        # Prefer within own shard category first, then cross-shard
        for sid, dq in self.all_deques.items():
            if sid != self.shard_id and len(dq) > best_len:
                best_len = len(dq)
                best_sid = sid

        if best_sid is None or best_len == 0:
            return False

        try:
            task = self.all_deques[best_sid].pop()   # steal from back
            self.stats['stolen'] = self.stats.get('stolen', 0) + 1
            self.stats['worker_stats'][self.wid]['stolen'] += 1
            result, status = self._process(task)
            self._record(task, result, status)
            return True
        except IndexError:
            return False


    # WAL Recovery


    def _recover_from_wal(self):
        """Re-queue in-progress tasks that were lost in the crash."""
        with self._wal_lock:
            recovered = 0
            for entry in self._wal:
                if entry['status'] == 'in_progress':
                    self.deque.appendleft({'url': entry['url'], 'retries': 0})
                    entry['status'] = 'recovered'
                    recovered += 1
            if recovered:
                self.stats['recovered'] = self.stats.get('recovered', 0) + recovered
                logger.info(f"Worker {self.wid} WAL-recovered {recovered} tasks")

    # Main loop

    def _run(self):
        while self._alive:
            # Heartbeat
            if time.time() - self._last_hb > 0.1:
                self._last_hb = time.time()
                if self._hb_cb:
                    self._hb_cb(self.wid)

            # Own deque
            if self.deque:
                try:
                    task = self.deque.popleft()
                except IndexError:
                    time.sleep(0.005)
                    continue
                result, status = self._process(task)
                self._record(task, result, status)
            else:
                # Work stealing (idle)
                stolen = self._try_steal()
                if not stolen:
                    time.sleep(0.01)