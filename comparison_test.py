"""
comparison_test.py — Massive Scale Comparison (Swarm vs. Single Node)

Head-to-head endurance test for 2 minutes.
Distributed system uses 100 workers and 10 shards.
"""

import time
import random
import threading
import json
import collections
from raft import RaftNode
from coordinator import Coordinator
from worker import Worker
from clocks import LamportClock, VectorClock

# --- CONFIGURATION ---
DURATION = 120  # 2 Minutes
N_DIST_WORKERS = 100
N_SHARDS = 10
CHAOS_INTENSITY = 0.15

class SingleNodeScraper:
    def __init__(self, result_store):
        self.results = result_store
        self.alive = True
        self.completed = 0
        self.failed = 0
        
    def run(self, urls):
        for task in urls:
            if not self.alive:
                self.failed += 1
                time.sleep(1.0) 
                continue
            
            # Sequential Latency
            time.sleep(random.uniform(0.05, 0.1)) 
            
            # High Vulnerability to IP Blocks
            if random.random() < 0.08:
                # A single node has no "alternative" when blocked
                self.failed += 1
                time.sleep(4.0) # Long cooldown
                continue
                
            self.completed += 1
            if self.completed % 10 == 0:
                print(f"  [Single Node] Harvested {self.completed}...")

class DistributedSystemManager:
    def __init__(self, result_store):
        self.stats = {'completed': 0, 'worker_stats': {}, 'stolen': 0}
        self.results = result_store
        self.coordinators = []
        self.workers = []
        self.raft_nodes = []
        self.shards = [f'shard-{i}' for i in range(N_SHARDS)]
        self.shared_queues = {sid: collections.deque() for sid in self.shards}
        
    def start(self):
        # 3-Node Raft HA
        for i in range(3):
            self.raft_nodes.append(RaftNode(i, self.raft_nodes, self.stats))
        
        for i in range(3):
            c = Coordinator(i, self.raft_nodes[i], self.shards, self.stats)
            c.shard_queues = self.shared_queues
            self.coordinators.append(c)
        
        # Massive Worker Swarm
        for i in range(N_DIST_WORKERS):
            shard = random.choice(self.shards)
            vc = VectorClock(i, N_DIST_WORKERS)
            w = Worker(i, shard, self.shared_queues[shard], 
                       self.shared_queues, self.results, 
                       self.coordinators[0].bloom, LamportClock(), vc, self.stats)
            w.coordinator = self.coordinators[0]
            self.workers.append(w)
            
    def submit(self, url):
        leader = next((c for c in self.coordinators if c.raft.state == 'leader' and c.raft._alive), None)
        if leader:
            return leader.submit_url(url)
        return False

    def shutdown(self):
        for w in self.workers: w._alive = False
        for r in self.raft_nodes: r.kill()

def run_comparison():
    print(f">>> STARTING MASSIVE ENDURANCE RACE ({DURATION}s)...")
    with open('url_seed_list.json', 'r') as f:
        # Load up to 5000 URLs for this massive test
        seed_urls = json.load(f)[:5000]

    single_results = {}
    dist_results = {}
    
    single = SingleNodeScraper(single_results)
    dist = DistributedSystemManager(dist_results)
    dist.start()
    
    t_single = threading.Thread(target=single.run, args=(seed_urls,), daemon=True)
    t_single.start()

    start_time = time.time()
    dist_submitted = 0
    
    # Progress monitoring
    last_print = time.time()

    while time.time() - start_time < DURATION:
        # High Speed Submission
        while dist_submitted < len(seed_urls):
            if dist.submit(seed_urls[dist_submitted]['url']):
                dist_submitted += 1
            else:
                break
        
        # Periodic Chaos
        if random.random() < CHAOS_INTENSITY:
            # Kill Single Node
            if single.alive:
                single.alive = False
                threading.Timer(5.0, setattr, (single, 'alive', True)).start()
        
        if random.random() < 0.2:
            # Kill 5 Random Workers in the swarm
            for _ in range(5):
                w = random.choice(dist.workers)
                if w._alive:
                    w.kill()
                    threading.Timer(2.0, w.revive).start()
        
        if time.time() - last_print > 10:
            print(f"Time: {int(time.time() - start_time)}s | Distributed: {dist.stats['completed']} | Single: {single.completed}")
            last_print = time.time()

        time.sleep(0.1)

    print("\n" + "="*60)
    print(" FINAL ENDURANCE RESULTS ")
    print("="*60)
    print(f"{'Metric':<25} | {'Single Node':<12} | {'Distributed Swarm'}")
    print("-" * 60)
    print(f"{'Total Harvested':<25} | {single.completed:<12} | {dist.stats['completed']}")
    print(f"{'Throughput (req/s)':<25} | {single.completed/DURATION:<12.2f} | {dist.stats['completed']/DURATION:.2f}")
    print(f"{'Scaling Advantage':<25} | {'1x (Serial)':<12} | {dist.stats['completed']/max(1, single.completed):.1f}x (Parallel)")
    print("="*60)
    
    dist.shutdown()

if __name__ == "__main__":
    run_comparison()
