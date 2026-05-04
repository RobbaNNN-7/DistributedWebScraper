"""
experiments.py — Automated Reliability & Performance Analysis

This script runs controlled experiments to benchmark the system's:
1. Fault Tolerance (Raft & WAL recovery)
2. Scalability (Work Stealing throughput)
3. Consistency (Deduplication & Mapping accuracy)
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
from bloom import BloomFilter
from mapreduce import MapReducePipeline

class ExperimentSuite:
    def __init__(self, duration=15):
        self.duration = duration
        self.results = {}

    def run_trial(self, name, worker_fail_rate=0.0, coord_fail_rate=0.0, lambda_val=0.04):
        print(f"\n>>> Starting Trial: {name} (Duration: {self.duration}s)")
        
        # Setup shared state
        stats = {
            'completed': 0, 'failed': 0, 'blocks': 0, 'stolen': 0,
            'recovered': 0, 'dedup_hits': 0, 'replications': 0,
            'raft_elections': 0, 'worker_stats': {}
        }
        result_store = {}
        lamport = LamportClock()
        
        # Setup shared shard queues for the simulation
        shards = ['shard-0', 'shard-1']
        shared_queues = {sid: collections.deque() for sid in shards}
        
        # 1. Init Cluster
        raft_nodes = []
        for i in range(3):
            raft_nodes.append(RaftNode(i, raft_nodes, stats))
        
        coordinators = []
        for i in range(3):
            c = Coordinator(i, raft_nodes[i], shards, stats)
            c.shard_queues = shared_queues # All share the same logical queues
            coordinators.append(c)
        
        workers = []
        for i in range(4):
            shard = shards[i % 2]
            wid = i
            vc = VectorClock(wid, 4)
            w = Worker(wid, shard, shared_queues[shard], 
                       shared_queues, result_store, 
                       coordinators[0].bloom, lamport, vc, stats, lambda_val)
            w.coordinator = coordinators[0]
            w.set_heartbeat_callback(coordinators[0].receive_heartbeat)
            workers.append(w)

        # 2. Simulation Loop
        start = time.time()
        tasks_submitted = 0
        
        # Load seed URLs
        with open('url_seed_list.json', 'r') as f:
            seed_urls = json.load(f)

        while time.time() - start < self.duration:
            # Task injection
            leader = next((c for c in coordinators if c.raft.state == 'leader' and c.raft._alive), None)
            if leader and tasks_submitted < len(seed_urls):
                if leader.submit_url(seed_urls[tasks_submitted]['url']):
                    tasks_submitted += 1
            
            # Failure injection
            if random.random() < coord_fail_rate:
                c = random.choice(coordinators)
                if c.raft._alive: 
                    c.raft.kill()
                    threading.Timer(2.0, c.raft.revive).start()
            
            if random.random() < worker_fail_rate:
                w = random.choice(workers)
                if w._alive:
                    w.kill()
                    threading.Timer(1.5, w.revive).start()
            
            time.sleep(0.1)

        # 3. Collect Metrics
        time.sleep(2) # Grace period for final tasks
        total_done = stats['completed']
        success_rate = (total_done / tasks_submitted) * 100 if tasks_submitted > 0 else 0
        
        # Accuracy check: compare collected content with ground truth
        with open('mock_web_content.json', 'r') as f:
            ground_truth = json.load(f)
        
        corrupted = 0
        for url, data in result_store.items():
            if url in ground_truth:
                if data['content'] != ground_truth[url]['content']:
                    corrupted += 1
        
        self.results[name] = {
            'tasks_submitted': tasks_submitted,
            'completed': total_done,
            'success_rate': f"{success_rate:.1f}%",
            'blocks': stats['blocks'],
            'stolen': stats['stolen'],
            'recovered': stats['recovered'],
            'raft_elections': stats['raft_elections'],
            'data_integrity': "PASSED" if corrupted == 0 else f"FAILED ({corrupted} mismatch)",
            'throughput': f"{total_done / self.duration:.1f} req/s"
        }
        
        # Cleanup
        for w in workers: w._alive = False
        for c in coordinators: c.raft.kill()

    def report(self):
        print("\n" + "="*60)
        print(" FINAL EXPERIMENTAL ANALYSIS REPORT ")
        print("="*60)
        print(f"{'Trial Name':<20} | {'Success':<8} | {'Integrity':<10} | {'Throughput':<10}")
        print("-" * 60)
        for name, m in self.results.items():
            print(f"{name:<20} | {m['success_rate']:<8} | {m['data_integrity']:<10} | {m['throughput']:<10}")
        
        print("\nDetailed Stats:")
        print(json.dumps(self.results, indent=2))
        
        with open('experiment_results.json', 'w') as f:
            json.dump(self.results, f, indent=2)

if __name__ == "__main__":
    suite = ExperimentSuite(duration=10)
    
    # Test 1: Baseline (Stable environment)
    suite.run_trial("Baseline", worker_fail_rate=0.0, coord_fail_rate=0.0)
    
    # Test 2: Chaos (High failure rates)
    suite.run_trial("Chaos_Monkey", worker_fail_rate=0.15, coord_fail_rate=0.1)
    
    # Test 3: High Intensity (Aggressive scraping → more blocks)
    suite.run_trial("High_Pressure", worker_fail_rate=0.05, lambda_val=0.15)
    
    suite.report()
