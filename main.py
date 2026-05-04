"""
main.py — Simulation Runner & Dashboard

Ties all components together:
  - 3 Raft Coordinators for HA.
  - N Workers across M Shards.
  - Injects failures (Coordinator crashes, Worker crashes).
  - Live terminal dashboard showing cluster state.
"""

import time
import random
import logging
import sys
import collections
import json
import os
import threading
from raft import RaftNode
from coordinator import Coordinator
from worker import Worker
from clocks import LamportClock, VectorClock
from bloom import BloomFilter
from mapreduce import MapReducePipeline

# Configuration
N_COORDINATORS = 3
N_SHARDS = 4
WORKERS_PER_SHARD = 2
TOTAL_WORKERS = N_SHARDS * WORKERS_PER_SHARD

# Simulation parameters
DOMAINS = [
    'news.com', 'tech-blog.org', 'sports-central.net', 'finance-daily.com',
    'science-hub.edu', 'shop-easy.io', 'social-pulse.me', 'dev-docs.io'
]

# Shared simulation state
stats = {
    'completed': 0,
    'failed': 0,
    'blocks': 0,
    'stolen': 0,
    'recovered': 0,
    'dedup_hits': 0,
    'rate_limited': 0,
    'replications': 0,
    'raft_elections': 0,
    'worker_stats': {}
}

result_store = {}
lamport = LamportClock()

def clear_screen():
    print("\033[H\033[J", end="")

def print_dashboard(coordinators, workers):
    clear_screen()
    print("="*80)
    print(f" DISTRIBUTED WEB SCRAPER SIMULATION   (t={time.time():.1f})")
    print("="*80)
    
    # Coordinator state
    print("\n[COORDINATORS (RAFT)]")
    leader_found = False
    for c in coordinators:
        state = c.raft.state
        if state == 'leader':
            leader_found = True
            marker = "★"
        else:
            marker = " "
        alive = "ALIVE" if c.raft._alive else "DEAD "
        print(f"  Node {c.node_id}: {alive} | {marker} {state.upper():<9} | Log: {len(c.raft.log):<4} | Committed: {len(c.raft.committed)}")

    # Worker state
    print("\n[WORKERS]")
    print(f"  {'ID':<4} {'SHARD':<8} {'STATE':<8} {'LOAD':<5} {'DONE':<6} {'FAIL':<5} {'BLOCK':<6} {'STOLEN':<6}")
    for w in workers:
        alive = "ALIVE" if w._alive else "DEAD"
        load = w.get_load()
        w_stats = stats['worker_stats'].get(w.wid, {})
        print(f"  {w.wid:<4} {w.shard_id:<8} {alive:<8} {load:<5} {w_stats.get('completed',0):<6} {w_stats.get('failed',0):<5} {w_stats.get('blocks',0):<6} {w_stats.get('stolen',0):<6}")

    # Global Metrics
    print("\n[METRICS]")
    print(f"  Completed: {stats['completed']:<8} Failed: {stats['failed']:<8} IP Blocks: {stats['blocks']}")
    print(f"  Dedup Hits: {stats['dedup_hits']:<7} Rate Ltd: {stats['rate_limited']:<8} Replicated: {stats['replications']}")
    print(f"  Stolen: {stats['stolen']:<11} Recovered: {stats['recovered']:<7} Raft Elec: {stats['raft_elections']}")
    print(f"  Result Store Size: {len(result_store)}")
    print("="*80)

def main():
    # Setup logging
    logging.basicConfig(level=logging.ERROR)
    
    # 1. Initialize Raft Cluster
    raft_nodes = []
    for i in range(N_COORDINATORS):
        # The RaftNode constructor starts its own thread
        node = RaftNode(i, raft_nodes, stats)
        raft_nodes.append(node)

    # 2. Initialize Coordinators
    coordinators = []
    shards = [f"shard-{i}" for i in range(N_SHARDS)]
    for i in range(N_COORDINATORS):
        coord = Coordinator(i, raft_nodes[i], shards, stats)
        coordinators.append(coord)

    # 3. Initialize Workers
    workers = []
    wid = 0
    for shard_id in shards:
        for _ in range(WORKERS_PER_SHARD):
            vc = VectorClock(wid, TOTAL_WORKERS)
            # Find a coordinator to send heartbeats to (any one, but usually the leader)
            # For simplicity in this simulation, workers send to coordinator matching their shard_id % N_COORDINATORS
            c_idx = (wid % N_COORDINATORS)
            
            worker = Worker(
                worker_id=wid,
                shard_id=shard_id,
                task_deque=coordinators[c_idx].shard_queues[shard_id],
                all_deques=coordinators[c_idx].shard_queues,
                result_store=result_store,
                bloom=coordinators[c_idx].bloom,
                lamport=lamport,
                vector_clock=vc,
                stats=stats,
                lambda_param=0.06 # Slightly higher intensity for demo
            )
            worker.coordinator = coordinators[c_idx]
            worker.set_heartbeat_callback(coordinators[c_idx].receive_heartbeat)
            coordinators[c_idx].add_worker(wid, shard_id)
            workers.append(worker)
            wid += 1

    # Load seed URLs if available
    seed_urls = []
    if os.path.exists('url_seed_list.json'):
        with open('url_seed_list.json', 'r') as f:
            seed_urls = json.load(f)
        print(f"Loaded {len(seed_urls)} URLs from seed list.")

    # 4. Simulation Loop
    try:
        start_time = time.time()
        url_idx = 0
        while time.time() - start_time < 30: # Run for 30 seconds
            # Submit URLs to the LEADER coordinator
            leader = None
            for c in coordinators:
                if c.raft.state == 'leader' and c.raft._alive:
                    leader = c
                    break
            
            if leader:
                if seed_urls and url_idx < len(seed_urls):
                    task_data = seed_urls[url_idx]
                    url = task_data['url']
                    domain = url.split('/')[0]
                    url_idx += 1
                else:
                    # Fallback to random if seed exhausted or not present
                    domain = random.choice(DOMAINS)
                    path = f"page-{random.randint(1, 1000)}"
                    url = f"{domain}/{path}"
                
                leader.submit_url(url)
                
                # Occasional "Large File" Chunk Download simulation
                if random.random() < 0.05:
                    file_url = f"{domain}/large-file-{random.randint(1,10)}"
                    for chunk_id in range(4):
                        chunk_task = {
                            'url': file_url,
                            'is_chunk': True,
                            'chunk_id': chunk_id,
                            'ts': time.time()
                        }
                        # Manual dispatch simulation for chunks
                        leader._dispatch(chunk_task)

            # Random failure injection
            if random.random() < 0.02:
                # Kill a random coordinator
                c_to_kill = random.choice(coordinators)
                if c_to_kill.raft._alive:
                    c_to_kill.raft.kill()
                    threading.Timer(3.0, c_to_kill.raft.revive).start()

            if random.random() < 0.05:
                # Kill a random worker
                w_to_kill = random.choice(workers)
                if w_to_kill._alive:
                    w_to_kill.kill()
                    threading.Timer(2.0, w_to_kill.revive).start()

            print_dashboard(coordinators, workers)
            time.sleep(0.5)

    except KeyboardInterrupt:
        pass

    # 5. Final Data Processing (MapReduce)
    print("\nSimulation complete. Running MapReduce Pipeline...")
    pipeline = MapReducePipeline(stats)
    final_data = pipeline.run(result_store)
    
    print("\n" + "="*40)
    print(" FINAL DATA ANALYTICS (MAPREDUCE) ")
    print("="*40)
    for domain, metrics in final_data.items():
        print(f"Domain: {domain}")
        print(f"  Avg Quality: {metrics['avg_quality']:.2f}")
        print(f"  Unique Pages: {metrics['unique_pages']}/{metrics['total_pages']}")
        print(f"  Duplicate Ratio: {metrics['duplicate_ratio']:.1%}")
        print(f"  Total Words: {metrics['total_words']}")
    print("="*40)

if __name__ == "__main__":
    main()
