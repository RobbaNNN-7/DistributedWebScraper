"""
dashboard.py — Clean & Massive Scale Dashboard
"""

import streamlit as st
import time
import threading
import pandas as pd
import plotly.express as px
import json
import os
import random
import collections

# Import our system components
from raft import RaftNode
from coordinator import Coordinator
from worker import Worker
from clocks import LamportClock, VectorClock
from experiments import ExperimentSuite
from comparison_test import SingleNodeScraper, DistributedSystemManager

st.set_page_config(page_title="Distributed Scraper Command", layout="wide")

# --- SHARED STATE ---
if 'stats' not in st.session_state:
    st.session_state.stats = {'completed': 0, 'blocks': 0, 'stolen': 0, 'raft_elections': 0, 'worker_stats': {}}
if 'sim_running' not in st.session_state:
    st.session_state.sim_running = False

# Load Ground Truth for Accuracy
with open('mock_web_content.json', 'r') as f:
    GROUND_TRUTH = json.load(f)

# --- UI HELPERS ---

def run_simulation_thread(stop_event):
    raft_nodes = []
    for i in range(3):
        raft_nodes.append(RaftNode(i, raft_nodes, st.session_state.stats))
    shards = ['shard-0', 'shard-1', 'shard-2', 'shard-3']
    coordinators = [Coordinator(i, raft_nodes[i], shards, st.session_state.stats) for i in range(3)]
    workers = []
    for i in range(8):
        sid = shards[i % 4]
        w = Worker(i, sid, coordinators[0].shard_queues[sid], coordinators[0].shard_queues, {}, 
                   coordinators[0].bloom, LamportClock(), VectorClock(i, 8), st.session_state.stats)
        w.coordinator = coordinators[0]
        workers.append(w)
    st.session_state.cluster = {'coordinators': coordinators, 'workers': workers}
    with open('url_seed_list.json', 'r') as f:
        urls = json.load(f)
    idx = 0
    while not stop_event.is_set():
        leader = next((c for c in coordinators if c.raft.state == 'leader' and c.raft._alive), None)
        if leader and idx < len(urls):
            if leader.submit_url(urls[idx]['url']): idx += 1
        time.sleep(0.5)

# --- MAIN UI ---
st.title("🕷️ Distributed Scraper Command Center")

tabs = st.tabs(["Live Cluster", "Experiment Lab", "Massive Race (Battle)", "Architecture"])

# TAB 1: LIVE CLUSTER
with tabs[0]:
    if not st.session_state.sim_running:
        if st.button("🚀 Boot Cluster"):
            st.session_state.sim_running = True
            st.session_state.stop_ev = threading.Event()
            threading.Thread(target=run_simulation_thread, args=(st.session_state.stop_ev,), daemon=True).start()
            st.rerun()
    else:
        if st.button("🛑 Shutdown Cluster"):
            st.session_state.stop_ev.set()
            st.session_state.sim_running = False
            st.rerun()
        if 'cluster' in st.session_state:
            m1, m2, m3 = st.columns(3)
            m1.metric("Total Completed", st.session_state.stats['completed'])
            m2.metric("Theft Rate", st.session_state.stats['stolen'])
            m3.metric("IP Blocks", st.session_state.stats['blocks'])
            time.sleep(1)
            st.rerun()

# TAB 3: MASSIVE RACE (BATTLE)
with tabs[2]:
    st.subheader("🏁 The Massive Endurance Race")
    
    col_cfg, col_battle = st.columns([1, 3])
    
    with col_cfg:
        st.markdown("#### Configuration")
        duration = st.slider("Race Duration (s)", 30, 600, 120)
        n_workers = st.slider("Swarm Workers", 10, 1000, 100)
        n_shards = st.slider("Shards", 2, 50, 10)
        chaos = st.slider("Chaos Intensity", 0.0, 1.0, 0.2)
        
        start_race = st.button("🔥 START THE BATTLE")

    with col_battle:
        if start_race:
            st.write(f"### Race: Swarm ({n_workers} nodes) vs. Single Node")
            
            # Setup Charts & Metrics
            chart_placeholder = st.empty()
            metric_placeholder = st.empty()
            acc_placeholder = st.empty()
            
            # Setup Systems
            with open('url_seed_list.json', 'r') as f:
                seeds = json.load(f)[:10000]
            
            single_res = {}
            single = SingleNodeScraper(single_res)
            # Make single node more vulnerable to blocking
            def run_single_vulnerable(urls):
                for task in urls:
                    if not single.alive: time.sleep(1.0); continue
                    url = task['url']
                    time.sleep(random.uniform(0.05, 0.2))
                    if random.random() < 0.15: # 15% block chance
                        time.sleep(5.0) # Paralysis
                        continue
                    single.completed += 1
                    single_res[url] = GROUND_TRUTH.get(url, {'content': 'data'})

            dist_res = {}
            dist = DistributedSystemManager(dist_res)
            dist.shards = [f's{i}' for i in range(n_shards)]
            dist.shared_queues = {sid: collections.deque() for sid in dist.shards}
            dist.start()
            
            # Scale up to requested workers
            for i in range(len(dist.workers), n_workers):
                shard = random.choice(dist.shards)
                w = Worker(i, shard, dist.shared_queues[shard], dist.shared_queues, dist_res, 
                           dist.coordinators[0].bloom, LamportClock(), VectorClock(i, n_workers), dist.stats)
                w.coordinator = dist.coordinators[0]
                dist.workers.append(w)

            threading.Thread(target=run_single_vulnerable, args=(seeds,), daemon=True).start()
            
            # Battle Loop
            start_time = time.time()
            history = []
            dist_idx = 0
            progress_bar = st.progress(0)
            
            while time.time() - start_time < duration:
                elapsed = int(time.time() - start_time)
                while dist_idx < len(seeds):
                    if dist.submit(seeds[dist_idx]['url']): dist_idx += 1
                    else: break
                
                # Chaos
                if random.random() < chaos:
                    if single.alive and random.random() < 0.2:
                        single.alive = False
                        threading.Timer(5.0, setattr, (single, 'alive', True)).start()
                    if random.random() < 0.3:
                        for _ in range(max(1, n_workers//20)):
                            w = random.choice(dist.workers)
                            if w._alive: w.kill(); threading.Timer(2.0, w.revive).start()

                # Accuracy Check (Integrity)
                dist_correct = 0
                for url, data in dist_res.items():
                    if url in GROUND_TRUTH and data.get('content') == GROUND_TRUTH[url].get('content'):
                        dist_correct += 1
                accuracy = (dist_correct / max(1, len(dist_res))) * 100

                # Update Visuals
                history.append({"Time": elapsed, "Single": single.completed, "Swarm": dist.stats['completed']})
                chart_placeholder.line_chart(pd.DataFrame(history).set_index("Time"))
                
                with metric_placeholder.container():
                    c1, c2, c3 = st.columns(3)
                    c1.metric("Single Node", single.completed)
                    c2.metric("Swarm Harvest", dist.stats['completed'], delta=dist.stats['completed'] - single.completed)
                    c3.metric("Data Integrity", f"{accuracy:.1f}%")
                
                progress_bar.progress(elapsed / duration)
                time.sleep(1)
            
            dist.shutdown()
            st.success("BATTLE COMPLETE!")
        else:
            st.info("Configure the swarm and start the endurance race.")

# TAB 4: ARCHITECTURE
with tabs[3]:
    st.subheader("System Design")
    st.write("- **Raft**: Coordinator High-Availability")
    st.write("- **Sharding**: Domain-based Consistent Hashing")
    st.write("- **Work Stealing**: Dynamic Load Balancing")
    st.write("- **Circuit Breakers**: Distributed IP Ban recovery")
