"""
raft.py — Simplified Raft Consensus (3-node cluster)

WHY RAFT?
  The coordinator must be highly available — if the coordinator crashes mid-scraping,
  we lose all task-assignment state.  Raft gives us a REPLICATED LOG across 3
  coordinator nodes.  Any majority (2/3) can make progress; the system survives
  one coordinator failure transparently.

KEY RAFT CONCEPTS IMPLEMENTED:
  Leader election  : followers time out and hold elections. Candidate with most
                     up-to-date log wins.
  Log replication  : every task-submit is a log entry. Committed only after
                     majority ACK (prevents split-brain).
  Heartbeat        : leader sends empty AppendEntries every 50ms to reset
                     followers' election timers.

LOCK SAFETY:
  We NEVER call peer RPCs while holding our own lock — that would cause
  deadlock when two nodes simultaneously try to vote for each other.
  Pattern: snapshot state → release lock → do RPCs → re-acquire → update state.
"""

import threading
import time
import random
import logging

FOLLOWER  = 'follower'
CANDIDATE = 'candidate'
LEADER    = 'leader'

HEARTBEAT_MS   = 0.05   # leader heartbeat interval (s)
ELECTION_LO_MS = 0.30   # election timeout range: lo
ELECTION_HI_MS = 0.60   #                          hi

logger = logging.getLogger('raft')


class RaftNode:
    def __init__(self, node_id: int, cluster: list, stats: dict):
        """
        node_id : 0, 1, or 2
        cluster : shared list — all RaftNode instances appended by caller after creation
        stats   : shared simulation stats dict
        """
        self.node_id = node_id
        self.cluster = cluster   # list of all 3 RaftNodes (populated after __init__)
        self.stats   = stats

        # Persistent Raft state (survives restarts in a real system) 
        self.term       = 0
        self.voted_for  = None
        self.log        = []     # list of {'term': int, 'entry': dict}

        # Volatile state 
        self.state        = FOLLOWER
        self.leader_id    = None
        self.commit_index = -1
        self.last_applied = -1

        # Committed entries (this node's "state machine" — task queue)
        self.committed  = []
        self._com_lock  = threading.Lock()

        self._lock     = threading.Lock()
        self._alive    = True
        self._last_hb  = time.time()
        self._timeout  = random.uniform(ELECTION_LO_MS, ELECTION_HI_MS)

        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"raft-{node_id}")
        self._thread.start()

    # Public API


    def submit_task(self, task: dict) -> bool:
        """
        Called on the LEADER to commit a new task to the replicated log.
        Returns True if a majority acknowledged and the entry is committed.
        """
        # Step 1: append to own log under lock
        with self._lock:
            if self.state != LEADER or not self._alive:
                return False
            entry    = {'term': self.term, 'entry': task}
            self.log.append(entry)
            log_idx  = len(self.log) - 1
            term     = self.term
            prev_idx = log_idx - 1
            prev_term = self.log[prev_idx]['term'] if prev_idx >= 0 else 0
            commit   = self.commit_index

        # Step 2: replicate — lock is RELEASED during RPC calls
        acks = 1   # leader always acks itself
        for peer in self.cluster:
            if peer.node_id == self.node_id or not peer._alive:
                continue
            ok = peer._append_entries(term, self.node_id,
                                      prev_idx, prev_term,
                                      [entry], commit)
            if ok:
                acks += 1

        # Step 3: commit if majority
        majority = len(self.cluster) // 2 + 1
        with self._lock:
            if self.state == LEADER and self.term == term and acks >= majority:
                self.commit_index = log_idx
                self._apply_up_to(log_idx)
                return True
        return False

    def get_leader(self):
        """Find and return the current live leader node (or None)."""
        for node in self.cluster:
            if node._alive and node.state == LEADER:
                return node
        return None

    def kill(self):
        """Simulate node crash."""
        with self._lock:
            self._alive = False
            self.state  = FOLLOWER
        logger.info(f"Raft node {self.node_id} KILLED")

    def revive(self):
        """Simulate node recovery (rejoins as follower)."""
        with self._lock:
            self._alive   = True
            self._last_hb = time.time()
            self._timeout = random.uniform(ELECTION_LO_MS, ELECTION_HI_MS)
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"raft-{self.node_id}")
        self._thread.start()
        logger.info(f"Raft node {self.node_id} REVIVED")

    # Raft RPCs (called by peers — lock-safe, never hold caller's lock)

    def _request_vote(self, term: int, candidate_id: int,
                      last_log_idx: int, last_log_term: int):
        """RequestVote RPC.  Returns (granted: bool, current_term: int)."""
        with self._lock:
            if not self._alive:
                return False, self.term
            # Stale term → reject
            if term < self.term:
                return False, self.term
            # Newer term → step down
            if term > self.term:
                self.term      = term
                self.state     = FOLLOWER
                self.voted_for = None
            # Log completeness check
            my_last_term = self.log[-1]['term'] if self.log else 0
            my_last_idx  = len(self.log) - 1
            log_ok = (last_log_term > my_last_term or
                      (last_log_term == my_last_term and last_log_idx >= my_last_idx))
            if (self.voted_for is None or self.voted_for == candidate_id) and log_ok:
                self.voted_for = candidate_id
                self._last_hb  = time.time()   # reset election timer
                return True, self.term
            return False, self.term

    def _append_entries(self, term: int, leader_id: int,
                        prev_log_idx: int, prev_log_term: int,
                        entries: list, leader_commit: int) -> bool:
        """AppendEntries RPC.  Also acts as heartbeat when entries=[]."""
        with self._lock:
            if not self._alive:
                return False
            if term < self.term:
                return False          # reject stale leader
            # Valid leader
            if term > self.term:
                self.term      = term
                self.voted_for = None
            self.state     = FOLLOWER
            self.leader_id = leader_id
            self._last_hb  = time.time()

            # Log consistency check
            if prev_log_idx >= 0:
                if (len(self.log) <= prev_log_idx or
                        self.log[prev_log_idx]['term'] != prev_log_term):
                    return False

            # Append / overwrite conflicting entries
            for i, entry in enumerate(entries):
                idx = prev_log_idx + 1 + i
                if idx < len(self.log):
                    if self.log[idx]['term'] != entry['term']:
                        self.log = self.log[:idx]
                        self.log.append(entry)
                else:
                    self.log.append(entry)

            # Advance commit index
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self._apply_up_to(self.commit_index)
            return True


    # Internal helpers

    def _apply_up_to(self, idx: int):
        """Apply committed log entries to state machine (the committed list)."""
        while self.last_applied < idx:
            self.last_applied += 1
            task = self.log[self.last_applied]['entry']
            with self._com_lock:
                self.committed.append(task)

    def _run(self):
        """Background loop: send heartbeats (leader) or trigger election (follower/candidate)."""
        while self._alive:
            time.sleep(HEARTBEAT_MS)

            # Snapshot relevant state without holding lock during RPCs
            with self._lock:
                if not self._alive:
                    break
                current_state   = self.state
                timed_out       = (time.time() - self._last_hb) > self._timeout

            if current_state == LEADER:
                self._send_heartbeats()
            elif timed_out and current_state in (FOLLOWER, CANDIDATE):
                self._start_election()

    def _send_heartbeats(self):
        """Leader → all followers: empty AppendEntries."""
        with self._lock:
            if self.state != LEADER:
                return
            term     = self.term
            log_len  = len(self.log)
            lst_term = self.log[-1]['term'] if self.log else 0
            commit   = self.commit_index
        for peer in self.cluster:
            if peer.node_id == self.node_id or not peer._alive:
                continue
            peer._append_entries(term, self.node_id, log_len - 1, lst_term, [], commit)

    def _start_election(self):
        """Become candidate, request votes from all peers."""
        # Snapshot + update own state
        with self._lock:
            self.state     = CANDIDATE
            self.term     += 1
            self.voted_for = self.node_id
            my_term        = self.term
            my_last_idx    = len(self.log) - 1
            my_last_term   = self.log[-1]['term'] if self.log else 0
            self._timeout  = random.uniform(ELECTION_LO_MS, ELECTION_HI_MS)

        votes = 1   # vote for self
        for peer in self.cluster:
            if peer.node_id == self.node_id or not peer._alive:
                continue
            granted, _ = peer._request_vote(my_term, self.node_id,
                                             my_last_idx, my_last_term)
            if granted:
                votes += 1

        majority = len(self.cluster) // 2 + 1
        with self._lock:
            # Only become leader if we're still a candidate in the same term
            if self.state == CANDIDATE and self.term == my_term:
                if votes >= majority:
                    self.state     = LEADER
                    self.leader_id = self.node_id
                    self.stats['raft_elections'] = (
                        self.stats.get('raft_elections', 0) + 1)
                    logger.info(f"Raft: node-{self.node_id} elected LEADER "
                                f"(term={my_term}, votes={votes}/{len(self.cluster)})")
                else:
                    self.state = FOLLOWER