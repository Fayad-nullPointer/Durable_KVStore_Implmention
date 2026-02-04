"""
Cluster module for distributed KV Store.
Supports primary-secondary replication with leader election,
and master-less (multi-primary) replication modes.
"""

import socket
import threading
import pickle
import struct
import time
import random
import logging
import hashlib
from enum import Enum
from typing import Dict, List, Optional, Tuple, Set, Any
from dataclasses import dataclass, field
from collections import defaultdict

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - [%(name)s] %(message)s')


class NodeRole(Enum):
    PRIMARY = "primary"
    SECONDARY = "secondary"
    CANDIDATE = "candidate"


class ReplicationMode(Enum):
    PRIMARY_SECONDARY = "primary_secondary"  # Traditional primary/secondary
    MASTERLESS = "masterless"  # Multi-primary, conflict resolution


@dataclass
class NodeInfo:
    """Information about a cluster node."""
    node_id: str
    host: str
    port: int
    role: NodeRole = NodeRole.SECONDARY
    last_heartbeat: float = 0.0
    term: int = 0
    is_alive: bool = True
    vector_clock: Dict[str, int] = field(default_factory=dict)


@dataclass
class LogEntry:
    """Replication log entry."""
    term: int
    index: int
    command: str
    key: str
    value: Any
    timestamp: float
    node_id: str
    vector_clock: Dict[str, int] = field(default_factory=dict)


class VectorClock:
    """Vector clock for conflict detection in master-less mode."""
    
    def __init__(self, node_id: str):
        self.node_id = node_id
        self.clock: Dict[str, int] = defaultdict(int)
    
    def increment(self) -> Dict[str, int]:
        """Increment this node's clock."""
        self.clock[self.node_id] += 1
        return dict(self.clock)
    
    def update(self, other_clock: Dict[str, int]) -> None:
        """Merge with another vector clock."""
        for node_id, timestamp in other_clock.items():
            self.clock[node_id] = max(self.clock[node_id], timestamp)
    
    def compare(self, other: Dict[str, int]) -> str:
        """
        Compare two vector clocks.
        Returns: 'before', 'after', 'concurrent', or 'equal'
        """
        self_keys = set(self.clock.keys())
        other_keys = set(other.keys())
        all_keys = self_keys | other_keys
        
        self_greater = False
        other_greater = False
        
        for key in all_keys:
            self_val = self.clock.get(key, 0)
            other_val = other.get(key, 0)
            
            if self_val > other_val:
                self_greater = True
            elif other_val > self_val:
                other_greater = True
        
        if self_greater and other_greater:
            return 'concurrent'
        elif self_greater:
            return 'after'
        elif other_greater:
            return 'before'
        else:
            return 'equal'
    
    def get(self) -> Dict[str, int]:
        return dict(self.clock)


class ClusterNode:
    """
    A node in the distributed KV store cluster.
    Supports both primary-secondary and master-less replication.
    """
    
    HEARTBEAT_INTERVAL = 0.5  # seconds
    ELECTION_TIMEOUT_MIN = 1.5  # seconds
    ELECTION_TIMEOUT_MAX = 3.0  # seconds
    
    def __init__(
        self,
        node_id: str,
        host: str,
        port: int,
        peers: List[Tuple[str, str, int]],  # List of (node_id, host, port)
        replication_mode: ReplicationMode = ReplicationMode.PRIMARY_SECONDARY,
        db_file: Optional[str] = None
    ):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.replication_mode = replication_mode
        self.db_file = db_file or f"kvstore_{node_id}.db"
        
        self.logger = logging.getLogger(f"Node-{node_id}")
        
        # State
        self.role = NodeRole.SECONDARY
        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.leader_id: Optional[str] = None
        
        # Vector clock for master-less mode
        self.vector_clock = VectorClock(node_id)
        
        # Data storage
        self.data: Dict[str, Any] = {}
        self.data_versions: Dict[str, Dict[str, int]] = {}  # key -> vector clock
        self.lock = threading.RLock()
        
        # Replication log
        self.log: List[LogEntry] = []
        self.commit_index = 0
        self.last_applied = 0
        
        # Peer management
        self.peers: Dict[str, NodeInfo] = {}
        for peer_id, peer_host, peer_port in peers:
            if peer_id != node_id:
                self.peers[peer_id] = NodeInfo(
                    node_id=peer_id,
                    host=peer_host,
                    port=peer_port
                )
        
        # Networking
        self.sock: Optional[socket.socket] = None
        self.running = False
        
        # Election state
        self.election_timer: Optional[threading.Timer] = None
        self.heartbeat_timer: Optional[threading.Timer] = None
        self.votes_received: Set[str] = set()
        
        # Callbacks for external notifications
        self.on_role_change: Optional[callable] = None
        self.on_leader_change: Optional[callable] = None
        
        self._load_data()
    
    def _load_data(self) -> None:
        """Load persisted data."""
        import os
        if os.path.exists(self.db_file):
            try:
                with open(self.db_file, 'rb') as f:
                    saved = pickle.load(f)
                    self.data = saved.get('data', {})
                    self.data_versions = saved.get('versions', {})
                    self.current_term = saved.get('term', 0)
                    self.log = saved.get('log', [])
                    self.commit_index = saved.get('commit_index', 0)
                self.logger.info(f"Loaded {len(self.data)} keys from {self.db_file}")
            except Exception as e:
                self.logger.warning(f"Failed to load data: {e}")
                self.data = {}
    
    def _persist_data(self) -> None:
        """Persist data to disk."""
        import os
        temp_file = self.db_file + '.tmp'
        try:
            with open(temp_file, 'wb') as f:
                pickle.dump({
                    'data': self.data,
                    'versions': self.data_versions,
                    'term': self.current_term,
                    'log': self.log,
                    'commit_index': self.commit_index
                }, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp_file, self.db_file)
        except Exception as e:
            self.logger.error(f"Failed to persist data: {e}")
            if os.path.exists(temp_file):
                os.remove(temp_file)
    
    def start(self) -> None:
        """Start the cluster node."""
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.listen(10)
        self.sock.settimeout(1.0)
        self.running = True
        
        self.logger.info(f"Node {self.node_id} started on {self.host}:{self.port}")
        
        # Start background threads
        threading.Thread(target=self._accept_connections, daemon=True).start()
        threading.Thread(target=self._peer_monitor, daemon=True).start()
        
        if self.replication_mode == ReplicationMode.PRIMARY_SECONDARY:
            self._reset_election_timer()
    
    def stop(self) -> None:
        """Stop the cluster node."""
        self.running = False
        if self.election_timer:
            self.election_timer.cancel()
        if self.heartbeat_timer:
            self.heartbeat_timer.cancel()
        if self.sock:
            self.sock.close()
        self._persist_data()
        self.logger.info(f"Node {self.node_id} stopped")
    
    def _accept_connections(self) -> None:
        """Accept incoming connections."""
        while self.running:
            try:
                client, addr = self.sock.accept()
                threading.Thread(
                    target=self._handle_connection,
                    args=(client, addr),
                    daemon=True
                ).start()
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    self.logger.error(f"Error accepting connection: {e}")
    
    def _handle_connection(self, client: socket.socket, addr) -> None:
        """Handle an incoming connection."""
        try:
            with client:
                client.settimeout(5.0)
                length_data = self._recv_exact(client, 4)
                if not length_data:
                    return
                
                msg_length = struct.unpack('!I', length_data)[0]
                if msg_length > 10 * 1024 * 1024:
                    return
                
                data = self._recv_exact(client, msg_length)
                if not data:
                    return
                
                request = pickle.loads(data)
                response = self._process_request(request)
                
                response_data = pickle.dumps(response)
                client.sendall(struct.pack('!I', len(response_data)))
                client.sendall(response_data)
        except Exception as e:
            self.logger.debug(f"Connection error from {addr}: {e}")
    
    def _recv_exact(self, sock: socket.socket, n: int) -> Optional[bytes]:
        """Receive exactly n bytes."""
        data = bytearray()
        while len(data) < n:
            packet = sock.recv(n - len(data))
            if not packet:
                return None
            data.extend(packet)
        return bytes(data)
    
    def _send_to_peer(self, peer: NodeInfo, request: dict) -> Optional[dict]:
        """Send a request to a peer and get response."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(2.0)
                s.connect((peer.host, peer.port))
                
                data = pickle.dumps(request)
                s.sendall(struct.pack('!I', len(data)))
                s.sendall(data)
                
                length_data = self._recv_exact(s, 4)
                if not length_data:
                    return None
                
                msg_length = struct.unpack('!I', length_data)[0]
                response_data = self._recv_exact(s, msg_length)
                if not response_data:
                    return None
                
                return pickle.loads(response_data)
        except Exception as e:
            self.logger.debug(f"Failed to reach peer {peer.node_id}: {e}")
            return None
    
    def _process_request(self, request: dict) -> dict:
        """Process an incoming request."""
        msg_type = request.get('type')
        
        if msg_type == 'client_request':
            return self._handle_client_request(request)
        elif msg_type == 'append_entries':
            return self._handle_append_entries(request)
        elif msg_type == 'request_vote':
            return self._handle_request_vote(request)
        elif msg_type == 'heartbeat':
            return self._handle_heartbeat(request)
        elif msg_type == 'replicate':
            return self._handle_replicate(request)
        elif msg_type == 'sync_request':
            return self._handle_sync_request(request)
        elif msg_type == 'get_status':
            return self._get_status()
        else:
            return {'error': 'UNKNOWN_MESSAGE_TYPE'}
    
    # ==================== Client Request Handling ====================
    
    def _handle_client_request(self, request: dict) -> dict:
        """Handle a client request."""
        cmd = request.get('cmd')
        
        if self.replication_mode == ReplicationMode.PRIMARY_SECONDARY:
            # In primary-secondary mode, only primary handles writes
            if cmd in ('SET', 'DELETE', 'BULK_SET'):
                if self.role != NodeRole.PRIMARY:
                    return {
                        'error': 'NOT_PRIMARY',
                        'leader_id': self.leader_id,
                        'leader_host': self.peers.get(self.leader_id, NodeInfo('', '', 0)).host if self.leader_id else None,
                        'leader_port': self.peers.get(self.leader_id, NodeInfo('', '', 0)).port if self.leader_id else None
                    }
                return self._handle_write_as_primary(request)
            else:
                # Reads can be handled by primary only for strong consistency
                if self.role != NodeRole.PRIMARY:
                    return {
                        'error': 'NOT_PRIMARY',
                        'leader_id': self.leader_id
                    }
                return self._handle_read(request)
        else:
            # Master-less mode: any node can handle any request
            if cmd in ('SET', 'DELETE', 'BULK_SET'):
                return self._handle_write_masterless(request)
            else:
                return self._handle_read(request)
    
    def _handle_write_as_primary(self, request: dict) -> dict:
        """Handle write request as primary node."""
        cmd = request.get('cmd')
        
        with self.lock:
            # Create log entry
            entry = LogEntry(
                term=self.current_term,
                index=len(self.log) + 1,
                command=cmd,
                key=request.get('key', ''),
                value=request.get('value') if cmd == 'SET' else request.get('items', []),
                timestamp=time.time(),
                node_id=self.node_id
            )
            self.log.append(entry)
            
            # Apply locally
            result = self._apply_command(cmd, request)
            
            # Replicate to secondaries
            self._replicate_to_secondaries(entry)
            
            self._persist_data()
            return result
    
    def _handle_write_masterless(self, request: dict) -> dict:
        """Handle write in master-less mode with vector clocks."""
        cmd = request.get('cmd')
        
        with self.lock:
            # Increment vector clock
            vc = self.vector_clock.increment()
            
            # Create log entry with vector clock
            entry = LogEntry(
                term=0,  # Not used in master-less
                index=len(self.log) + 1,
                command=cmd,
                key=request.get('key', ''),
                value=request.get('value') if cmd == 'SET' else request.get('items', []),
                timestamp=time.time(),
                node_id=self.node_id,
                vector_clock=vc
            )
            self.log.append(entry)
            
            # Apply locally
            result = self._apply_command_masterless(cmd, request, vc)
            
            # Async replicate to all peers
            threading.Thread(
                target=self._broadcast_to_peers,
                args=(entry,),
                daemon=True
            ).start()
            
            self._persist_data()
            return result
    
    def _apply_command(self, cmd: str, request: dict) -> dict:
        """Apply a command to the local store."""
        if cmd == 'SET':
            key = request['key']
            value = request['value']
            self.data[key] = value
            return 'OK'
        elif cmd == 'DELETE':
            key = request['key']
            if key in self.data:
                del self.data[key]
                return 'OK'
            return 'NOT_FOUND'
        elif cmd == 'BULK_SET':
            items = request['items']
            for key, value in items:
                self.data[key] = value
            return 'OK'
        return {'error': 'UNKNOWN_COMMAND'}
    
    def _apply_command_masterless(self, cmd: str, request: dict, vc: Dict[str, int]) -> dict:
        """Apply command with vector clock tracking."""
        if cmd == 'SET':
            key = request['key']
            value = request['value']
            
            # Check for conflicts
            existing_vc = self.data_versions.get(key, {})
            if existing_vc:
                comparison = self.vector_clock.compare(existing_vc)
                if comparison == 'concurrent':
                    # Conflict! Use last-writer-wins based on timestamp
                    self.logger.warning(f"Conflict detected for key '{key}', using LWW")
            
            self.data[key] = value
            self.data_versions[key] = vc
            return 'OK'
        elif cmd == 'DELETE':
            key = request['key']
            if key in self.data:
                del self.data[key]
                self.data_versions[key] = vc  # Tombstone
                return 'OK'
            return 'NOT_FOUND'
        elif cmd == 'BULK_SET':
            items = request['items']
            for key, value in items:
                self.data[key] = value
                self.data_versions[key] = vc
            return 'OK'
        return {'error': 'UNKNOWN_COMMAND'}
    
    def _handle_read(self, request: dict) -> dict:
        """Handle read request."""
        cmd = request.get('cmd')
        
        with self.lock:
            if cmd == 'GET':
                key = request.get('key')
                return self.data.get(key)
            elif cmd == 'EXISTS':
                key = request.get('key')
                return key in self.data
            elif cmd == 'KEYS':
                return list(self.data.keys())
            return {'error': 'UNKNOWN_COMMAND'}
    
    # ==================== Replication ====================
    
    def _replicate_to_secondaries(self, entry: LogEntry) -> None:
        """Replicate a log entry to all secondaries."""
        for peer in self.peers.values():
            if peer.is_alive:
                threading.Thread(
                    target=self._send_append_entries,
                    args=(peer, entry),
                    daemon=True
                ).start()
    
    def _send_append_entries(self, peer: NodeInfo, entry: LogEntry) -> None:
        """Send append entries RPC to a peer."""
        request = {
            'type': 'append_entries',
            'term': self.current_term,
            'leader_id': self.node_id,
            'entry': entry
        }
        response = self._send_to_peer(peer, request)
        if response and response.get('success'):
            self.logger.debug(f"Successfully replicated to {peer.node_id}")
    
    def _handle_append_entries(self, request: dict) -> dict:
        """Handle append entries from primary."""
        term = request.get('term', 0)
        leader_id = request.get('leader_id')
        entry = request.get('entry')
        
        if term < self.current_term:
            return {'success': False, 'term': self.current_term}
        
        # Accept leader
        self.current_term = term
        self.role = NodeRole.SECONDARY
        self.leader_id = leader_id
        self._reset_election_timer()
        
        if entry:
            with self.lock:
                # Apply the entry
                self.log.append(entry)
                if entry.command == 'SET':
                    self.data[entry.key] = entry.value
                elif entry.command == 'DELETE':
                    if entry.key in self.data:
                        del self.data[entry.key]
                elif entry.command == 'BULK_SET':
                    for key, value in entry.value:
                        self.data[key] = value
                self._persist_data()
        
        return {'success': True, 'term': self.current_term}
    
    def _broadcast_to_peers(self, entry: LogEntry) -> None:
        """Broadcast entry to all peers (master-less mode)."""
        for peer in self.peers.values():
            request = {
                'type': 'replicate',
                'entry': entry,
                'source_node': self.node_id
            }
            self._send_to_peer(peer, request)
    
    def _handle_replicate(self, request: dict) -> dict:
        """Handle replication message in master-less mode."""
        entry = request.get('entry')
        if not entry:
            return {'success': False}
        
        with self.lock:
            # Update vector clock
            self.vector_clock.update(entry.vector_clock)
            
            # Check for conflicts
            if entry.key in self.data_versions:
                existing_vc = self.data_versions[entry.key]
                comparison = VectorClock(self.node_id)
                comparison.clock = dict(existing_vc)
                result = comparison.compare(entry.vector_clock)
                
                if result == 'after':
                    # Our version is newer, ignore
                    return {'success': True, 'action': 'ignored'}
                elif result == 'concurrent':
                    # Conflict - use last-writer-wins
                    self.logger.warning(f"Conflict on key '{entry.key}', using LWW")
            
            # Apply the entry
            if entry.command == 'SET':
                self.data[entry.key] = entry.value
                self.data_versions[entry.key] = entry.vector_clock
            elif entry.command == 'DELETE':
                if entry.key in self.data:
                    del self.data[entry.key]
                self.data_versions[entry.key] = entry.vector_clock
            elif entry.command == 'BULK_SET':
                for key, value in entry.value:
                    self.data[key] = value
                    self.data_versions[key] = entry.vector_clock
            
            self.log.append(entry)
            self._persist_data()
        
        return {'success': True}
    
    # ==================== Leader Election ====================
    
    def _reset_election_timer(self) -> None:
        """Reset the election timeout timer."""
        if self.election_timer:
            self.election_timer.cancel()
        
        timeout = random.uniform(self.ELECTION_TIMEOUT_MIN, self.ELECTION_TIMEOUT_MAX)
        self.election_timer = threading.Timer(timeout, self._start_election)
        self.election_timer.daemon = True
        self.election_timer.start()
    
    def _start_election(self) -> None:
        """Start a new election."""
        if not self.running or self.replication_mode != ReplicationMode.PRIMARY_SECONDARY:
            return
        
        with self.lock:
            self.current_term += 1
            self.role = NodeRole.CANDIDATE
            self.voted_for = self.node_id
            self.votes_received = {self.node_id}
            self.leader_id = None
        
        self.logger.info(f"Starting election for term {self.current_term}")
        
        # Request votes from all peers
        for peer in self.peers.values():
            threading.Thread(
                target=self._request_vote,
                args=(peer,),
                daemon=True
            ).start()
        
        # Reset timer for next election if this fails
        self._reset_election_timer()
    
    def _request_vote(self, peer: NodeInfo) -> None:
        """Request vote from a peer."""
        request = {
            'type': 'request_vote',
            'term': self.current_term,
            'candidate_id': self.node_id,
            'last_log_index': len(self.log),
            'last_log_term': self.log[-1].term if self.log else 0
        }
        
        response = self._send_to_peer(peer, request)
        
        if response and response.get('vote_granted'):
            with self.lock:
                if self.role == NodeRole.CANDIDATE and response.get('term') == self.current_term:
                    self.votes_received.add(peer.node_id)
                    
                    # Check if we have majority
                    total_nodes = len(self.peers) + 1
                    if len(self.votes_received) > total_nodes // 2:
                        self._become_primary()
    
    def _handle_request_vote(self, request: dict) -> dict:
        """Handle a vote request."""
        term = request.get('term', 0)
        candidate_id = request.get('candidate_id')
        last_log_index = request.get('last_log_index', 0)
        last_log_term = request.get('last_log_term', 0)
        
        with self.lock:
            if term < self.current_term:
                return {'term': self.current_term, 'vote_granted': False}
            
            if term > self.current_term:
                self.current_term = term
                self.role = NodeRole.SECONDARY
                self.voted_for = None
            
            # Check if we can vote for this candidate
            vote_granted = False
            if self.voted_for is None or self.voted_for == candidate_id:
                # Check log is at least as up-to-date
                my_last_term = self.log[-1].term if self.log else 0
                my_last_index = len(self.log)
                
                if (last_log_term > my_last_term or
                    (last_log_term == my_last_term and last_log_index >= my_last_index)):
                    vote_granted = True
                    self.voted_for = candidate_id
                    self._reset_election_timer()
        
        return {'term': self.current_term, 'vote_granted': vote_granted}
    
    def _become_primary(self) -> None:
        """Become the primary node."""
        if self.election_timer:
            self.election_timer.cancel()
        
        self.role = NodeRole.PRIMARY
        self.leader_id = self.node_id
        self.logger.info(f"Node {self.node_id} became PRIMARY for term {self.current_term}")
        
        if self.on_role_change:
            self.on_role_change(self.role)
        
        # Start sending heartbeats
        self._start_heartbeat()
    
    def _start_heartbeat(self) -> None:
        """Start sending heartbeats to secondaries."""
        if not self.running or self.role != NodeRole.PRIMARY:
            return
        
        for peer in self.peers.values():
            threading.Thread(
                target=self._send_heartbeat,
                args=(peer,),
                daemon=True
            ).start()
        
        self.heartbeat_timer = threading.Timer(self.HEARTBEAT_INTERVAL, self._start_heartbeat)
        self.heartbeat_timer.daemon = True
        self.heartbeat_timer.start()
    
    def _send_heartbeat(self, peer: NodeInfo) -> None:
        """Send heartbeat to a peer."""
        request = {
            'type': 'heartbeat',
            'term': self.current_term,
            'leader_id': self.node_id
        }
        response = self._send_to_peer(peer, request)
        if response:
            peer.is_alive = True
            peer.last_heartbeat = time.time()
        else:
            peer.is_alive = False
    
    def _handle_heartbeat(self, request: dict) -> dict:
        """Handle heartbeat from primary."""
        term = request.get('term', 0)
        leader_id = request.get('leader_id')
        
        with self.lock:
            if term >= self.current_term:
                self.current_term = term
                self.role = NodeRole.SECONDARY
                self.leader_id = leader_id
                self._reset_election_timer()
        
        return {'term': self.current_term, 'success': True}
    
    def _peer_monitor(self) -> None:
        """Monitor peer health."""
        while self.running:
            time.sleep(1.0)
            
            if self.replication_mode == ReplicationMode.MASTERLESS:
                # In master-less mode, sync with peers periodically
                for peer in self.peers.values():
                    response = self._send_to_peer(peer, {'type': 'get_status'})
                    if response:
                        peer.is_alive = True
                        peer.last_heartbeat = time.time()
                    else:
                        peer.is_alive = False
    
    def _handle_sync_request(self, request: dict) -> dict:
        """Handle full sync request."""
        with self.lock:
            return {
                'data': self.data,
                'versions': self.data_versions,
                'term': self.current_term
            }
    
    def _get_status(self) -> dict:
        """Get node status."""
        with self.lock:
            return {
                'node_id': self.node_id,
                'role': self.role.value,
                'term': self.current_term,
                'leader_id': self.leader_id,
                'data_count': len(self.data),
                'log_length': len(self.log),
                'peers': {
                    pid: {'is_alive': p.is_alive, 'role': p.role.value}
                    for pid, p in self.peers.items()
                }
            }
    
    # ==================== Public API ====================
    
    def get(self, key: str) -> Any:
        """Get a value (local read)."""
        with self.lock:
            return self.data.get(key)
    
    def set(self, key: str, value: Any) -> str:
        """Set a value (through proper replication)."""
        request = {
            'type': 'client_request',
            'cmd': 'SET',
            'key': key,
            'value': value
        }
        return self._handle_client_request(request)
    
    def delete(self, key: str) -> str:
        """Delete a key."""
        request = {
            'type': 'client_request',
            'cmd': 'DELETE',
            'key': key
        }
        return self._handle_client_request(request)
    
    def keys(self) -> List[str]:
        """Get all keys."""
        with self.lock:
            return list(self.data.keys())
    
    def is_primary(self) -> bool:
        """Check if this node is the primary."""
        return self.role == NodeRole.PRIMARY
    
    def get_leader(self) -> Optional[str]:
        """Get the current leader ID."""
        return self.leader_id


class ClusterClient:
    """Client for connecting to a cluster."""
    
    def __init__(self, nodes: List[Tuple[str, int]], timeout: float = 5.0):
        """
        Initialize cluster client.
        nodes: List of (host, port) tuples
        """
        self.nodes = nodes
        self.timeout = timeout
        self.current_leader: Optional[Tuple[str, int]] = None
    
    def _send_request(self, host: str, port: int, request: dict) -> Optional[dict]:
        """Send request to a node."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(self.timeout)
                s.connect((host, port))
                
                data = pickle.dumps(request)
                s.sendall(struct.pack('!I', len(data)))
                s.sendall(data)
                
                length_data = b''
                while len(length_data) < 4:
                    chunk = s.recv(4 - len(length_data))
                    if not chunk:
                        return None
                    length_data += chunk
                
                msg_length = struct.unpack('!I', length_data)[0]
                
                response_data = b''
                while len(response_data) < msg_length:
                    chunk = s.recv(msg_length - len(response_data))
                    if not chunk:
                        return None
                    response_data += chunk
                
                return pickle.loads(response_data)
        except Exception as e:
            logging.debug(f"Failed to connect to {host}:{port}: {e}")
            return None
    
    def _find_leader(self) -> Optional[Tuple[str, int]]:
        """Find the current leader."""
        for host, port in self.nodes:
            response = self._send_request(host, port, {'type': 'get_status'})
            if response and response.get('role') == 'primary':
                return (host, port)
            elif response and response.get('leader_id'):
                # Try to find leader from response
                for h, p in self.nodes:
                    status = self._send_request(h, p, {'type': 'get_status'})
                    if status and status.get('node_id') == response.get('leader_id'):
                        return (h, p)
        return None
    
    def _execute(self, request: dict, retry: bool = True) -> Any:
        """Execute a request, finding leader if needed."""
        # Try current leader first
        if self.current_leader:
            response = self._send_request(
                self.current_leader[0],
                self.current_leader[1],
                request
            )
            if response and not isinstance(response, dict):
                return response
            if response and 'error' not in response:
                return response
            if response and response.get('error') == 'NOT_PRIMARY':
                self.current_leader = None
        
        # Find leader
        self.current_leader = self._find_leader()
        if not self.current_leader:
            raise ConnectionError("No leader found in cluster")
        
        response = self._send_request(
            self.current_leader[0],
            self.current_leader[1],
            request
        )
        
        if isinstance(response, dict) and response.get('error') == 'NOT_PRIMARY' and retry:
            self.current_leader = None
            return self._execute(request, retry=False)
        
        return response
    
    def set(self, key: str, value: Any) -> str:
        """Set a key-value pair."""
        request = {
            'type': 'client_request',
            'cmd': 'SET',
            'key': key,
            'value': value
        }
        return self._execute(request)
    
    def get(self, key: str) -> Any:
        """Get a value."""
        request = {
            'type': 'client_request',
            'cmd': 'GET',
            'key': key
        }
        return self._execute(request)
    
    def delete(self, key: str) -> str:
        """Delete a key."""
        request = {
            'type': 'client_request',
            'cmd': 'DELETE',
            'key': key
        }
        return self._execute(request)
    
    def keys(self) -> List[str]:
        """Get all keys."""
        request = {
            'type': 'client_request',
            'cmd': 'KEYS'
        }
        return self._execute(request)
    
    def get_cluster_status(self) -> List[dict]:
        """Get status of all nodes."""
        statuses = []
        for host, port in self.nodes:
            response = self._send_request(host, port, {'type': 'get_status'})
            if response:
                response['host'] = host
                response['port'] = port
                statuses.append(response)
        return statuses
