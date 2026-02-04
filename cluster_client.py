"""
Enhanced cluster-aware client for the distributed KV Store.
Supports automatic leader discovery, failover, and indexed queries.
"""

import socket
import pickle
import struct
import time
import logging
from typing import Any, List, Optional, Tuple, Dict

logging.basicConfig(level=logging.WARNING)


class ClusterKVClient:
    """
    Client for connecting to a clustered KV store.
    Automatically handles leader discovery and failover.
    """
    
    def __init__(
        self,
        nodes: List[Tuple[str, int]],
        timeout: float = 5.0,
        max_retries: int = 3
    ):
        """
        Initialize cluster client.
        
        Args:
            nodes: List of (host, port) tuples for cluster nodes
            timeout: Socket timeout in seconds
            max_retries: Maximum retries for failed requests
        """
        self.nodes = nodes
        self.timeout = timeout
        self.max_retries = max_retries
        self.current_leader: Optional[Tuple[str, int]] = None
        self.logger = logging.getLogger('ClusterClient')
    
    def _send_request(self, host: str, port: int, request: dict) -> Optional[dict]:
        """Send request to a node and receive response."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(self.timeout)
                s.connect((host, port))
                
                # Serialize and send
                data = pickle.dumps(request)
                s.sendall(struct.pack('!I', len(data)))
                s.sendall(data)
                
                # Receive response
                length_data = self._recv_exact(s, 4)
                if not length_data:
                    return None
                
                msg_length = struct.unpack('!I', length_data)[0]
                response_data = self._recv_exact(s, msg_length)
                if not response_data:
                    return None
                
                return pickle.loads(response_data)
                
        except Exception as e:
            self.logger.debug(f"Failed to connect to {host}:{port}: {e}")
            return None
    
    def _recv_exact(self, sock: socket.socket, n: int) -> Optional[bytes]:
        """Receive exactly n bytes from socket."""
        data = bytearray()
        while len(data) < n:
            packet = sock.recv(n - len(data))
            if not packet:
                return None
            data.extend(packet)
        return bytes(data)
    
    def _find_leader(self) -> Optional[Tuple[str, int]]:
        """Find the current leader in the cluster."""
        for host, port in self.nodes:
            response = self._send_request(host, port, {'type': 'get_status'})
            if response:
                if response.get('role') == 'primary':
                    return (host, port)
                elif response.get('leader_id'):
                    # Try to find leader from status
                    leader_id = response.get('leader_id')
                    for h, p in self.nodes:
                        status = self._send_request(h, p, {'type': 'get_status'})
                        if status and status.get('node_id') == leader_id:
                            return (h, p)
        return None
    
    def _execute(
        self,
        request: dict,
        retry_count: int = 0,
        require_leader: bool = True
    ) -> Any:
        """Execute a request with automatic leader discovery and retry."""
        
        if require_leader:
            # Try current leader first
            if self.current_leader:
                response = self._send_request(
                    self.current_leader[0],
                    self.current_leader[1],
                    request
                )
                
                if response is not None:
                    if isinstance(response, dict) and response.get('error') == 'NOT_PRIMARY':
                        self.current_leader = None
                    else:
                        return response
            
            # Find new leader
            self.current_leader = self._find_leader()
            if not self.current_leader:
                if retry_count < self.max_retries:
                    time.sleep(0.5 * (retry_count + 1))
                    return self._execute(request, retry_count + 1, require_leader)
                raise ConnectionError("No leader found in cluster")
            
            response = self._send_request(
                self.current_leader[0],
                self.current_leader[1],
                request
            )
        else:
            # Try any node (for read-your-writes or master-less mode)
            for host, port in self.nodes:
                response = self._send_request(host, port, request)
                if response is not None:
                    return response
            
            if retry_count < self.max_retries:
                time.sleep(0.5 * (retry_count + 1))
                return self._execute(request, retry_count + 1, require_leader)
            raise ConnectionError("Failed to connect to any node")
        
        if response is None:
            if retry_count < self.max_retries:
                self.current_leader = None
                time.sleep(0.5 * (retry_count + 1))
                return self._execute(request, retry_count + 1, require_leader)
            raise ConnectionError("Failed to get response from leader")
        
        if isinstance(response, dict) and response.get('error') == 'NOT_PRIMARY':
            self.current_leader = None
            if retry_count < self.max_retries:
                return self._execute(request, retry_count + 1, require_leader)
            raise ConnectionError("Leader changed during request")
        
        return response
    
    # ==================== Basic Operations ====================
    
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
        """Get a value by key."""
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
    
    def bulk_set(self, items: List[Tuple[str, Any]]) -> str:
        """Set multiple key-value pairs."""
        request = {
            'type': 'client_request',
            'cmd': 'BULK_SET',
            'items': items
        }
        return self._execute(request)
    
    def exists(self, key: str) -> bool:
        """Check if a key exists."""
        request = {
            'type': 'client_request',
            'cmd': 'EXISTS',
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
    
    # ==================== Index Operations ====================
    
    def search_by_value(self, value: Any) -> List[str]:
        """Find keys with exact value match."""
        request = {
            'type': 'client_request',
            'cmd': 'SEARCH_VALUE',
            'value': value
        }
        return self._execute(request)
    
    def search_by_range(
        self,
        min_value: Any,
        max_value: Any
    ) -> List[str]:
        """Find keys with values in range."""
        request = {
            'type': 'client_request',
            'cmd': 'SEARCH_RANGE',
            'min_value': min_value,
            'max_value': max_value
        }
        return self._execute(request)
    
    def fulltext_search(
        self,
        query: str,
        top_k: int = 10
    ) -> List[Tuple[str, float]]:
        """Perform full-text search."""
        request = {
            'type': 'client_request',
            'cmd': 'FULLTEXT_SEARCH',
            'query': query,
            'top_k': top_k
        }
        return self._execute(request)
    
    def semantic_search(
        self,
        query: str,
        top_k: int = 10
    ) -> List[Tuple[str, float]]:
        """Perform semantic search using embeddings."""
        request = {
            'type': 'client_request',
            'cmd': 'SEMANTIC_SEARCH',
            'query': query,
            'top_k': top_k
        }
        return self._execute(request)
    
    def hybrid_search(
        self,
        query: str,
        top_k: int = 10,
        fulltext_weight: float = 0.5
    ) -> List[Tuple[str, float]]:
        """Perform hybrid search (full-text + semantic)."""
        request = {
            'type': 'client_request',
            'cmd': 'HYBRID_SEARCH',
            'query': query,
            'top_k': top_k,
            'fulltext_weight': fulltext_weight
        }
        return self._execute(request)
    
    # ==================== Cluster Operations ====================
    
    def get_cluster_status(self) -> List[Dict]:
        """Get status of all cluster nodes."""
        statuses = []
        for host, port in self.nodes:
            response = self._send_request(host, port, {'type': 'get_status'})
            if response:
                response['host'] = host
                response['port'] = port
                response['reachable'] = True
                statuses.append(response)
            else:
                statuses.append({
                    'host': host,
                    'port': port,
                    'reachable': False
                })
        return statuses
    
    def get_leader(self) -> Optional[Dict]:
        """Get the current leader's status."""
        for host, port in self.nodes:
            response = self._send_request(host, port, {'type': 'get_status'})
            if response and response.get('role') == 'primary':
                response['host'] = host
                response['port'] = port
                return response
        return None
    
    def wait_for_leader(self, timeout: float = 30.0) -> bool:
        """Wait for a leader to be elected."""
        start = time.time()
        while time.time() - start < timeout:
            leader = self.get_leader()
            if leader:
                self.current_leader = (leader['host'], leader['port'])
                return True
            time.sleep(0.5)
        return False


class ServerError(Exception):
    """Exception raised when server returns an error."""
    pass


# For backward compatibility
def create_client(
    nodes: List[Tuple[str, int]] = None,
    host: str = '127.0.0.1',
    port: int = 65433
) -> ClusterKVClient:
    """
    Create a client for the KV store.
    
    If nodes is provided, creates a cluster client.
    Otherwise, creates a single-node client.
    """
    if nodes:
        return ClusterKVClient(nodes)
    else:
        return ClusterKVClient([(host, port)])


if __name__ == '__main__':
    # Example usage
    import sys
    
    if len(sys.argv) < 2:
        print("Usage: python cluster_client.py <command> [args]")
        print("Commands:")
        print("  status                    - Get cluster status")
        print("  set <key> <value>         - Set a key-value pair")
        print("  get <key>                 - Get a value")
        print("  delete <key>              - Delete a key")
        print("  search <query>            - Full-text search")
        sys.exit(1)
    
    # Default cluster configuration
    default_nodes = [
        ('127.0.0.1', 65500),
        ('127.0.0.1', 65501),
        ('127.0.0.1', 65502),
    ]
    
    client = ClusterKVClient(default_nodes)
    
    command = sys.argv[1].lower()
    
    try:
        if command == 'status':
            statuses = client.get_cluster_status()
            for s in statuses:
                print(f"{s.get('host')}:{s.get('port')} - "
                      f"{'REACHABLE' if s.get('reachable') else 'UNREACHABLE'}")
                if s.get('reachable'):
                    print(f"  Node: {s.get('node_id')}")
                    print(f"  Role: {s.get('role')}")
                    print(f"  Term: {s.get('term')}")
                    print(f"  Data count: {s.get('data_count')}")
        
        elif command == 'set' and len(sys.argv) >= 4:
            key, value = sys.argv[2], sys.argv[3]
            result = client.set(key, value)
            print(f"Result: {result}")
        
        elif command == 'get' and len(sys.argv) >= 3:
            key = sys.argv[2]
            value = client.get(key)
            print(f"Value: {value}")
        
        elif command == 'delete' and len(sys.argv) >= 3:
            key = sys.argv[2]
            result = client.delete(key)
            print(f"Result: {result}")
        
        elif command == 'search' and len(sys.argv) >= 3:
            query = ' '.join(sys.argv[2:])
            results = client.fulltext_search(query)
            print(f"Results for '{query}':")
            for key, score in results:
                print(f"  {key}: {score:.4f}")
        
        else:
            print(f"Unknown command: {command}")
            sys.exit(1)
            
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)
