"""
Cluster-enabled KV Store Server.
Runs as a node in a distributed cluster with replication and indexing support.
"""

import socket
import threading
import pickle
import os
import struct
import logging
import argparse
import time
from typing import Optional, List, Tuple

from cluster import ClusterNode, ReplicationMode, NodeRole
from indexes import ValueIndex, InvertedIndex, WordEmbeddingIndex

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(name)s] %(message)s'
)


class ClusterKVServer:
    """
    KV Server that runs as part of a cluster.
    Supports primary/secondary and master-less replication modes.
    """
    
    def __init__(
        self,
        node_id: str,
        host: str,
        port: int,
        peers: List[Tuple[str, str, int]],
        replication_mode: str = 'primary_secondary',
        db_dir: str = '.',
        enable_indexes: bool = True
    ):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.db_dir = db_dir
        self.enable_indexes = enable_indexes
        self.logger = logging.getLogger(f"Server-{node_id}")
        
        # Parse replication mode
        if replication_mode == 'masterless':
            mode = ReplicationMode.MASTERLESS
        else:
            mode = ReplicationMode.PRIMARY_SECONDARY
        
        # Create cluster node
        self.node = ClusterNode(
            node_id=node_id,
            host=host,
            port=port,
            peers=peers,
            replication_mode=mode,
            db_file=os.path.join(db_dir, f'kvstore_{node_id}.db')
        )
        
        # Initialize indexes
        if enable_indexes:
            self.value_index = ValueIndex(f"value_idx_{node_id}")
            self.inverted_index = InvertedIndex()
            self.embedding_index = WordEmbeddingIndex()
            
            # Index existing data
            self._rebuild_indexes()
        else:
            self.value_index = None
            self.inverted_index = None
            self.embedding_index = None
        
        # Set up callbacks
        self.node.on_role_change = self._on_role_change
        
        self.running = False
    
    def _rebuild_indexes(self):
        """Rebuild indexes from existing data."""
        for key, value in self.node.data.items():
            if self.value_index:
                self.value_index.add(key, value)
            if self.inverted_index:
                self.inverted_index.add(key, value)
            if self.embedding_index:
                self.embedding_index.add(key, value)
    
    def _on_role_change(self, new_role: NodeRole):
        """Callback when node role changes."""
        self.logger.info(f"Role changed to {new_role.value}")
    
    def start(self):
        """Start the server."""
        self.running = True
        self.node.start()
        self.logger.info(f"Cluster server {self.node_id} started on {self.host}:{self.port}")
        
        # Keep main thread alive
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        """Stop the server."""
        self.running = False
        self.node.stop()
        self.logger.info(f"Cluster server {self.node_id} stopped")
    
    # Extended API with indexing support
    
    def set(self, key: str, value) -> str:
        """Set a key-value pair with index updates."""
        result = self.node.set(key, value)
        
        if result == 'OK' and self.enable_indexes:
            if self.value_index:
                self.value_index.add(key, value)
            if self.inverted_index:
                self.inverted_index.add(key, value)
            if self.embedding_index:
                self.embedding_index.add(key, value)
        
        return result
    
    def get(self, key: str):
        """Get a value."""
        return self.node.get(key)
    
    def delete(self, key: str) -> str:
        """Delete a key with index updates."""
        result = self.node.delete(key)
        
        if result == 'OK' and self.enable_indexes:
            if self.value_index:
                self.value_index.remove(key)
            if self.inverted_index:
                self.inverted_index.remove(key)
            if self.embedding_index:
                self.embedding_index.remove(key)
        
        return result
    
    def search_by_value(self, value):
        """Search by exact value."""
        if not self.value_index:
            return {'error': 'Indexes not enabled'}
        return list(self.value_index.find_by_value(value))
    
    def search_by_range(self, min_val, max_val):
        """Search by value range."""
        if not self.value_index:
            return {'error': 'Indexes not enabled'}
        return list(self.value_index.find_by_range(min_val, max_val))
    
    def fulltext_search(self, query: str, top_k: int = 10):
        """Full-text search."""
        if not self.inverted_index:
            return {'error': 'Indexes not enabled'}
        return self.inverted_index.search(query, top_k)
    
    def semantic_search(self, query: str, top_k: int = 10):
        """Semantic search using embeddings."""
        if not self.embedding_index:
            return {'error': 'Indexes not enabled'}
        return self.embedding_index.search(query, top_k)
    
    def get_status(self):
        """Get server status."""
        status = {
            'node_id': self.node_id,
            'role': self.node.role.value,
            'term': self.node.current_term,
            'leader_id': self.node.leader_id,
            'data_count': len(self.node.data),
            'replication_mode': self.node.replication_mode.value
        }
        
        if self.enable_indexes:
            status['indexes'] = {
                'value_index': self.value_index.get_stats() if self.value_index else None,
                'inverted_index': {
                    'vocabulary_size': len(self.inverted_index.index),
                    'total_docs': self.inverted_index.total_docs
                } if self.inverted_index else None,
                'embedding_index': {
                    'total_docs': len(self.embedding_index.doc_vectors)
                } if self.embedding_index else None
            }
        
        return status


def parse_peers(peers_str: str) -> List[Tuple[str, str, int]]:
    """Parse peers string into list of tuples."""
    if not peers_str:
        return []
    
    peers = []
    for peer in peers_str.split(','):
        parts = peer.strip().split(':')
        if len(parts) == 3:
            node_id, host, port = parts
            peers.append((node_id, host, int(port)))
    return peers


def main():
    parser = argparse.ArgumentParser(description='Cluster KV Store Server')
    parser.add_argument('--node-id', required=True, help='Unique node identifier')
    parser.add_argument('--host', default='127.0.0.1', help='Host to bind to')
    parser.add_argument('--port', type=int, required=True, help='Port to listen on')
    parser.add_argument(
        '--peers',
        default='',
        help='Comma-separated list of peers (format: node_id:host:port,...)'
    )
    parser.add_argument(
        '--mode',
        choices=['primary_secondary', 'masterless'],
        default='primary_secondary',
        help='Replication mode'
    )
    parser.add_argument('--db-dir', default='.', help='Directory for database files')
    parser.add_argument('--no-indexes', action='store_true', help='Disable indexing')
    
    args = parser.parse_args()
    
    peers = parse_peers(args.peers)
    
    # Add self to peers list for cluster configuration
    all_nodes = [(args.node_id, args.host, args.port)] + peers
    
    server = ClusterKVServer(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        peers=all_nodes,
        replication_mode=args.mode,
        db_dir=args.db_dir,
        enable_indexes=not args.no_indexes
    )
    
    try:
        server.start()
    except KeyboardInterrupt:
        server.stop()


if __name__ == '__main__':
    main()
