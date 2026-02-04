"""
Tests for cluster functionality including:
- Primary/Secondary replication
- Leader election
- Failover scenarios
- Master-less replication
- Indexes (value, inverted, embeddings)
"""

import os
import sys
import time
import signal
import threading
import pytest
import tempfile
import shutil
from typing import List, Tuple

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cluster import (
    ClusterNode, ClusterClient, NodeRole, ReplicationMode,
    VectorClock, NodeInfo
)
from indexes import (
    ValueIndex, InvertedIndex, WordEmbeddingIndex, IndexedKVStore
)


# ==================== Fixtures ====================

@pytest.fixture
def temp_dir():
    """Create a temporary directory for test databases."""
    dirpath = tempfile.mkdtemp()
    yield dirpath
    # Cleanup
    shutil.rmtree(dirpath, ignore_errors=True)


@pytest.fixture
def cluster_nodes(temp_dir):
    """Create a 3-node cluster."""
    nodes = []
    peers_config = [
        ('node1', '127.0.0.1', 65500),
        ('node2', '127.0.0.1', 65501),
        ('node3', '127.0.0.1', 65502),
    ]
    
    for node_id, host, port in peers_config:
        node = ClusterNode(
            node_id=node_id,
            host=host,
            port=port,
            peers=peers_config,
            replication_mode=ReplicationMode.PRIMARY_SECONDARY,
            db_file=os.path.join(temp_dir, f'{node_id}.db')
        )
        nodes.append(node)
    
    # Start all nodes
    for node in nodes:
        node.start()
    
    # Wait for election to complete
    time.sleep(4)
    
    yield nodes
    
    # Stop all nodes
    for node in nodes:
        try:
            node.stop()
        except:
            pass


@pytest.fixture
def masterless_cluster(temp_dir):
    """Create a 3-node master-less cluster."""
    nodes = []
    peers_config = [
        ('ml_node1', '127.0.0.1', 65510),
        ('ml_node2', '127.0.0.1', 65511),
        ('ml_node3', '127.0.0.1', 65512),
    ]
    
    for node_id, host, port in peers_config:
        node = ClusterNode(
            node_id=node_id,
            host=host,
            port=port,
            peers=peers_config,
            replication_mode=ReplicationMode.MASTERLESS,
            db_file=os.path.join(temp_dir, f'{node_id}.db')
        )
        nodes.append(node)
    
    # Start all nodes
    for node in nodes:
        node.start()
    
    time.sleep(1)
    
    yield nodes
    
    # Stop all nodes
    for node in nodes:
        try:
            node.stop()
        except:
            pass


# ==================== Cluster Tests ====================

class TestClusterReplication:
    """Tests for primary/secondary replication."""
    
    def test_cluster_elects_leader(self, cluster_nodes):
        """Test that the cluster elects exactly one leader."""
        primaries = [n for n in cluster_nodes if n.role == NodeRole.PRIMARY]
        assert len(primaries) == 1, f"Expected 1 primary, got {len(primaries)}"
    
    def test_secondaries_know_leader(self, cluster_nodes):
        """Test that secondaries know who the leader is."""
        primary = next(n for n in cluster_nodes if n.role == NodeRole.PRIMARY)
        secondaries = [n for n in cluster_nodes if n.role == NodeRole.SECONDARY]
        
        for secondary in secondaries:
            assert secondary.leader_id == primary.node_id
    
    def test_writes_only_on_primary(self, cluster_nodes):
        """Test that writes only succeed on primary."""
        primary = next(n for n in cluster_nodes if n.role == NodeRole.PRIMARY)
        secondary = next(n for n in cluster_nodes if n.role == NodeRole.SECONDARY)
        
        # Write on primary should succeed
        result = primary.set('key1', 'value1')
        assert result == 'OK'
        
        # Secondary should reject writes
        result = secondary.set('key2', 'value2')
        assert isinstance(result, dict) and result.get('error') == 'NOT_PRIMARY'
    
    def test_data_replicated_to_secondaries(self, cluster_nodes):
        """Test that data is replicated from primary to secondaries."""
        primary = next(n for n in cluster_nodes if n.role == NodeRole.PRIMARY)
        secondaries = [n for n in cluster_nodes if n.role == NodeRole.SECONDARY]
        
        # Write on primary
        primary.set('replicated_key', 'replicated_value')
        
        # Wait for replication
        time.sleep(1)
        
        # Check secondaries have the data
        for secondary in secondaries:
            value = secondary.get('replicated_key')
            assert value == 'replicated_value', f"Secondary {secondary.node_id} missing data"
    
    def test_reads_from_primary(self, cluster_nodes):
        """Test that reads are served by primary."""
        primary = next(n for n in cluster_nodes if n.role == NodeRole.PRIMARY)
        
        primary.set('read_key', 'read_value')
        
        # Read from primary
        value = primary.get('read_key')
        assert value == 'read_value'


class TestLeaderElection:
    """Tests for leader election and failover."""
    
    def test_new_election_on_primary_failure(self, temp_dir):
        """Test that a new leader is elected when primary fails."""
        nodes = []
        peers_config = [
            ('elect_node1', '127.0.0.1', 65520),
            ('elect_node2', '127.0.0.1', 65521),
            ('elect_node3', '127.0.0.1', 65522),
        ]
        
        try:
            for node_id, host, port in peers_config:
                node = ClusterNode(
                    node_id=node_id,
                    host=host,
                    port=port,
                    peers=peers_config,
                    replication_mode=ReplicationMode.PRIMARY_SECONDARY,
                    db_file=os.path.join(temp_dir, f'{node_id}.db')
                )
                nodes.append(node)
                node.start()
            
            # Wait for initial election
            time.sleep(4)
            
            # Find and kill primary
            primary = next(n for n in nodes if n.role == NodeRole.PRIMARY)
            old_primary_id = primary.node_id
            primary.stop()
            nodes.remove(primary)
            
            # Wait for new election
            time.sleep(5)
            
            # Check a new primary was elected
            remaining_primaries = [n for n in nodes if n.role == NodeRole.PRIMARY]
            assert len(remaining_primaries) == 1, "New primary should be elected"
            assert remaining_primaries[0].node_id != old_primary_id
            
        finally:
            for node in nodes:
                try:
                    node.stop()
                except:
                    pass
    
    def test_data_survives_failover(self, temp_dir):
        """Test that data survives leader failover."""
        nodes = []
        peers_config = [
            ('survive_node1', '127.0.0.1', 65530),
            ('survive_node2', '127.0.0.1', 65531),
            ('survive_node3', '127.0.0.1', 65532),
        ]
        
        try:
            for node_id, host, port in peers_config:
                node = ClusterNode(
                    node_id=node_id,
                    host=host,
                    port=port,
                    peers=peers_config,
                    replication_mode=ReplicationMode.PRIMARY_SECONDARY,
                    db_file=os.path.join(temp_dir, f'{node_id}.db')
                )
                nodes.append(node)
                node.start()
            
            # Wait for election
            time.sleep(4)
            
            # Write data on primary
            primary = next(n for n in nodes if n.role == NodeRole.PRIMARY)
            primary.set('survive_key', 'survive_value')
            
            # Wait for replication
            time.sleep(1)
            
            # Kill primary
            primary.stop()
            nodes.remove(primary)
            
            # Wait for new election
            time.sleep(5)
            
            # New primary should have the data
            new_primary = next(n for n in nodes if n.role == NodeRole.PRIMARY)
            value = new_primary.get('survive_key')
            assert value == 'survive_value', "Data should survive failover"
            
        finally:
            for node in nodes:
                try:
                    node.stop()
                except:
                    pass


class TestMasterlessReplication:
    """Tests for master-less (multi-primary) replication."""
    
    def test_any_node_can_write(self, masterless_cluster):
        """Test that any node can accept writes in master-less mode."""
        for i, node in enumerate(masterless_cluster):
            result = node.set(f'key_{i}', f'value_{i}')
            assert result == 'OK', f"Node {node.node_id} should accept writes"
    
    def test_writes_replicated_to_all_nodes(self, masterless_cluster):
        """Test that writes are replicated to all nodes."""
        # Write on first node
        masterless_cluster[0].set('ml_key', 'ml_value')
        
        # Wait for replication
        time.sleep(2)
        
        # All nodes should have the data
        for node in masterless_cluster:
            value = node.get('ml_key')
            assert value == 'ml_value', f"Node {node.node_id} should have replicated data"
    
    def test_concurrent_writes_handled(self, masterless_cluster):
        """Test that concurrent writes on different nodes are handled."""
        # Write different keys on different nodes concurrently
        threads = []
        for i, node in enumerate(masterless_cluster):
            def write_data(n, idx):
                for j in range(5):
                    n.set(f'concurrent_{idx}_{j}', f'value_{idx}_{j}')
            
            t = threading.Thread(target=write_data, args=(node, i))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        # Wait for replication
        time.sleep(2)
        
        # All nodes should have all data
        for node in masterless_cluster:
            for i in range(len(masterless_cluster)):
                for j in range(5):
                    key = f'concurrent_{i}_{j}'
                    value = node.get(key)
                    assert value is not None, f"Node {node.node_id} missing {key}"


class TestVectorClock:
    """Tests for vector clock functionality."""
    
    def test_vector_clock_increment(self):
        """Test vector clock increment."""
        vc = VectorClock('node1')
        clock = vc.increment()
        assert clock['node1'] == 1
        
        clock = vc.increment()
        assert clock['node1'] == 2
    
    def test_vector_clock_update(self):
        """Test vector clock merge."""
        vc1 = VectorClock('node1')
        vc1.increment()
        vc1.increment()  # node1: 2
        
        vc2 = VectorClock('node2')
        vc2.increment()  # node2: 1
        
        vc1.update({'node2': 3})
        assert vc1.clock['node2'] == 3
    
    def test_vector_clock_comparison(self):
        """Test vector clock comparison."""
        vc = VectorClock('node1')
        vc.clock = {'node1': 2, 'node2': 1}
        
        # Before
        assert vc.compare({'node1': 3, 'node2': 2}) == 'before'
        
        # After
        assert vc.compare({'node1': 1, 'node2': 0}) == 'after'
        
        # Concurrent
        assert vc.compare({'node1': 1, 'node2': 3}) == 'concurrent'
        
        # Equal
        assert vc.compare({'node1': 2, 'node2': 1}) == 'equal'


class TestClusterClient:
    """Tests for the cluster client."""
    
    def test_client_finds_leader(self, cluster_nodes):
        """Test that client can find the leader."""
        nodes_config = [
            ('127.0.0.1', 65500),
            ('127.0.0.1', 65501),
            ('127.0.0.1', 65502),
        ]
        client = ClusterClient(nodes_config)
        
        # Should be able to set
        result = client.set('client_key', 'client_value')
        assert result == 'OK'
        
        # Should be able to get
        value = client.get('client_key')
        assert value == 'client_value'
    
    def test_client_get_cluster_status(self, cluster_nodes):
        """Test getting cluster status."""
        nodes_config = [
            ('127.0.0.1', 65500),
            ('127.0.0.1', 65501),
            ('127.0.0.1', 65502),
        ]
        client = ClusterClient(nodes_config)
        
        statuses = client.get_cluster_status()
        assert len(statuses) == 3
        
        # One should be primary
        primaries = [s for s in statuses if s.get('role') == 'primary']
        assert len(primaries) == 1


# ==================== Index Tests ====================

class TestValueIndex:
    """Tests for value index."""
    
    def test_add_and_find(self):
        """Test adding and finding by value."""
        idx = ValueIndex()
        idx.add('key1', 'value1')
        idx.add('key2', 'value1')  # Same value
        idx.add('key3', 'value2')
        
        result = idx.find_by_value('value1')
        assert 'key1' in result
        assert 'key2' in result
        assert 'key3' not in result
    
    def test_range_query(self):
        """Test range queries."""
        idx = ValueIndex()
        idx.add('k1', 10)
        idx.add('k2', 20)
        idx.add('k3', 30)
        idx.add('k4', 40)
        
        result = idx.find_by_range(15, 35)
        assert 'k1' not in result
        assert 'k2' in result
        assert 'k3' in result
        assert 'k4' not in result
    
    def test_prefix_search(self):
        """Test prefix search on string values."""
        idx = ValueIndex()
        idx.add('k1', 'hello_world')
        idx.add('k2', 'hello_there')
        idx.add('k3', 'goodbye')
        
        result = idx.find_by_prefix('hello')
        assert 'k1' in result
        assert 'k2' in result
        assert 'k3' not in result
    
    def test_remove(self):
        """Test removing from index."""
        idx = ValueIndex()
        idx.add('key1', 'value1')
        
        result = idx.find_by_value('value1')
        assert 'key1' in result
        
        idx.remove('key1')
        result = idx.find_by_value('value1')
        assert 'key1' not in result


class TestInvertedIndex:
    """Tests for inverted index (full-text search)."""
    
    def test_tokenization(self):
        """Test text tokenization."""
        idx = InvertedIndex()
        tokens = idx.tokenize("The quick brown fox jumps over the lazy dog")
        
        # Should remove stopwords like 'the', 'over'
        assert 'the' not in tokens
        assert 'over' not in tokens
        assert 'quick' in tokens or 'quick' in [idx._simple_stem(t) for t in ['quick']]
    
    def test_add_and_search(self):
        """Test adding documents and searching."""
        idx = InvertedIndex()
        idx.add('doc1', 'Python programming is fun and powerful')
        idx.add('doc2', 'Java is another programming language')
        idx.add('doc3', 'Database systems are important')
        
        results = idx.search('programming language')
        
        # doc1 and doc2 should rank higher than doc3
        result_keys = [r[0] for r in results]
        assert 'doc3' not in result_keys or result_keys.index('doc3') > min(
            result_keys.index('doc1') if 'doc1' in result_keys else 999,
            result_keys.index('doc2') if 'doc2' in result_keys else 999
        )
    
    def test_term_frequency(self):
        """Test term frequency calculation."""
        idx = InvertedIndex()
        idx.add('doc1', 'test test test')  # 'test' appears 3 times
        idx.add('doc2', 'test')  # 'test' appears 1 time
        
        freq = idx.get_term_frequency('test')
        assert freq >= 4  # At least 4 occurrences (may be stemmed)
    
    def test_document_frequency(self):
        """Test document frequency."""
        idx = InvertedIndex()
        idx.add('doc1', 'unique word')
        idx.add('doc2', 'another document')
        idx.add('doc3', 'unique word again')
        
        df = idx.get_document_frequency('unique')
        assert df == 2  # 'unique' in 2 documents
    
    def test_remove_document(self):
        """Test removing document from index."""
        idx = InvertedIndex()
        idx.add('doc1', 'python code')
        
        results = idx.search('python')
        assert len(results) > 0
        
        idx.remove('doc1')
        results = idx.search('python')
        assert len(results) == 0


class TestWordEmbeddingIndex:
    """Tests for word embedding semantic search."""
    
    def test_add_and_search(self):
        """Test adding documents and semantic search."""
        idx = WordEmbeddingIndex()
        idx.add('doc1', 'machine learning artificial intelligence')
        idx.add('doc2', 'database systems storage')
        idx.add('doc3', 'neural network deep learning')
        
        results = idx.search('AI neural networks')
        
        # doc1 and doc3 should be more similar to the query
        result_keys = [r[0] for r in results]
        assert result_keys[0] in ['doc1', 'doc3']
    
    def test_find_similar(self):
        """Test finding similar documents."""
        idx = WordEmbeddingIndex()
        idx.add('doc1', 'python programming language')
        idx.add('doc2', 'python code programming')
        idx.add('doc3', 'weather forecast rain')
        
        similar = idx.find_similar('doc1')
        
        # doc2 should be more similar to doc1 than doc3
        similar_keys = [r[0] for r in similar]
        if 'doc2' in similar_keys and 'doc3' in similar_keys:
            assert similar_keys.index('doc2') < similar_keys.index('doc3')
    
    def test_cosine_similarity(self):
        """Test cosine similarity calculation."""
        idx = WordEmbeddingIndex()
        
        vec1 = [1, 0, 0]
        vec2 = [1, 0, 0]
        vec3 = [0, 1, 0]
        
        assert idx._cosine_similarity(vec1, vec2) == 1.0  # Identical
        assert idx._cosine_similarity(vec1, vec3) == 0.0  # Orthogonal


class TestIndexedKVStore:
    """Tests for the fully indexed KV store."""
    
    def test_set_and_get(self):
        """Test basic set and get."""
        store = IndexedKVStore()
        store.set('key1', 'value1')
        assert store.get('key1') == 'value1'
    
    def test_search_by_value(self):
        """Test searching by exact value."""
        store = IndexedKVStore()
        store.set('k1', 'test_value')
        store.set('k2', 'test_value')
        store.set('k3', 'other_value')
        
        result = store.search_by_value('test_value')
        assert 'k1' in result
        assert 'k2' in result
        assert 'k3' not in result
    
    def test_search_by_range(self):
        """Test range search."""
        store = IndexedKVStore()
        store.set('k1', 10)
        store.set('k2', 20)
        store.set('k3', 30)
        
        result = store.search_by_range(15, 25)
        assert 'k2' in result
        assert 'k1' not in result
        assert 'k3' not in result
    
    def test_fulltext_search(self):
        """Test full-text search."""
        store = IndexedKVStore()
        store.set('doc1', 'The quick brown fox')
        store.set('doc2', 'A lazy brown dog')
        store.set('doc3', 'Python programming')
        
        results = store.fulltext_search('brown')
        result_keys = [r[0] for r in results]
        
        assert 'doc1' in result_keys
        assert 'doc2' in result_keys
        assert 'doc3' not in result_keys
    
    def test_semantic_search(self):
        """Test semantic search."""
        store = IndexedKVStore()
        store.set('doc1', 'machine learning models')
        store.set('doc2', 'cooking recipes food')
        
        results = store.semantic_search('artificial intelligence')
        result_keys = [r[0] for r in results]
        
        # doc1 should rank higher (more semantically similar)
        assert result_keys[0] == 'doc1'
    
    def test_hybrid_search(self):
        """Test hybrid search combining full-text and semantic."""
        store = IndexedKVStore()
        store.set('doc1', 'Python programming language guide')
        store.set('doc2', 'Java programming tutorial')
        store.set('doc3', 'Cooking recipe book')
        
        results = store.hybrid_search('programming guide', fulltext_weight=0.5)
        result_keys = [r[0] for r in results]
        
        # Programming docs should rank higher
        assert result_keys[0] in ['doc1', 'doc2']
    
    def test_delete_updates_indexes(self):
        """Test that delete updates all indexes."""
        store = IndexedKVStore()
        store.set('key1', 'searchable text')
        
        # Verify it's searchable
        results = store.fulltext_search('searchable')
        assert len(results) > 0
        
        # Delete
        store.delete('key1')
        
        # Should no longer be searchable
        results = store.fulltext_search('searchable')
        assert len([r for r in results if r[0] == 'key1']) == 0
    
    def test_index_stats(self):
        """Test getting index statistics."""
        store = IndexedKVStore()
        store.set('k1', 'value1')
        store.set('k2', 'value2')
        
        stats = store.get_index_stats()
        
        assert 'value_index' in stats
        assert 'inverted_index' in stats
        assert 'embedding_index' in stats


# ==================== Run Tests ====================

if __name__ == '__main__':
    pytest.main([__file__, '-v', '-x', '--tb=short'])
