# Distributed Key-Value Store Project

A robust, distributed key-value store with cluster replication, leader election, full-text search, and semantic search capabilities.

## Features

### Core Features
- **Persistent Storage**: Data survives server restarts with atomic writes and fsync
- **ACID-lite Operations**: Thread-safe with proper locking
- **TCP Protocol**: Binary protocol with length-prefixed messages
- **Rich API**: Set, Get, Delete, BulkSet, Exists, Keys operations
- **Error Handling**: Comprehensive error handling with retries on client
- **Durability**: Atomic file operations using temp files and rename
- **Test Suite**: Full pytest test coverage
- **Benchmarks**: Performance and durability testing tools

### Cluster Features (NEW)
- **Primary/Secondary Replication**: 3-node clusters with automatic data replication
- **Leader Election**: Raft-inspired leader election with automatic failover
- **Master-less Mode**: Multi-primary replication with vector clocks for conflict detection
- **Automatic Failover**: When primary fails, a new leader is elected automatically

### Indexing Features (NEW)
- **Value Index**: Fast lookups by value, range queries, prefix matching
- **Inverted Index**: Full-text search with BM25 ranking
- **Word Embeddings**: Semantic search using word vectors
- **Hybrid Search**: Combine full-text and semantic search

## Architecture Improvements

### Server Enhancements
- **Atomic Writes**: Uses temp file + rename for crash consistency
- **fsync Support**: Ensures data is persisted to disk
- **Length-Prefixed Protocol**: Handles large messages reliably
- **RLock**: Reentrant locking for better thread safety
- **Graceful Shutdown**: Proper cleanup and signal handling
- **Input Validation**: Validates all requests before processing
- **Message Size Limits**: Prevents memory exhaustion attacks
- **Logging**: Comprehensive logging for debugging

### Client Enhancements
- **Automatic Retries**: Exponential backoff for failed connections
- **Timeout Support**: Configurable timeout for all operations
- **Error Classes**: Custom exceptions for better error handling
- **Length-Prefixed Protocol**: Matches server protocol
- **Connection Pooling Ready**: Architecture supports future pooling

### Protocol
```
Message Format:
[4 bytes: message length][N bytes: pickled data]

Request: {'cmd': 'SET', 'key': 'foo', 'value': 'bar'}
Response: 'OK' or {'error': 'ERROR_CODE'}
```

## Installation

```bash
# No external dependencies required (uses standard library)
python3 -m pytest  # Optional: for running tests
```

## Quick Start

### Option 1: Single Server (Original)

```bash
python3 server.py
```

The server will start on `127.0.0.1:65433` by default.

### Option 2: 3-Node Cluster (NEW)

```bash
# Start a 3-node cluster with primary/secondary replication
python3 start_cluster.py --mode primary_secondary

# Or start with master-less replication
python3 start_cluster.py --mode masterless
```

This starts nodes on ports 65500, 65501, and 65502.

## Usage

### Single Server Client

```python
from client import KVClient

c = KVClient(host='127.0.0.1', port=65433)
c.set('foo', 'bar')
print(c.get('foo'))  # Output: 'bar'
```

### Cluster Client (NEW)

```python
from cluster_client import ClusterKVClient

# Connect to cluster
client = ClusterKVClient([
    ('127.0.0.1', 65500),
    ('127.0.0.1', 65501),
    ('127.0.0.1', 65502),
])

# Basic operations (automatically routes to leader)
client.set('key1', 'value1')
print(client.get('key1'))

# Check cluster status
statuses = client.get_cluster_status()
for s in statuses:
    print(f"{s['node_id']}: {s['role']}")

# Full-text search
results = client.fulltext_search('search query')
for key, score in results:
    print(f"{key}: {score}")

# Semantic search
results = client.semantic_search('find similar documents')
```

### Using Indexed KV Store Directly

```python
from indexes import IndexedKVStore

store = IndexedKVStore(
    enable_value_index=True,
    enable_fulltext=True,
    enable_embeddings=True
)

# Store documents
store.set('doc1', 'Python is a programming language')
store.set('doc2', 'Machine learning with neural networks')
store.set('doc3', 'Database systems and storage')

# Value index: find by exact value
keys = store.search_by_value('some_value')

# Range query (for numeric values)
store.set('score1', 85)
store.set('score2', 92)
store.set('score3', 78)
keys = store.search_by_range(80, 90)  # Returns ['score1']

# Full-text search
results = store.fulltext_search('programming language')
# Returns: [('doc1', 2.5), ('doc2', 0.3), ...]

# Semantic search
results = store.semantic_search('AI and deep learning')
# Returns documents semantically similar to query

# Hybrid search (combines full-text and semantic)
results = store.hybrid_search('programming AI', fulltext_weight=0.6)
```

## Cluster Architecture

### Primary/Secondary Mode
```
┌─────────────┐     Replication      ┌─────────────┐
│   Primary   │ ──────────────────► │  Secondary  │
│   (node1)   │                      │   (node2)   │
└─────────────┘                      └─────────────┘
       │                                    
       │         Replication         ┌─────────────┐
       └───────────────────────────► │  Secondary  │
                                     │   (node3)   │
                                     └─────────────┘

• Writes go ONLY to Primary
• Reads go ONLY to Primary (for strong consistency)
• Primary replicates to all Secondaries
• If Primary fails, election happens automatically
```

### Master-less Mode
```
┌─────────────┐     Sync      ┌─────────────┐
│   Node 1    │ ◄───────────► │   Node 2    │
└─────────────┘               └─────────────┘
       ▲                             ▲
       │           Sync              │
       │      ┌─────────────┐        │
       └─────►│   Node 3    │◄───────┘
              └─────────────┘

• Any node can accept writes
• Vector clocks track causality
• Last-writer-wins for conflicts
• No single point of failure
```

### Leader Election (Raft-inspired)

1. Nodes start as secondaries with random election timeouts
2. If no heartbeat received, node becomes candidate
3. Candidate requests votes from peers
4. Majority votes = new leader
5. Leader sends heartbeats to maintain authority

## Indexing System

### Value Index
- B-tree-like structure for value lookups
- Supports: exact match, range queries, prefix search
- O(log n) lookup complexity

### Inverted Index
- Full-text search with BM25 ranking
- Tokenization with stopword removal
- Simple stemming for better recall
- Document frequency and term frequency tracking

### Word Embedding Index
- Semantic similarity using word vectors
- Document vectors by averaging word vectors
- Cosine similarity for ranking
- Hybrid search combines BM25 + embeddings

## Run Tests

```bash
# Run all tests
pytest test_kvstore.py test_cluster.py -v

# Run only cluster tests
pytest test_cluster.py -v

# Run specific test class
pytest test_cluster.py::TestLeaderElection -v
```

### Run Benchmarks

```bash
python3 kvstore/benchmark_kvstore.py
```

Expected output:
```
=== Write Throughput Test ===
Write throughput: 150-300 ops/sec
Average latency: 3-6 ms/op

=== Read Throughput Test ===
Read throughput: 200-400 ops/sec
Average latency: 2-5 ms/op

=== Durability Test ===
Durability rate: 95-100%
```

## Performance Characteristics

### Current Performance
- **Write Throughput**: ~150-300 ops/sec (limited by fsync)
- **Read Throughput**: ~200-400 ops/sec
- **Bulk Operations**: 10-20x faster than individual operations
- **Durability**: 95-100% of acknowledged writes survive crashes

### Performance Notes
- Each write operation includes an fsync for durability
- For higher throughput, consider:
  - Write-ahead logging (WAL)
  - Group commits / batching
  - Async replication
- Network latency affects performance more than disk I/O for small values

## Durability Guarantees

### What's Guaranteed
✅ Atomic writes using temp file + rename  
✅ fsync ensures data reaches disk  
✅ Thread-safe operations with proper locking  
✅ Survives process crashes and kills  
✅ Handles corrupted data files gracefully  

### What's NOT Guaranteed
❌ Distributed consistency (single server)  
❌ Protection against disk failure (no replication)  
❌ Transaction support (no multi-key ACID)  

## API Reference

### Client Methods

| Method | Parameters | Returns | Description |
|--------|-----------|---------|-------------|
| `set(key, value)` | key: any, value: any | 'OK' | Store a key-value pair |
| `get(key)` | key: any | value or None | Retrieve a value |
| `delete(key)` | key: any | 'OK' or 'NOT_FOUND' | Delete a key |
| `bulk_set(items)` | items: list of tuples | 'OK' | Store multiple pairs |
| `exists(key)` | key: any | bool | Check if key exists |
| `keys()` | - | list | Get all keys |

### Error Handling

```python
from kvstore.client import KVClient, ServerError

try:
    c = KVClient()
    c.set('key', 'value')
except ConnectionError as e:
    print(f"Cannot connect to server: {e}")
except ServerError as e:
    print(f"Server error: {e}")
except Exception as e:
    print(f"Unexpected error: {e}")
```

## Optimization Ideas

### For Higher Throughput
1. **Write-Ahead Log (WAL)**: Buffer writes in memory, persist in batches
2. **Group Commits**: Bundle multiple operations into single fsync
3. **Read Caching**: Keep hot keys in memory
4. **Connection Pooling**: Reuse TCP connections

### For Better Scalability
1. **Sharding**: Distribute keys across multiple servers
2. **Replication**: Add replicas for read scaling and availability
3. **Consistent Hashing**: Enable dynamic server addition/removal

### For Production Use
1. **Authentication**: Add user/password support
2. **Encryption**: TLS for network traffic, encryption at rest
3. **Monitoring**: Metrics export (Prometheus, StatsD)
4. **Admin Interface**: Health checks, stats endpoint
5. **Backup/Restore**: Snapshot and restore functionality

## Troubleshooting

### Server won't start
- Check if port 65433 is already in use: `lsof -i :65433`
- Try a different port in both server and client

### Connection refused
- Ensure server is running: `ps aux | grep server.py`
- Check firewall settings
- Verify host/port in client matches server

### Data loss after crash
- Ensure disk is not full
- Check file permissions for kvstore.db
- Review server logs for fsync errors

### Poor performance
- Use `bulk_set()` instead of multiple `set()` calls
- Consider batching operations
- Check network latency with `ping`

## License

MIT License - feel free to use in your projects!

## Contributing

Contributions welcome! Areas for improvement:
- HTTP/REST API support
- More sophisticated persistence (LSM tree, B-tree)
- Distributed mode with Raft consensus
- Metrics and monitoring integration
- Compression support