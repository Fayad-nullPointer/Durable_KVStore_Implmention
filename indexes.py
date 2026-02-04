"""
Indexing module for KV Store.
Provides value indexes, inverted index for full-text search,
and word embedding-based semantic search.
"""

import re
import math
import pickle
import os
import threading
import hashlib
from typing import Dict, List, Set, Any, Optional, Tuple
from collections import defaultdict
from dataclasses import dataclass, field
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


@dataclass
class IndexEntry:
    """Entry in the value index."""
    key: str
    value: Any
    hash_value: str


class ValueIndex:
    """
    B-Tree-like index on values for fast lookups.
    Supports exact match, range queries, and prefix matching.
    """
    
    def __init__(self, index_name: str = "default"):
        self.index_name = index_name
        self.lock = threading.RLock()
        
        # Main index: value -> set of keys
        self.value_to_keys: Dict[Any, Set[str]] = defaultdict(set)
        
        # Sorted values for range queries (for comparable types)
        self.sorted_values: List[Tuple[Any, str]] = []
        self._sorted_dirty = True
        
        # Hash index for complex objects
        self.hash_to_keys: Dict[str, Set[str]] = defaultdict(set)
        
        # Statistics
        self.stats = {
            'total_entries': 0,
            'unique_values': 0,
            'index_hits': 0,
            'index_misses': 0
        }
    
    def add(self, key: str, value: Any) -> None:
        """Add a key-value pair to the index."""
        with self.lock:
            # Remove old entry if exists
            self.remove(key)
            
            # Add to value index
            try:
                # Try to use value directly for hashable types
                self.value_to_keys[value].add(key)
            except TypeError:
                # For unhashable types, use a hash
                pass
            
            # Add to hash index
            value_hash = self._hash_value(value)
            self.hash_to_keys[value_hash].add(key)
            
            self._sorted_dirty = True
            self.stats['total_entries'] += 1
            self.stats['unique_values'] = len(self.value_to_keys)
    
    def remove(self, key: str) -> None:
        """Remove a key from the index."""
        with self.lock:
            # We need to scan to find the key's value
            # In production, we'd maintain a reverse mapping
            keys_to_remove = []
            for value, keys in self.value_to_keys.items():
                if key in keys:
                    keys.discard(key)
                    if not keys:
                        keys_to_remove.append(value)
            
            for value in keys_to_remove:
                del self.value_to_keys[value]
            
            # Clean hash index
            hash_keys_to_remove = []
            for hash_val, keys in self.hash_to_keys.items():
                if key in keys:
                    keys.discard(key)
                    if not keys:
                        hash_keys_to_remove.append(hash_val)
            
            for hash_val in hash_keys_to_remove:
                del self.hash_to_keys[hash_val]
            
            self._sorted_dirty = True
    
    def find_by_value(self, value: Any) -> Set[str]:
        """Find all keys with the given value."""
        with self.lock:
            self.stats['index_hits'] += 1
            try:
                return set(self.value_to_keys.get(value, set()))
            except TypeError:
                # Unhashable type, use hash lookup
                value_hash = self._hash_value(value)
                return set(self.hash_to_keys.get(value_hash, set()))
    
    def find_by_range(self, min_value: Any, max_value: Any, 
                      include_min: bool = True, include_max: bool = True) -> Set[str]:
        """Find all keys with values in the given range."""
        with self.lock:
            self._ensure_sorted()
            
            result = set()
            for value, key in self.sorted_values:
                try:
                    in_range = True
                    if include_min:
                        in_range = in_range and value >= min_value
                    else:
                        in_range = in_range and value > min_value
                    
                    if include_max:
                        in_range = in_range and value <= max_value
                    else:
                        in_range = in_range and value < max_value
                    
                    if in_range:
                        result.add(key)
                except TypeError:
                    # Non-comparable types
                    continue
            
            return result
    
    def find_by_prefix(self, prefix: str) -> Set[str]:
        """Find all keys where value starts with prefix (for strings)."""
        with self.lock:
            result = set()
            for value, keys in self.value_to_keys.items():
                if isinstance(value, str) and value.startswith(prefix):
                    result.update(keys)
            return result
    
    def _hash_value(self, value: Any) -> str:
        """Create a hash of a value."""
        try:
            return hashlib.md5(pickle.dumps(value)).hexdigest()
        except Exception:
            return hashlib.md5(str(value).encode()).hexdigest()
    
    def _ensure_sorted(self) -> None:
        """Ensure sorted values list is up to date."""
        if self._sorted_dirty:
            self.sorted_values = []
            for value, keys in self.value_to_keys.items():
                for key in keys:
                    try:
                        # Only include comparable types
                        _ = value < value
                        self.sorted_values.append((value, key))
                    except TypeError:
                        continue
            
            try:
                self.sorted_values.sort(key=lambda x: x[0])
            except TypeError:
                pass
            
            self._sorted_dirty = False
    
    def get_stats(self) -> Dict:
        """Get index statistics."""
        with self.lock:
            return dict(self.stats)


class InvertedIndex:
    """
    Inverted index for full-text search.
    Supports tokenization, stopword removal, and TF-IDF ranking.
    """
    
    # Common English stopwords
    STOPWORDS = {
        'a', 'an', 'the', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for',
        'of', 'with', 'by', 'from', 'is', 'are', 'was', 'were', 'be', 'been',
        'being', 'have', 'has', 'had', 'do', 'does', 'did', 'will', 'would',
        'could', 'should', 'may', 'might', 'must', 'shall', 'can', 'need',
        'it', 'its', 'this', 'that', 'these', 'those', 'i', 'you', 'he', 'she',
        'we', 'they', 'what', 'which', 'who', 'whom', 'where', 'when', 'why', 'how',
        'all', 'each', 'every', 'both', 'few', 'more', 'most', 'other', 'some',
        'such', 'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than', 'too',
        'very', 's', 't', 'just', 'don', 'now', 'as', 'if', 'into', 'about'
    }
    
    def __init__(self, use_stemming: bool = True, remove_stopwords: bool = True):
        self.use_stemming = use_stemming
        self.remove_stopwords = remove_stopwords
        self.lock = threading.RLock()
        
        # term -> {key: term_frequency}
        self.index: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        
        # key -> {term: term_frequency}
        self.doc_terms: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        
        # Document frequency: term -> number of documents containing term
        self.doc_freq: Dict[str, int] = defaultdict(int)
        
        # Total documents
        self.total_docs = 0
        
        # Document lengths for normalization
        self.doc_lengths: Dict[str, int] = {}
        
        # Average document length
        self.avg_doc_length = 0.0
    
    def tokenize(self, text: str) -> List[str]:
        """Tokenize text into terms."""
        if not isinstance(text, str):
            text = str(text)
        
        # Convert to lowercase and split on non-alphanumeric
        tokens = re.findall(r'\b[a-zA-Z0-9]+\b', text.lower())
        
        # Remove stopwords if enabled
        if self.remove_stopwords:
            tokens = [t for t in tokens if t not in self.STOPWORDS]
        
        # Apply simple stemming if enabled
        if self.use_stemming:
            tokens = [self._simple_stem(t) for t in tokens]
        
        return tokens
    
    def _simple_stem(self, word: str) -> str:
        """Apply simple Porter-like stemming."""
        # Remove common suffixes
        suffixes = ['ing', 'ly', 'ed', 'ies', 'ive', 'es', 's', 'ment', 'ness', 'tion', 'able', 'ible']
        for suffix in suffixes:
            if word.endswith(suffix) and len(word) > len(suffix) + 2:
                word = word[:-len(suffix)]
                break
        return word
    
    def add(self, key: str, value: Any) -> None:
        """Add a document to the index."""
        with self.lock:
            # Remove old entry if exists
            if key in self.doc_terms:
                self.remove(key)
            
            # Tokenize
            tokens = self.tokenize(str(value))
            
            if not tokens:
                return
            
            # Count term frequencies
            term_counts: Dict[str, int] = defaultdict(int)
            for token in tokens:
                term_counts[token] += 1
            
            # Update indexes
            for term, count in term_counts.items():
                self.index[term][key] = count
                self.doc_terms[key][term] = count
                if key not in self.index[term] or self.index[term][key] == 0:
                    self.doc_freq[term] += 1
            
            self.doc_lengths[key] = len(tokens)
            self.total_docs += 1
            self._update_avg_length()
    
    def remove(self, key: str) -> None:
        """Remove a document from the index."""
        with self.lock:
            if key not in self.doc_terms:
                return
            
            # Remove from term index
            for term in self.doc_terms[key]:
                if term in self.index and key in self.index[term]:
                    del self.index[term][key]
                    self.doc_freq[term] -= 1
                    if self.doc_freq[term] <= 0:
                        del self.doc_freq[term]
                    if not self.index[term]:
                        del self.index[term]
            
            del self.doc_terms[key]
            if key in self.doc_lengths:
                del self.doc_lengths[key]
            self.total_docs -= 1
            self._update_avg_length()
    
    def _update_avg_length(self) -> None:
        """Update average document length."""
        if self.doc_lengths:
            self.avg_doc_length = sum(self.doc_lengths.values()) / len(self.doc_lengths)
        else:
            self.avg_doc_length = 0.0
    
    def search(self, query: str, top_k: int = 10) -> List[Tuple[str, float]]:
        """
        Search for documents matching query.
        Returns list of (key, score) tuples sorted by relevance.
        """
        with self.lock:
            query_terms = self.tokenize(query)
            
            if not query_terms:
                return []
            
            # Calculate BM25 scores
            scores: Dict[str, float] = defaultdict(float)
            k1 = 1.5  # BM25 parameter
            b = 0.75  # BM25 parameter
            
            for term in query_terms:
                if term not in self.index:
                    continue
                
                # IDF
                df = self.doc_freq.get(term, 0)
                if df == 0:
                    continue
                idf = math.log((self.total_docs - df + 0.5) / (df + 0.5) + 1)
                
                for key, tf in self.index[term].items():
                    doc_len = self.doc_lengths.get(key, 1)
                    
                    # BM25 score
                    numerator = tf * (k1 + 1)
                    denominator = tf + k1 * (1 - b + b * doc_len / max(self.avg_doc_length, 1))
                    scores[key] += idf * numerator / denominator
            
            # Sort by score
            sorted_results = sorted(scores.items(), key=lambda x: -x[1])
            return sorted_results[:top_k]
    
    def search_phrase(self, phrase: str, top_k: int = 10) -> List[Tuple[str, float]]:
        """Search for exact phrase matches."""
        # First get candidates using regular search
        candidates = self.search(phrase, top_k=top_k * 2)
        
        # Filter by exact phrase match
        # Note: We need the original text for phrase matching
        # This is a limitation - in production, store positions
        return candidates[:top_k]
    
    def get_term_frequency(self, term: str) -> int:
        """Get total frequency of a term across all documents."""
        with self.lock:
            term = self._simple_stem(term.lower()) if self.use_stemming else term.lower()
            return sum(self.index.get(term, {}).values())
    
    def get_document_frequency(self, term: str) -> int:
        """Get number of documents containing a term."""
        with self.lock:
            term = self._simple_stem(term.lower()) if self.use_stemming else term.lower()
            return self.doc_freq.get(term, 0)
    
    def get_vocabulary(self) -> Set[str]:
        """Get all indexed terms."""
        with self.lock:
            return set(self.index.keys())


class WordEmbeddingIndex:
    """
    Word embedding-based semantic search index.
    Uses simple word vectors for semantic similarity.
    """
    
    def __init__(self, embedding_dim: int = 50):
        self.embedding_dim = embedding_dim
        self.lock = threading.RLock()
        
        # Pre-trained or random word vectors
        self.word_vectors: Dict[str, List[float]] = {}
        
        # Document vectors: key -> embedding
        self.doc_vectors: Dict[str, List[float]] = {}
        
        # Original text for each key (for re-indexing)
        self.doc_text: Dict[str, str] = {}
        
        # Initialize with random vectors (in production, use pre-trained)
        self._initialize_random_vectors()
    
    def _initialize_random_vectors(self) -> None:
        """Initialize random word vectors for common words."""
        import random
        random.seed(42)  # For reproducibility
        
        # Common words to pre-generate vectors for
        common_words = [
            'the', 'be', 'to', 'of', 'and', 'a', 'in', 'that', 'have', 'i',
            'it', 'for', 'not', 'on', 'with', 'he', 'as', 'you', 'do', 'at',
            'this', 'but', 'his', 'by', 'from', 'they', 'we', 'say', 'her', 'she',
            'or', 'an', 'will', 'my', 'one', 'all', 'would', 'there', 'their', 'what',
            'database', 'server', 'client', 'key', 'value', 'store', 'data', 'index',
            'search', 'query', 'result', 'document', 'text', 'word', 'term', 'score',
            'python', 'java', 'code', 'function', 'class', 'method', 'variable',
            'computer', 'machine', 'learning', 'artificial', 'intelligence', 'neural',
            'network', 'deep', 'model', 'train', 'test', 'accuracy', 'loss',
            'hello', 'world', 'good', 'bad', 'great', 'small', 'large', 'fast', 'slow'
        ]
        
        for word in common_words:
            self.word_vectors[word] = self._random_vector()
    
    def _random_vector(self) -> List[float]:
        """Generate a random normalized vector."""
        import random
        vec = [random.gauss(0, 1) for _ in range(self.embedding_dim)]
        magnitude = math.sqrt(sum(v ** 2 for v in vec))
        if magnitude > 0:
            vec = [v / magnitude for v in vec]
        return vec
    
    def _get_word_vector(self, word: str) -> List[float]:
        """Get vector for a word, generating if needed."""
        word = word.lower()
        if word not in self.word_vectors:
            # Generate deterministic random vector based on word hash
            import random
            seed = int(hashlib.md5(word.encode()).hexdigest()[:8], 16)
            random.seed(seed)
            self.word_vectors[word] = self._random_vector()
        return self.word_vectors[word]
    
    def _text_to_vector(self, text: str) -> List[float]:
        """Convert text to a vector by averaging word vectors."""
        words = re.findall(r'\b[a-zA-Z]+\b', text.lower())
        
        if not words:
            return [0.0] * self.embedding_dim
        
        # Average word vectors
        result = [0.0] * self.embedding_dim
        for word in words:
            vec = self._get_word_vector(word)
            for i in range(self.embedding_dim):
                result[i] += vec[i]
        
        # Normalize
        magnitude = math.sqrt(sum(v ** 2 for v in result))
        if magnitude > 0:
            result = [v / magnitude for v in result]
        
        return result
    
    def add(self, key: str, value: Any) -> None:
        """Add a document to the embedding index."""
        with self.lock:
            text = str(value)
            self.doc_text[key] = text
            self.doc_vectors[key] = self._text_to_vector(text)
    
    def remove(self, key: str) -> None:
        """Remove a document from the index."""
        with self.lock:
            if key in self.doc_vectors:
                del self.doc_vectors[key]
            if key in self.doc_text:
                del self.doc_text[key]
    
    def _cosine_similarity(self, vec1: List[float], vec2: List[float]) -> float:
        """Calculate cosine similarity between two vectors."""
        dot_product = sum(a * b for a, b in zip(vec1, vec2))
        mag1 = math.sqrt(sum(a ** 2 for a in vec1))
        mag2 = math.sqrt(sum(b ** 2 for b in vec2))
        
        if mag1 == 0 or mag2 == 0:
            return 0.0
        
        return dot_product / (mag1 * mag2)
    
    def search(self, query: str, top_k: int = 10) -> List[Tuple[str, float]]:
        """
        Search for semantically similar documents.
        Returns list of (key, similarity_score) tuples.
        """
        with self.lock:
            query_vector = self._text_to_vector(query)
            
            similarities = []
            for key, doc_vector in self.doc_vectors.items():
                sim = self._cosine_similarity(query_vector, doc_vector)
                similarities.append((key, sim))
            
            # Sort by similarity
            similarities.sort(key=lambda x: -x[1])
            return similarities[:top_k]
    
    def find_similar(self, key: str, top_k: int = 10) -> List[Tuple[str, float]]:
        """Find documents similar to a given document."""
        with self.lock:
            if key not in self.doc_vectors:
                return []
            
            target_vector = self.doc_vectors[key]
            
            similarities = []
            for other_key, doc_vector in self.doc_vectors.items():
                if other_key != key:
                    sim = self._cosine_similarity(target_vector, doc_vector)
                    similarities.append((other_key, sim))
            
            similarities.sort(key=lambda x: -x[1])
            return similarities[:top_k]


class IndexedKVStore:
    """
    KV Store with indexing capabilities.
    Combines value index, inverted index, and embedding index.
    """
    
    def __init__(self, enable_value_index: bool = True,
                 enable_fulltext: bool = True,
                 enable_embeddings: bool = True):
        self.data: Dict[str, Any] = {}
        self.lock = threading.RLock()
        
        # Indexes
        self.value_index = ValueIndex() if enable_value_index else None
        self.inverted_index = InvertedIndex() if enable_fulltext else None
        self.embedding_index = WordEmbeddingIndex() if enable_embeddings else None
        
        self._enable_value_index = enable_value_index
        self._enable_fulltext = enable_fulltext
        self._enable_embeddings = enable_embeddings
    
    def set(self, key: str, value: Any) -> str:
        """Set a key-value pair and update indexes."""
        with self.lock:
            self.data[key] = value
            
            if self.value_index:
                self.value_index.add(key, value)
            
            if self.inverted_index:
                self.inverted_index.add(key, value)
            
            if self.embedding_index:
                self.embedding_index.add(key, value)
            
            return 'OK'
    
    def get(self, key: str) -> Any:
        """Get a value by key."""
        with self.lock:
            return self.data.get(key)
    
    def delete(self, key: str) -> str:
        """Delete a key and update indexes."""
        with self.lock:
            if key not in self.data:
                return 'NOT_FOUND'
            
            del self.data[key]
            
            if self.value_index:
                self.value_index.remove(key)
            
            if self.inverted_index:
                self.inverted_index.remove(key)
            
            if self.embedding_index:
                self.embedding_index.remove(key)
            
            return 'OK'
    
    def search_by_value(self, value: Any) -> Set[str]:
        """Find keys with exact value match."""
        if not self.value_index:
            # Fallback to linear scan
            return {k for k, v in self.data.items() if v == value}
        return self.value_index.find_by_value(value)
    
    def search_by_range(self, min_value: Any, max_value: Any) -> Set[str]:
        """Find keys with values in range."""
        if not self.value_index:
            return {k for k, v in self.data.items() 
                    if min_value <= v <= max_value}
        return self.value_index.find_by_range(min_value, max_value)
    
    def fulltext_search(self, query: str, top_k: int = 10) -> List[Tuple[str, float]]:
        """Perform full-text search."""
        if not self.inverted_index:
            raise ValueError("Full-text search not enabled")
        return self.inverted_index.search(query, top_k)
    
    def semantic_search(self, query: str, top_k: int = 10) -> List[Tuple[str, float]]:
        """Perform semantic search using embeddings."""
        if not self.embedding_index:
            raise ValueError("Embedding search not enabled")
        return self.embedding_index.search(query, top_k)
    
    def hybrid_search(self, query: str, top_k: int = 10, 
                      fulltext_weight: float = 0.5) -> List[Tuple[str, float]]:
        """
        Hybrid search combining full-text and semantic search.
        """
        if not self.inverted_index or not self.embedding_index:
            raise ValueError("Both full-text and embedding search must be enabled")
        
        # Get results from both
        fulltext_results = dict(self.inverted_index.search(query, top_k * 2))
        semantic_results = dict(self.embedding_index.search(query, top_k * 2))
        
        # Normalize scores
        max_ft = max(fulltext_results.values()) if fulltext_results else 1
        max_sem = max(semantic_results.values()) if semantic_results else 1
        
        fulltext_results = {k: v / max_ft for k, v in fulltext_results.items()}
        semantic_results = {k: v / max_sem for k, v in semantic_results.items()}
        
        # Combine scores
        all_keys = set(fulltext_results.keys()) | set(semantic_results.keys())
        combined_scores = {}
        
        for key in all_keys:
            ft_score = fulltext_results.get(key, 0)
            sem_score = semantic_results.get(key, 0)
            combined_scores[key] = fulltext_weight * ft_score + (1 - fulltext_weight) * sem_score
        
        # Sort and return
        sorted_results = sorted(combined_scores.items(), key=lambda x: -x[1])
        return sorted_results[:top_k]
    
    def keys(self) -> List[str]:
        """Get all keys."""
        with self.lock:
            return list(self.data.keys())
    
    def get_index_stats(self) -> Dict:
        """Get statistics about all indexes."""
        stats = {}
        
        if self.value_index:
            stats['value_index'] = self.value_index.get_stats()
        
        if self.inverted_index:
            stats['inverted_index'] = {
                'total_docs': self.inverted_index.total_docs,
                'vocabulary_size': len(self.inverted_index.index),
                'avg_doc_length': self.inverted_index.avg_doc_length
            }
        
        if self.embedding_index:
            stats['embedding_index'] = {
                'total_docs': len(self.embedding_index.doc_vectors),
                'embedding_dim': self.embedding_index.embedding_dim,
                'vocabulary_size': len(self.embedding_index.word_vectors)
            }
        
        return stats
