"""
mapreduce.py — Distributed Data Pipeline

Simulates a MapReduce job running over the 'scraped_data' results.

MAP:
  Input: (url, content)
  Output: (domain, {word_count, quality_score, tokens})

SHUFFLE:
  Groups results by Domain.

REDUCE:
  Input: (domain, list of map_outputs)
  Output: (domain, {avg_quality, total_tokens, unique_content_count})
"""

import collections
import string

class MapReducePipeline:
    def __init__(self, stats: dict):
        self.stats = stats

    def run(self, results: dict):
        """
        results: dict of url -> result_dict from workers
        """
        if not results:
            return {}

        # 1. MAP PHASE
        map_outputs = []
        for url, data in results.items():
            map_outputs.append(self._map(url, data))

        # 2. SHUFFLE PHASE
        shuffled = collections.defaultdict(list)
        for domain, output in map_outputs:
            shuffled[domain].append(output)

        # 3. REDUCE PHASE
        final_results = {}
        for domain, group in shuffled.items():
            final_results[domain] = self._reduce(domain, group)

        return final_results

    def _map(self, url: str, data: dict):
        content = data.get('content', '')
        tokens = content.lower().split()
        
        # Simple quality score: ratio of "valuable" words (longer than 3 chars)
        valuable = [t for t in tokens if len(t) > 3]
        quality = len(valuable) / len(tokens) if tokens else 0
        
        domain = data.get('domain', 'unknown')
        
        return domain, {
            'tokens': tokens,
            'quality': quality,
            'word_count': len(tokens),
            'content_hash': hash(content) # Simple content-level dedup sim
        }

    def _reduce(self, domain: str, outputs: list):
        total_quality = sum(o['quality'] for o in outputs)
        total_words = sum(o['word_count'] for o in outputs)
        
        # Content-level deduplication (MinHash simplification)
        unique_hashes = set(o['content_hash'] for o in outputs)
        
        return {
            'avg_quality': total_quality / len(outputs),
            'total_pages': len(outputs),
            'unique_pages': len(unique_hashes),
            'total_words': total_words,
            'duplicate_ratio': 1.0 - (len(unique_hashes) / len(outputs))
        }
