"""
url_generator.py — Structured URL & Mock Content Generator

Generates 'mock_web_content.json' which acts as the source data for our scraper.
Each URL is mapped to a dictionary containing:
  - content: The full article text
  - metadata: Author, date, category
  - quality: A hidden quality score (used for MapReduce validation)
"""

import json
import random
import uuid
import time

DOMAINS_CONFIG = {
    'sports-central.net': {
        'vocab': ['goal', 'match', 'stadium', 'championship', 'victory', 'score', 'referee', 'season'],
        'authors': ['John Sport', 'Sara Goal', 'Mike Pitch'],
        'patterns': ['match/{year}/{t1}-vs-{t2}', 'player/{name}/stats'],
        'teams': ['Lions', 'Tigers', 'Eagles', 'Warriors', 'Titans', 'sharks'],
        'players': ['Jordan', 'Messi', 'Brady', 'Williams', 'Curry']
    },
    'tech-blog.org': {
        'vocab': ['algorithm', 'frontend', 'backend', 'api', 'compiler', 'deployment', 'latency', 'cloud'],
        'authors': ['Alice Code', 'Bob Script', 'Charlie Byte'],
        'patterns': ['article/{year}/{month}/{slug}', 'devlog/{id}/{category}'],
        'slugs': ['rust-vs-go', 'distributed-systems-101', 'ai-future', 'raft-consensus-guide'],
        'categories': ['backend', 'frontend', 'devops', 'ai']
    },
    'finance-daily.com': {
        'vocab': ['market', 'inflation', 'stock', 'equity', 'trading', 'portfolio', 'dividend', 'index'],
        'authors': ['Bull Market', 'Bear Finance', 'Rich Ledger'],
        'patterns': ['stock/{ticker}/history', 'market-news/{category}/{id}'],
        'tickers': ['AAPL', 'GOOGL', 'TSLA', 'BTC', 'ETH', 'NVDA'],
        'categories': ['crypto', 'nasdaq', 'forex', 'commodities']
    }
}

def generate_url_and_data(domain):
    config = DOMAINS_CONFIG[domain]
    pattern = random.choice(config['patterns'])
    
    # 1. Generate URL
    if domain == 'sports-central.net':
        if 'match' in pattern:
            url = f"{domain}/{pattern.format(year=random.randint(2020, 2024), t1=random.choice(config['teams']), t2=random.choice(config['teams']))}"
        else:
            url = f"{domain}/{pattern.format(name=random.choice(config['players']))}"
    elif domain == 'tech-blog.org':
        if 'article' in pattern:
            url = f"{domain}/{pattern.format(year=2024, month=random.randint(1, 12), slug=random.choice(config['slugs']))}"
        else:
            url = f"{domain}/{pattern.format(id=str(uuid.uuid4())[:8], category=random.choice(config['categories']))}"
    elif domain == 'finance-daily.com':
        if 'stock' in pattern:
            url = f"{domain}/{pattern.format(ticker=random.choice(config['tickers']))}"
        else:
            url = f"{domain}/{pattern.format(category=random.choice(config['categories']), id=random.randint(1000, 9999))}"
    else:
        url = f"{domain}/page-{random.randint(1, 1000)}"

    # 2. Generate associated "Data"
    content_words = random.choices(config.get('vocab', ['text', 'data']), k=random.randint(50, 150))
    data = {
        'url': url,
        'content': ' '.join(content_words),
        'author': random.choice(config.get('authors', ['Anonymous'])),
        'timestamp': time.time() - random.randint(0, 1000000),
        'quality_score': random.uniform(0.1, 1.0)
    }
    return url, data

def main(count=1000):
    print(f"Generating {count} URLs and their associated content...")
    mock_web = {}
    domains = list(DOMAINS_CONFIG.keys())
    
    while len(mock_web) < count:
        domain = random.choice(domains)
        url, data = generate_url_and_data(domain)
        if url not in mock_web:
            mock_web[url] = data
            
    # Save the "Internet" to a file
    with open('mock_web_content.json', 'w') as f:
        json.dump(mock_web, f, indent=2)
        
    # Also save just the URL list for the coordinator to load as a queue
    urls_only = [{'url': u} for u in mock_web.keys()]
    with open('url_seed_list.json', 'w') as f:
        json.dump(urls_only, f, indent=2)
        
    print(f"Done! Created 'mock_web_content.json' (The Data) and 'url_seed_list.json' (The Queue)")

if __name__ == "__main__":
    import sys
    n = 2000 # Let's do 2000 for a start
    if len(sys.argv) > 1:
        n = int(sys.argv[1])
    main(n)
