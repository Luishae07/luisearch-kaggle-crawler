#!/usr/bin/env python3
"""Render-hosted Kaggle crawler.

Kaggle is a pure React SPA -- fetched HTML has real <meta> title/description
but an empty <div id="root"></div> body (confirmed directly) and no
sitemap.xml or crawlable <a> links, so a plain HTML crawl (the pattern used
for railway/apify_crawler.py) can't discover pages or extract real content.
Kaggle's own public REST API (Authorization: Bearer <token>, no SDK needed --
confirmed working via plain urllib) is the real, structured content source:
datasets/list, competitions/list, and kernels/list, each with title +
subtitle/description + tags.

Deliberately BOUNDED to ~5000 seeds total and runs once per pass (long sleep
between passes, no external keep-alive) -- the Lemmy crawler's unbounded
deep-pagination + an always-on cron ping caused runaway growth (1.8M+ rows,
14.7GB DB, degraded Luisearch's own query latency from ~0.4s to ~9s) before
that was caught and walked back. Not repeating that here.

Pushes results to /api/crawl-ingest -- same as every other remote crawler in
this family, since search-index.db only exists on the box locally.

Env vars:
  INGEST_URL    -- e.g. https://<tunnel>/api/crawl-ingest
  INGEST_TOKEN  -- bearer token for that endpoint
  KAGGLE_TOKEN  -- Kaggle API token (Authorization: Bearer <token>)
"""
import json, os, time, urllib.error, urllib.parse, urllib.request

INGEST_URL = os.environ['INGEST_URL']
INGEST_TOKEN = os.environ['INGEST_TOKEN']
KAGGLE_TOKEN = os.environ['KAGGLE_TOKEN']

UA = 'LuisearchKaggleCrawler/1.0 (+https://luisearch.pages.dev)'
KAGGLE_BASE = 'https://www.kaggle.com/api/v1'

TOTAL_SEED_CAP = 5000
PER_CATEGORY_CAP = TOTAL_SEED_CAP // 3  # datasets, competitions, kernels
PAGE_SIZE = 20

# Tag names that mark low-quality/NSFW-adjacent/spam content -- skip anything
# tagged with these rather than indexing it.
BLACKLIST_TAGS = {
    'nsfw', 'adult content', 'gambling', 'currency', 'cryptocurrency scam',
}
# Specific owner/refs known to be spam/copy-paste dataset farms -- extend as
# more turn up rather than guessing a big list upfront.
BLACKLIST_REFS = set()

PASS_INTERVAL_SECONDS = 24 * 60 * 60  # once a day -- bounded, not perpetual


def fetch_json(url, timeout=15):
    req = urllib.request.Request(url, headers={
        'User-Agent': UA, 'Accept': 'application/json',
        'Authorization': f'Bearer {KAGGLE_TOKEN}',
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def is_blacklisted(tags, ref):
    if ref in BLACKLIST_REFS:
        return True
    tag_names = {(t.get('name') or '').lower() for t in (tags or [])}
    return bool(tag_names & BLACKLIST_TAGS)


def crawl_datasets(cap):
    pages_out = []
    page = 1
    while len(pages_out) < cap:
        url = f'{KAGGLE_BASE}/datasets/list?page={page}&pageSize={PAGE_SIZE}'
        try:
            items = fetch_json(url)
        except Exception as e:
            print(f'  datasets page {page} failed: {e}', flush=True)
            break
        if not items:
            break
        for it in items:
            ref = it.get('ref', '')
            if is_blacklisted(it.get('tags'), ref):
                continue
            title = (it.get('title') or '').strip()
            page_url = it.get('url') or f'https://www.kaggle.com/datasets/{ref}'
            subtitle = (it.get('subtitle') or '').strip()
            owner = (it.get('ownerName') or '').strip()
            tag_names = ', '.join(t.get('name', '') for t in (it.get('tags') or [])[:10])
            content = f'{subtitle}. Uploaded by {owner}. Tags: {tag_names}'.strip()
            if not title or not content.strip('. '):
                continue
            description = f'Kaggle dataset • {it.get("downloadCount", 0)} downloads • {it.get("voteCount", 0)} votes'
            pages_out.append({'url': page_url, 'title': f'{title} | Kaggle', 'content': content[:5000],
                               'description': description, 'links': []})
        page += 1
        if page > 260:  # PER_CATEGORY_CAP / PAGE_SIZE with headroom
            break
    return pages_out[:cap]


def crawl_competitions(cap):
    pages_out = []
    page = 1
    while len(pages_out) < cap:
        url = f'{KAGGLE_BASE}/competitions/list?page={page}'
        try:
            items = fetch_json(url)
        except Exception as e:
            print(f'  competitions page {page} failed: {e}', flush=True)
            break
        if not items:
            break
        for it in items:
            ref = it.get('ref', '')
            if is_blacklisted(it.get('tags'), ref):
                continue
            title = (it.get('title') or '').strip()
            page_url = it.get('url') or ref
            desc = (it.get('description') or '').strip()
            org = (it.get('organizationName') or '').strip()
            reward = (it.get('reward') or '').strip()
            content = f'{desc}. Hosted by {org}. Reward: {reward}'.strip()
            if not title or not page_url:
                continue
            description = f'Kaggle competition • {it.get("category","")} • {it.get("teamCount",0)} teams'
            pages_out.append({'url': page_url, 'title': f'{title} | Kaggle', 'content': content[:5000],
                               'description': description, 'links': []})
        page += 1
        if page > 100:
            break
    return pages_out[:cap]


def crawl_kernels(cap):
    pages_out = []
    page = 1
    while len(pages_out) < cap:
        url = f'{KAGGLE_BASE}/kernels/list?page={page}&pageSize={PAGE_SIZE}'
        try:
            items = fetch_json(url)
        except Exception as e:
            print(f'  kernels page {page} failed: {e}', flush=True)
            break
        if not items:
            break
        for it in items:
            ref = it.get('ref', '')
            if is_blacklisted(None, ref):
                continue
            title = (it.get('title') or '').strip()
            author = (it.get('author') or '').strip()
            if not title or not ref:
                continue
            page_url = f'https://www.kaggle.com/code/{ref}'
            content = f'A Kaggle notebook by {author}: {title}'
            description = f'Kaggle notebook • {it.get("totalVotes", 0)} votes'
            pages_out.append({'url': page_url, 'title': f'{title} | Kaggle', 'content': content[:5000],
                               'description': description, 'links': []})
        page += 1
        if page > 260:
            break
    return pages_out[:cap]


def ingest(pages):
    total_new = 0
    for i in range(0, len(pages), 500):
        chunk = pages[i:i + 500]
        req = urllib.request.Request(
            INGEST_URL, data=json.dumps({'pages': chunk}).encode(), method='POST',
            headers={'Authorization': f'Bearer {INGEST_TOKEN}', 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                total_new += json.loads(r.read()).get('new_pages', 0)
        except Exception as e:
            print(f'  ingest chunk failed: {e}', flush=True)
    return total_new


def run():
    print(f'Crawling Kaggle (bounded to {TOTAL_SEED_CAP} seeds total)...', flush=True)
    for name, fn in (('datasets', crawl_datasets), ('competitions', crawl_competitions), ('kernels', crawl_kernels)):
        try:
            pages = fn(PER_CATEGORY_CAP)
        except Exception as e:
            print(f'  {name} failed entirely: {e}', flush=True)
            continue
        new_count = ingest(pages)
        print(f'  +{new_count} new pages from {name} ({len(pages)} fetched)', flush=True)
        time.sleep(2)
    print('Done.', flush=True)


def crawl_loop():
    while True:
        try:
            run()
        except Exception as e:
            print(f'pass failed: {e}', flush=True)
        print(f'sleeping {PASS_INTERVAL_SECONDS // 3600}h before next pass', flush=True)
        time.sleep(PASS_INTERVAL_SECONDS)


if __name__ == '__main__':
    import http.server
    import threading

    threading.Thread(target=crawl_loop, daemon=True).start()

    port = int(os.environ.get('PORT', 8080))

    class HealthHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain')
            self.end_headers()
            self.wfile.write(b'luisearch-kaggle-crawler: running\n')

    http.server.HTTPServer(('0.0.0.0', port), HealthHandler).serve_forever()
