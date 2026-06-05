#!/usr/bin/env python3
"""
Twitter List Monitoring Script — v2 (AI-first quality filtering)

Changes from v1:
- Pre-filter: lightweight binary "is this crypto?" gate (not keyword scorer)
- AI does ALL quality judgment: relevance_score 1-5, actionable, catalyst_type
- Narratives: AI-assigned free-form labels (no hardcoded NARRATIVE_MAP)
- Tickers: AI + project-to-ticker lookup from project-tickers.json
- Insights split: Thesis / Data / Take sub-topics
- DB: +relevance_score, +actionable, +sub_topic, +catalyst_type
"""

import json
import re
import sqlite3
import requests
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import time
from collections import defaultdict
from sources.db.db import emit_event
from pathlib import Path
from dotenv import load_dotenv

# Resolve .env relative to this file (triggers/social/twitter_monitor.py -> root)
env_path = Path(__file__).resolve().parent.parent.parent / '.env'
load_dotenv(dotenv_path=env_path, override=True)

# ── Paths ─────────────────────────────────────────────────────────────────────
WORKSPACE   = Path("/home/dump_cha_all/.openclaw/workspace")
DB_PATH     = WORKSPACE / "crypto-news.db"
CREDS_PATH  = WORKSPACE / ".twitter-credentials.json"
LISTS_PATH  = WORKSPACE / "twitter-lists.txt"
PROJECT_TICKERS_PATH = WORKSPACE / "project-tickers.json"
LEARNED_TICKERS_PATH = WORKSPACE / "learned-tickers.json"



WINDOW_HOURS = 2
CURATED_LIST_ID = "2000838379903300075"

# Pre-filter bar: just "is this crypto?" — AI handles quality
MIN_SCORE = 1

# AI relevance threshold: only items >= this get stored
MIN_RELEVANCE = 2

# Max items per topic in formatted output
MAX_PER_TOPIC = {
    'Macro':    3,
    'Majors':   3,
    'DAT':      5,
    'Project':  8,
    'Insights': 5,
}


# ── Project-to-ticker lookup (two-layer: base + auto-learned) ────────────────

_project_ticker_cache = None

def load_project_tickers():
    """Load merged project-name → ticker mapping from base + learned files. Cached."""
    global _project_ticker_cache
    if _project_ticker_cache is not None:
        return _project_ticker_cache

    merged = {}

    # Layer 1: base mapping (hand-curated)
    if PROJECT_TICKERS_PATH.exists():
        with open(PROJECT_TICKERS_PATH) as f:
            base = json.load(f)
            merged.update({k: v for k, v in base.items() if not k.startswith('__')})

    # Layer 2: auto-learned mapping (accumulated from AI classification)
    if LEARNED_TICKERS_PATH.exists():
        try:
            with open(LEARNED_TICKERS_PATH) as f:
                learned = json.load(f)
                merged.update(learned)
        except Exception:
            pass

    _project_ticker_cache = merged
    return _project_ticker_cache


def _invalidate_ticker_cache():
    """Force reload on next call (after learning new mappings)."""
    global _project_ticker_cache
    _project_ticker_cache = None


def learn_ticker_mappings(ai_results, tweets_batch):
    """
    Auto-discover project→ticker mappings from AI classification results.
    If AI returned a ticker and the tweet text mentions a project name we don't know yet,
    learn the mapping and save to learned-tickers.json.
    """
    current = load_project_tickers()
    known_names = set(current.keys())
    known_tickers = set(current.values())

    # Load existing learned file
    learned = {}
    if LEARNED_TICKERS_PATH.exists():
        try:
            with open(LEARNED_TICKERS_PATH) as f:
                learned = json.load(f)
        except Exception:
            learned = {}

    new_count = 0
    for tweet, ai_result in zip(tweets_batch, ai_results):
        if ai_result is None:
            continue

        # Check if AI returned discovered_mappings
        discovered = ai_result.get("discovered_mappings", [])
        for mapping in discovered:
            name = (mapping.get("name") or "").lower().strip()
            ticker = (mapping.get("ticker") or "").upper().strip()
            if not name or not ticker or len(name) < 3:
                continue
            if name in known_names:
                continue
            # Don't learn very short names that could be ambiguous
            if len(name) <= 2:
                continue

            learned[name] = ticker
            known_names.add(name)
            new_count += 1

    if new_count > 0:
        try:
            with open(LEARNED_TICKERS_PATH, 'w') as f:
                json.dump(learned, f, indent=2, ensure_ascii=False)
            _invalidate_ticker_cache()
            print(f"  📖 Learned {new_count} new ticker mappings ({len(learned)} total in learned-tickers.json)")
        except Exception as e:
            print(f"  ⚠️  Failed to save learned tickers: {e}")


def resolve_tickers_from_text(text, existing_tickers):
    """
    Scan text for project names and resolve to tickers via lookup.
    Returns deduplicated list merging existing_tickers + newly found ones.
    """
    mapping = load_project_tickers()
    if not mapping:
        return existing_tickers

    lower = text.lower()
    found = list(existing_tickers)  # copy
    found_upper = {t.upper() for t in found}

    # Sort by key length descending so "ether.fi" matches before "ether"
    for name in sorted(mapping.keys(), key=len, reverse=True):
        ticker = mapping[name]
        if ticker.upper() in found_upper:
            continue
        # Word boundary match for the project name
        if re.search(rf'(?<![a-zA-Z.]){re.escape(name)}(?![a-zA-Z.])', lower):
            found.append(ticker)
            found_upper.add(ticker.upper())

    return found


# ── Pre-filter: lightweight "is this crypto?" ────────────────────────────────

CRYPTO_TERMS = [
    'btc', 'bitcoin', 'eth', 'ethereum', 'sol', 'solana', 'crypto',
    'defi', 'nft', 'token', 'stablecoin', 'usdt', 'usdc',
    'etf', 'yield', 'tvl', 'apy', 'apr', 'liquidity', 'leverage',
    'funding rate', 'open interest', 'liquidation', 'dominance',
    'l1', 'l2', 'layer 2', 'rollup', 'bridge', 'oracle', 'amm', 'dex', 'cex',
    'wallet', 'on-chain', 'onchain', 'mainnet', 'testnet', 'blockchain',
    'airdrop', 'tge', 'listing', 'hack', 'exploit', 'depeg', 'rugpull',
    'sec', 'cftc', 'regulation', 'crypto bill', 'stablecoin bill',
    'rwa', 'depin', 'restaking', 'lst', 'lrt', 'btcfi', 'ai agent',
    'mstr', 'microstrategy', 'saylor', 'bitcoin treasury', 'metaplanet',
]

SKIP_PATTERNS = [
    r'^gm\b', r'^gn\b', r'good morning', r'good night',
    r'\bwe\'?re hiring\b', r'\bjob opening\b', r'\bapply now\b',
    r'\bjoin our team\b', r'\blooking for\b.*role',
    r'^@\w+\s.{0,60}$',
    r'\bgiveaway\b', r'\bcontest\b', r'\bwin a\b', r'\blink in bio\b',
    r'\bfollow (me|us)\b', r'\blike and (re)?share\b', r'\btag a friend\b',
    r'\bnba\b', r'\bnfl\b', r'\bwwe\b', r'\bnascar\b', r'\bboxing match\b',
    r'\bchild porn\b', r'\bsex offend\b',
    r'\bstarter pack\b',
    r'[\u3040-\u30ff\u4e00-\u9fff]',
]

RT_REQUIRED_KEYWORDS = [
    'btc', 'eth', 'crypto', 'bitcoin', 'defi', 'sol', 'token',
    'market', 'yield', 'stablecoin', 'airdrop', 'hack', 'etf',
]

# Trusted analysts — bypass pre-filter entirely
# Populate with your curated handles (lowercase)
HIGH_SIGNAL_ACCOUNTS = set()
# e.g. HIGH_SIGNAL_ACCOUNTS = {"defiignas", "dynamo_patrick", "pentaborh"}


def passes_prefilter(tweet):
    """Binary gate: is this tweet plausibly crypto-related?"""
    text  = tweet['text']
    lower = text.lower()
    author = tweet.get('author_username', '').lower()

    for pattern in SKIP_PATTERNS:
        if re.search(pattern, lower):
            return False

    if text.startswith('RT @') and not any(k in lower for k in RT_REQUIRED_KEYWORDS):
        return False

    if author in HIGH_SIGNAL_ACCOUNTS:
        return True

    if tweet.get('source_list') == CURATED_LIST_ID:
        return True

    if re.search(r'\$[A-Z]{2,10}\b', text):
        return True

    if any(term in lower for term in CRYPTO_TERMS):
        return True

    # Check project-ticker mapping as last resort
    mapping = load_project_tickers()
    if any(name in lower for name in mapping.keys()):
        return True

    return False


# ── Credentials & config ──────────────────────────────────────────────────────

def load_credentials():
    with open(CREDS_PATH) as f:
        creds = json.load(f)
    return creds.get('bearer_token') or creds.get('bearerToken')

def load_lists():
    with open(LISTS_PATH) as f:
        return [line.strip() for line in f if line.strip() and not line.startswith('#')]

def extract_list_id(url):
    return url.rstrip('/').split('/')[-1]


# ── API ───────────────────────────────────────────────────────────────────────

ALERTS_DB = DB_PATH

def load_since_ids():
    try:
        conn = sqlite3.connect(ALERTS_DB)
        conn.row_factory = sqlite3.Row
        c = conn.execute("""
            SELECT source_list, MAX(tweet_id) AS max_id
            FROM fetched_tweets
            WHERE script = 'monitor-twitter'
            GROUP BY source_list
        """)
        result = {}
        for row in c.fetchall():
            if row['source_list'] and row['max_id']:
                result[row['source_list']] = row['max_id']
        conn.close()
        if result:
            return result
    except Exception as e:
        print(f"  ⚠️  DB since_ids failed: {e}")

    since_path = WORKSPACE / ".twitter-since-ids.json"
    if since_path.exists():
        try:
            with open(since_path) as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_tweets_to_db(tweets, list_id):
    if not tweets:
        return
    try:
        conn = sqlite3.connect(ALERTS_DB)
        for t in tweets:
            try:
                conn.execute("""
                    INSERT OR IGNORE INTO fetched_tweets (tweet_id, author, text, created_at, source_list, script)
                    VALUES (?, ?, ?, ?, ?, 'monitor-twitter')
                """, (t.get('id'), t.get('author_username'), t.get('text'), t.get('created_at'), list_id))
            except Exception:
                pass
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"  ⚠️  Tweet DB write failed: {e}")


def save_since_ids(since_ids):
    since_path = WORKSPACE / ".twitter-since-ids.json"
    with open(since_path, 'w') as f:
        json.dump(since_ids, f, indent=2)


def fetch_list_tweets(list_id, bearer_token, known_since_id=None):
    url     = f"https://api.twitter.com/2/lists/{list_id}/tweets"
    headers = {"Authorization": f"Bearer {bearer_token}"}
    params  = {
        "max_results":  100,
        "tweet.fields": "created_at,author_id",
        "expansions":   "author_id",
        "user.fields":  "username",
    }

    cutoff_dt = datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)
    all_tweets = []
    newest_id = None
    pagination_token = None
    stop_at_id = known_since_id

    try:
        while True:
            if pagination_token:
                params['pagination_token'] = pagination_token

            resp = requests.get(url, headers=headers, params=params, timeout=15)

            if resp.status_code == 429:
                print(f"  ⚠️  Rate limit on list {list_id} — stopping")
                break
            if resp.status_code == 402:
                print(f"  ❌ 402 Payment Required on list {list_id}")
                break
            if resp.status_code == 400:
                print(f"  ⚠️ HTTP 400 on list {list_id} — retry without pagination")
                pagination_token = None
                continue
            if resp.status_code != 200:
                print(f"  ❌ HTTP {resp.status_code} on list {list_id}: {resp.text[:200]}")
                break

            data = resp.json()
            users = {u['id']: u['username'] for u in data.get('includes', {}).get('users', [])}

            page_has_stop_id = False
            for t in data.get('data', []):
                tweet_id = t['id']

                if stop_at_id and int(tweet_id) <= int(stop_at_id):
                    page_has_stop_id = True
                    break

                created_raw = t.get('created_at', '')
                try:
                    created_dt = datetime.strptime(created_raw, '%Y-%m-%dT%H:%M:%S.%fZ').replace(tzinfo=timezone.utc)
                except ValueError:
                    try:
                        created_dt = datetime.strptime(created_raw, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
                    except ValueError:
                        created_dt = datetime.now(timezone.utc)

                if cutoff_dt and created_dt < cutoff_dt:
                    continue

                if newest_id is None or int(tweet_id) > int(newest_id):
                    newest_id = tweet_id

                all_tweets.append({
                    'id':              tweet_id,
                    'text':            t['text'],
                    'created_at':      created_dt.strftime('%Y-%m-%dT%H:%M:%SZ'),
                    'author_username': users.get(t.get('author_id', ''), 'unknown'),
                    'source_list':     list_id,
                })

            if page_has_stop_id:
                break

            pagination_token = data.get('meta', {}).get('next_token')
            if not pagination_token:
                break

            time.sleep(0.2)

        return all_tweets, newest_id

    except Exception as e:
        print(f"  ❌ Exception on list {list_id}: {e}")
        return [], None


# ── AI Classification ─────────────────────────────────────────────────────────

def load_anthropic_key():
    secrets_path = WORKSPACE / ".secrets" / "anthropic.env"
    if secrets_path.exists():
        for line in secrets_path.read_text().splitlines():
            if line.startswith("ANTHROPIC_API_KEY="):
                return line.split("=", 1)[1].strip()
    return None


AI_SYSTEM_PROMPT = """You are a crypto investment research analyst. Classify tweets and JUDGE THEIR QUALITY for a portfolio manager who wants actionable intelligence, not noise.

Return ONLY a JSON array, no other text, no markdown fences.

For each tweet return:
{
  "index": <same as input>,
  "topic": "Macro"|"Majors"|"DAT"|"Project"|"Insights"|"SKIP",
  "sub_topic": null | "Thesis" | "Data" | "Take",
  "tickers": "TICKER1,TICKER2" or null,
  "signal_strength": "Catalyst"|"Signal",
  "sentiment": "Bullish"|"Bearish"|"Neutral",
  "relevance_score": 1-5,
  "actionable": true|false,
  "catalyst_type": null | "launch" | "funding" | "governance" | "exploit" | "metric" | "partnership" | "airdrop" | "regulatory" | "upgrade",
  "narratives": ["Label1", "Label2"] or [],
  "summary": "THE KEY FACT. What happened, what number, what action. Max 160 chars.",
  "discovered_mappings": [{"name": "protocol_name_lowercase", "ticker": "TICKER"}]
}

── DISCOVERED MAPPINGS ──
If the tweet mentions a crypto project/protocol by name AND you know its ticker symbol, include it in discovered_mappings. Only include mappings you are confident about. This helps auto-build our project→ticker database. Examples: {"name": "ethena", "ticker": "ENA"}, {"name": "hyperliquid", "ticker": "HYPE"}. Skip if no clear project name is mentioned.

── TOPIC RULES ──
- Macro: ONLY if there is a SPECIFIC data point or event (rate decision, CPI print, bill vote, ETF ruling, executive order with crypto impact). General geopolitical commentary, war updates, political opinions = SKIP unless directly tied to a crypto market mechanism.
- Majors: BTC/ETH/SOL price action, ETF flows, or chain-level technical events ONLY. "BTC looks bullish" commentary = Insights, not Majors.
- DAT: Companies holding crypto on balance sheet (MicroStrategy/Strategy, Metaplanet, Marathon, etc). Treasury purchases, ATM offerings, NAV updates.
- Project: Named DeFi protocols, L1s, L2s, bridges, infra. Must reference a specific project.
- Insights: Analysis, theses, market structure observations. Use sub_topic:
  - "Thesis": Specific, falsifiable investment thesis or structural observation
  - "Data": On-chain or market data with specific numbers
  - "Take": Generic opinion, sentiment, vibes — lowest priority
- SKIP: No crypto relevance, self-promotion, greeting, or commentary so generic no PM would act on it.

── RELEVANCE SCORING ──
5 = Hard catalyst with data (funding round amount, TVL milestone, exploit size, rate decision)
4 = Strong signal: named project + concrete development (partnership, upgrade, governance passed)
3 = Useful context: meaningful analysis with specific claims, or market data worth tracking
2 = Weak: generic commentary about known trends, vague bullish/bearish takes
1 = Noise: greetings, self-promo, engagement bait, hype without substance

── ACTIONABLE FLAG ──
true = A PM could make a trade, update a model, or flag a risk based on this
false = Interesting but no immediate portfolio implication

── NARRATIVE TAGS (free-form) ──
Assign 1-3 narrative labels describing the macro theme or sector trend. Use short labels (1-3 words). Examples: RWA, AI Agents, Bitcoin Treasury, L2 Scaling, Stablecoin Regulation, Quantum Threat, Meme Rotation, Restaking, DePIN, Institutional Adoption, Agentic Finance, Yield Compression, BTC Dominance. Use whatever fits — not limited to these examples. If no clear narrative, return empty array.

── TICKER RULES (DYNAMIC DISCOVERY) ──
- Primary Goal: Identify the asset being discussed, regardless of whether a "$" prefix is used.
- Inference: If a project name is mentioned (e.g., "Ethena", "Hyperliquid", "Virtuals"), infer the correct ticker symbol (e.g., "ENA", "HYPE", "VIRTUALS").
- New Projects: If the tweet describes a new protocol, token launch, or a project you recognize as a crypto asset but don't have a ticker for, use the format: "[NEW_PROJECT: Project Name]".
- Strict Exclusion: NEVER tag common English words: MOVE, PUMP, NEAR, LINK, BASE, FLOW, HIGH, SAFE, KEY, RUN, ACE, AT, S, M, UP, DOWN, OVER, UNDER, FAST, BACK.
- Roster Reference (High Priority): BTC ETH SOL XRP LINK AVAX BNB ADA DOGE HYPE SUI AAVE UNI ONDO PENDLE MSTR BMNR ENA ARB OP ATOM DOT NEAR INJ SEI TIA PYTH JUP LDO EIGEN ETHFI MORPHO FRAX MKR CRV GMX DYDX WLFI TRUMP PEPE BONK WIF SHIB FARTCOIN PNUT POPCAT RENDER TAO

── SUMMARY RULES ──
- Lead with WHAT, not WHO (unless the who IS the news)
- Include the key number if one exists
- "Aave governance approved GHO mint cap increase to 100M" > "Aave has some governance news"
- If just opinion, summarize the CLAIM, not that someone has an opinion"""


def classify_tweets_ai(tweets_batch):
    api_key = load_anthropic_key()
    if not api_key:
        return [None] * len(tweets_batch)

    tweets_json = json.dumps([
        {"index": i, "text": t["text"], "author": t.get("author_username", "unknown")}
        for i, t in enumerate(tweets_batch)
    ], ensure_ascii=False)

    try:
        resp = requests.post(
            "https://api.anthropic.com/v1/messages",
            headers={
                "x-api-key":         api_key,
                "anthropic-version": "2023-06-01",
                "content-type":      "application/json",
            },
            json={
                "model":      "claude-haiku-4-5-20251001",
                "max_tokens": 3000,
                "system":     AI_SYSTEM_PROMPT,
                "messages":   [{"role": "user", "content": f"Classify these tweets:\n{tweets_json}"}]
            },
            timeout=45
        )

        if resp.status_code != 200:
            print(f"  ⚠️  AI failed: HTTP {resp.status_code} {resp.text[:100]}")
            return [None] * len(tweets_batch)

        content = resp.json()["content"][0]["text"].strip()
        content = re.sub(r'^```json\s*', '', content)
        content = re.sub(r'\s*```$', '', content)

        results  = json.loads(content)
        by_index = {r["index"]: r for r in results}
        return [by_index.get(i) for i in range(len(tweets_batch))]

    except Exception as e:
        print(f"  ⚠️  AI exception: {e}")
        return [None] * len(tweets_batch)


def classify_tweet_with_ai(tweet, ai_result):
    """Process AI result. Apply post-AI gates. Resolve tickers. Return dict or None."""
    if ai_result is None:
        return classify_tweet_fallback(tweet["text"])

    text  = tweet["text"]
    lower = text.lower()

    # AI said SKIP
    if ai_result.get("topic") == "SKIP":
        return None

    # Relevance gate
    relevance = ai_result.get("relevance_score", 1)
    if relevance < MIN_RELEVANCE:
        return None

    # ── Ticker resolution (hybrid: AI + keyword + project lookup) ──
    AMBIGUOUS_TICKERS = {
        'PUMP', 'MOVE', 'NEAR', 'LINK', 'BASE', 'FLOW', 'HIGH', 'SAFE',
        'KEY', 'RUN', 'ACE', 'FAST', 'BACK', 'OVER', 'UNDER', 'UP',
        'DOWN', 'HARD', 'CORE', 'BOND', 'PRIME', 'TRUST', 'ARCH',
        'MANA', 'SAND', 'GODS', 'MASK', 'BAND', 'FARM', 'YIELD',
        'SPELL', 'TIME', 'LAND', 'STAR', 'WING', 'BEAM', 'WELL',
    }

    watchlist_path = WORKSPACE / "tickers-watchlist.txt"
    if watchlist_path.exists():
        with open(watchlist_path) as f:
            watchlist = [l.strip() for l in f if l.strip() and not l.startswith('#')]
    else:
        watchlist = ['BTC', 'ETH', 'SOL', 'XRP', 'AVAX', 'LINK', 'MSTR', 'HYPE', 'USDT', 'USDC']

    # Regex-based ticker detection
    tickers = []
    for t in watchlist:
        has_dollar = bool(re.search(rf'(?<![A-Za-z])\${re.escape(t)}(?![A-Za-z])', text, re.IGNORECASE))
        if has_dollar:
            tickers.append(t)
        elif t.upper() in AMBIGUOUS_TICKERS:
            continue
        elif len(t) >= 4:
            if re.search(rf'(?<![A-Za-z]){re.escape(t.lower())}(?![A-Za-z])', lower):
                tickers.append(t)

    # AI tickers (filtered)
    ai_tickers = [
        t.strip().upper() for t in (ai_result.get("tickers") or "").split(",")
        if t.strip() and t.strip().upper() not in AMBIGUOUS_TICKERS
    ]
    watchlist_upper = [w.upper() for w in watchlist]
    all_tickers = list(dict.fromkeys(tickers + [t for t in ai_tickers if t in watchlist_upper]))

    # Project-name → ticker lookup (the new addition)
    summary = ai_result.get("summary", "")
    combined_text = f"{text} {summary}"
    all_tickers = resolve_tickers_from_text(combined_text, all_tickers)

    # ── Summary quality check ──
    DROP_SIGNALS = ['unrelated to crypto', 'no crypto', 'not crypto', 'spam', 'no market relevance']
    if any(signal in summary.lower() for signal in DROP_SIGNALS):
        return None

    GARBAGE_SIGNALS = ['unavailable', 'insufficient context', 'no visible text', 'cannot find', 'content unavailable']
    if len(summary) < 50 and any(signal in summary.lower() for signal in GARBAGE_SIGNALS):
        return None

    # ── Narratives from AI (free-form) ──
    narratives = ai_result.get("narratives", [])
    narrative_str = ','.join(narratives) if narratives else None

    title = ' '.join(text.split()[:7])

    return {
        'title':           title,
        'tickers':         ','.join(all_tickers) if all_tickers else None,
        'topic':           ai_result.get("topic", "Insights"),
        'sub_topic':       ai_result.get("sub_topic"),
        'signal_strength': ai_result.get("signal_strength", "Signal"),
        'sentiment':       ai_result.get("sentiment", "Neutral"),
        'summary':         summary,
        'relevance_score': relevance,
        'actionable':      1 if ai_result.get("actionable", False) else 0,
        'catalyst_type':   ai_result.get("catalyst_type"),
        'narrative_tag':   narrative_str,
    }


def classify_tweet_fallback(text):
    """Keyword-only fallback when AI unavailable."""
    lower = text.lower()

    watchlist_path = WORKSPACE / "tickers-watchlist.txt"
    if watchlist_path.exists():
        with open(watchlist_path) as f:
            watchlist = [l.strip() for l in f if l.strip() and not l.startswith('#')]
    else:
        watchlist = ['BTC', 'ETH', 'SOL', 'XRP', 'AVAX', 'LINK', 'MSTR', 'HYPE', 'USDT', 'USDC']

    tickers = []
    for t in watchlist:
        has_dollar = re.search(rf'(?<![A-Za-z])\${re.escape(t)}(?![A-Za-z])', text, re.IGNORECASE)
        if has_dollar:
            tickers.append(t)
        elif len(t) >= 4:
            if re.search(rf'(?<![A-Za-z]){re.escape(t.lower())}(?![A-Za-z])', lower):
                tickers.append(t)

    # Also run project-ticker lookup
    tickers = resolve_tickers_from_text(text, tickers)

    dat_kw = ['mstr', 'microstrategy', 'saylor', 'metaplanet', 'bitcoin treasury', 'eth treasury']
    if any(k in lower for k in dat_kw):
        topic = "DAT"
    elif any(k in lower for k in ['fed ', 'fomc', 'cpi', 'rate cut', 'rate hike', 'sec ', 'cftc', 'etf']):
        topic = "Macro"
    elif any(k in lower for k in ['launched', 'mainnet', 'airdrop', 'partnership', 'governance', 'exploit', 'hack']):
        topic = "Project"
    elif tickers:
        topic = "Majors"
    else:
        topic = "Insights"

    catalyst_words = ['announced', 'breaking', 'launched', 'partnership', 'acquired', 'filed', 'exploit', 'hack']
    signal = "Catalyst" if any(k in lower for k in catalyst_words) else "Signal"

    if any(k in lower for k in ['bullish', 'pump', 'breakout', 'surge']):
        sentiment = "Bullish"
    elif any(k in lower for k in ['bearish', 'dump', 'crash', 'exploit', 'hack']):
        sentiment = "Bearish"
    else:
        sentiment = "Neutral"

    t = re.sub(r'^RT @\w+:\s*', '', text)
    t = re.sub(r'https?://t\.co/\S+', '', t)
    t = re.sub(r'\s+', ' ', t).strip()
    summary = t[:160].rsplit(' ', 1)[0].rstrip('.,;:-') + ('…' if len(t) > 160 else '')

    return {
        'title':           ' '.join(text.split()[:7]),
        'tickers':         ','.join(tickers) if tickers else None,
        'topic':           topic,
        'sub_topic':       None,
        'signal_strength': signal,
        'sentiment':       sentiment,
        'summary':         summary,
        'relevance_score': 3,
        'actionable':      0,
        'catalyst_type':   None,
        'narrative_tag':   None,
    }


# ── AI Deduplication ──────────────────────────────────────────────────────────

def deduplicate_with_ai(conn):
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)).strftime('%Y-%m-%dT%H:%M:%SZ')

    rows = conn.execute("""
        SELECT id, topic, tickers, summary, relevance_score
        FROM news WHERE date_created > ?
        ORDER BY relevance_score DESC, created_at DESC LIMIT 50
    """, (cutoff,)).fetchall()

    if len(rows) <= 5:
        return len(rows)

    lines = []
    for i, (db_id, topic, tickers, summary, rel) in enumerate(rows):
        if summary:
            lines.append(f"[{i}] (rel={rel}) {topic}: {summary[:120]}")

    content = "\n".join(lines[:30])

    prompt = f"""Review these {len(lines)} news items. Find duplicates covering the SAME story/event.
Prefer keeping the one with higher relevance score.
Output ONLY valid JSON:
{{"duplicates": [[0, 2], [5, 8, 12], ...]}}

Items:
{content}"""

    api_key = load_anthropic_key()
    if not api_key:
        return len(rows)

    try:
        resp = requests.post(
            "https://api.anthropic.com/v1/messages",
            headers={
                "x-api-key": api_key,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json",
            },
            json={
                "model": "claude-haiku-4-5-20251001",
                "max_tokens": 300,
                "messages": [{"role": "user", "content": prompt}]
            },
            timeout=30
        )

        if resp.status_code != 200:
            return len(rows)

        raw = resp.json()["content"][0]["text"].strip()
        match = re.search(r'\{.*\}', raw, re.DOTALL)
        if not match:
            return len(rows)

        result = json.loads(match.group())
        dup_groups = result.get("duplicates", [])
        ids_to_delete = []
        for group in dup_groups:
            if len(group) > 1:
                ids_to_delete.extend([rows[i][0] for i in group[1:] if i < len(rows)])

        if ids_to_delete:
            placeholders = ",".join("?" * len(ids_to_delete))
            conn.execute(f"DELETE FROM news WHERE id IN ({placeholders})", ids_to_delete)
            conn.commit()

        return len(rows) - len(ids_to_delete)

    except Exception as e:
        print(f"  ⚠️  Dedup error: {e}")
        return len(rows)


# ── Story fingerprinting & trending ──────────────────────────────────────────

def extract_story_fingerprint(text):
    t = re.sub(r'https?://\S+', '', text)
    t = re.sub(r'@\w+', '', t)
    t = re.sub(r'[^a-zA-Z0-9\s]', ' ', t)
    words = t.lower().split()
    stopwords = {
        'the', 'a', 'an', 'is', 'it', 'in', 'of', 'to', 'and', 'or',
        'for', 'on', 'at', 'by', 'this', 'that', 'with', 'from', 'are',
        'was', 'be', 'as', 'has', 'have', 'had', 'but', 'not', 'its',
        'will', 'can', 'my', 'we', 'our', 'they', 'just', 'so', 'up',
        'new', 'now', 'get', 'all', 'more', 'out', 'than', 'into', 'rt',
    }
    meaningful = [w for w in words if w not in stopwords and len(w) > 3]
    return frozenset(meaningful[:6])


def mark_trending(conn, new_tweets_by_id):
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)).strftime('%Y-%m-%dT%H:%M:%SZ')
    rows = conn.execute("""
        SELECT id, original_text, source_link FROM news
        WHERE date_created > ? AND source_link LIKE '%twitter.com%'
    """, (cutoff,)).fetchall()

    fingerprint_map = defaultdict(list)
    for row_id, orig_text, src_link in rows:
        if not orig_text:
            continue
        fp = extract_story_fingerprint(orig_text)
        fingerprint_map[fp].append((row_id, src_link))

    for fp, entries in fingerprint_map.items():
        accounts = set()
        for _, link in entries:
            m = re.search(r'twitter\.com/([^/]+)/status', link)
            if m:
                accounts.add(m.group(1).lower())
        if len(accounts) >= 2:
            ids = [e[0] for e in entries]
            conn.executemany("UPDATE news SET trending = 1 WHERE id = ?", [(i,) for i in ids])

    conn.commit()


# ── DB storage ────────────────────────────────────────────────────────────────

def tweet_url(tweet):
    return f"https://twitter.com/{tweet['author_username']}/status/{tweet['id']}"

def already_stored(conn, tweet_id):
    row = conn.execute("SELECT 1 FROM news WHERE source_link LIKE ?", (f'%/status/{tweet_id}',)).fetchone()
    return row is not None

def store_in_archive(conn, tweet):
    try:
        conn.execute("""
            INSERT INTO news_archive (content, source_type, source_url, date_created, source_list, author_username)
            VALUES (?, 'tweet', ?, ?, ?, ?)
        """, (tweet['text'], tweet_url(tweet), tweet['created_at'], tweet.get('source_list'), tweet.get('author_username')))
        conn.commit()
    except sqlite3.IntegrityError:
        pass

# ── IMPACT MATRIX (Skeptic Loop) ─────────────────────────────────────────────
NOISE_PATTERNS = [
    r'etf', r'listing', r'partnership', r'tvl.*surged',
    r'government shutdown', r'tariffs', r'cpi print'
]
ALPHA_PATTERNS = [
    r'exploit', r'hack', r'vulnerability', r'drain',
    r'devs leaving', r'founder selling', r'governance war',
    r'quantum', r'dilution', r'stablecoin regulation', r'lawsuit'
]
WATCH_PATTERNS = [
    r'futures launch', r'mainnet', r'upgrade', r'institutional entry'
]

def evaluate_signal_priority(text, relevance):
    """Skeptic Loop: Determine if this is a structural shift or noise."""
    import re
    text_lower = text.lower()
    for pat in ALPHA_PATTERNS:
        if re.search(pat, text_lower):
            return "HIGH"
    for pat in WATCH_PATTERNS:
        if re.search(pat, text_lower):
            return "MEDIUM"
    for pat in NOISE_PATTERNS:
        if re.search(pat, text_lower):
            return "LOW"
    return "MEDIUM" if relevance >= 4 else "LOW"

def emit_to_orchestrator(asset_id, event_type, priority, payload):
    """Emit event to the Orchestrator via the unified DB helper."""
    try:
        emit_event(
            asset_id=asset_id,
            event_type=event_type,
            priority=priority,
            payload=payload
        )
        return True
    except Exception as e:
        print(f" ⚠️ Event injection failed: {e}")
        return False

def emit_to_orchestrator(asset_id, event_type, priority, payload):
    """Emit event to the Orchestrator via the unified DB helper."""
    try:
        from sources.db.db import emit_event
        emit_event(
            asset_id=asset_id,
            event_type=event_type,
            priority=priority,
            payload=payload
        )
        return True
    except Exception as e:
        print(f" ⚠️ Event injection failed: {e}")
        return False

def store_in_news(conn, tweet, classification):
    if already_stored(conn, tweet['id']):
        return False
    try:
        conn.execute("""
            INSERT INTO news
                (title, tickers, topic, signal_strength, sentiment,
                 summary, original_text, date_created, source_link,
                 narrative_tag, source_list,
                 relevance_score, actionable, sub_topic, catalyst_type)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            classification['title'],
            classification['tickers'],
            classification['topic'],
            classification['signal_strength'],
            classification['sentiment'],
            classification['summary'],
            tweet['text'],
            tweet['created_at'],
            tweet_url(tweet),
            classification.get('narrative_tag'),
            tweet.get('source_list'),
            classification.get('relevance_score', 0),
            classification.get('actionable', 0),
            classification.get('sub_topic'),
            classification.get('catalyst_type'),
        ))
        conn.commit()
        
        # EMIT TO ORCHESTRATOR
        if classification.get('tickers'):
            tickers = classification['tickers'].split(',')
            text = tweet.get('text', '')
            relevance = classification.get('relevance_score', 0)
            priority = evaluate_signal_priority(text, relevance)
            if priority != "LOW":
                for ticker in tickers:
                    emit_to_orchestrator(
                        asset_id=ticker.strip().lower(),
                        event_type="twitter_spike",
                        priority=priority,
                        payload={
                            "summary": classification.get('summary', ''),
                            "ticker": ticker.strip().upper(),
                            "catalyst_type": classification.get('catalyst_type'),
                            "narrative": classification.get('narrative_tag'),
                            "link": tweet_url(tweet)
                        }
                    )
        
        return True
    except sqlite3.IntegrityError:
        return False


# ── Formatter ─────────────────────────────────────────────────────────────────

def generate_formatted_update(conn):
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)).strftime('%Y-%m-%dT%H:%M:%SZ')

    rows = conn.execute("""
        SELECT tickers, topic, summary, source_link, narrative_tag,
               trending, relevance_score, actionable, sub_topic, catalyst_type,
               signal_strength
        FROM news
        WHERE source_link LIKE '%twitter.com%'
          AND date_created > ?
          AND relevance_score >= ?
        ORDER BY relevance_score DESC, date_created DESC
    """, (cutoff, MIN_RELEVANCE)).fetchall()

    if not rows:
        return ""

    seen_links = set()
    deduped = []
    for row in rows:
        if row[3] not in seen_links:
            seen_links.add(row[3])
            deduped.append(row)

    # Catalysts section (cross-topic, high quality)
    catalysts = []
    catalyst_links = set()
    for row in deduped:
        tickers, topic, summary, link, narr, trending, rel, actionable, sub_topic, cat_type, signal = row
        if rel >= 4 and (actionable or signal == "Catalyst"):
            catalysts.append(row)
            catalyst_links.add(link)

    # Per-topic sections
    topic_order   = ['Project', 'DAT', 'Majors', 'Macro', 'Insights']
    topic_headers = {
        'Project':  '📊 *PROJECTS*',
        'DAT':      '🏛 *DATs*',
        'Majors':   '₿ *MAJORS*',
        'Macro':    '🌍 *MACRO*',
        'Insights': '💡 *INSIGHTS*',
    }

    by_topic = {t: [] for t in topic_order}
    for row in deduped:
        link = row[3]
        if link in catalyst_links:
            continue
        topic = row[1] if row[1] in by_topic else 'Insights'
        if len(by_topic[topic]) < MAX_PER_TOPIC.get(topic, 5):
            by_topic[topic].append(row)

    lines = [f"*Twitter — Last {WINDOW_HOURS}h*\n"]

    if catalysts:
        lines.append("🔺 *CATALYSTS*")
        for row in catalysts[:8]:
            line = _format_item(row)
            if line:
                lines.append(line)
        lines.append("")

    for topic in topic_order:
        items = by_topic[topic]
        if not items:
            continue

        if topic == 'Insights':
            thesis = [r for r in items if r[8] == 'Thesis']
            data   = [r for r in items if r[8] == 'Data']
            good   = (thesis + data)[:MAX_PER_TOPIC['Insights']]
            if good:
                lines.append(topic_headers[topic])
                for r in good:
                    pfx = "📐" if r[8] == 'Thesis' else "📈"
                    line = _format_item(r, prefix=pfx)
                    if line:
                        lines.append(line)
                lines.append("")
            continue

        lines.append(topic_headers[topic])
        for row in items:
            line = _format_item(row)
            if line:
                lines.append(line)
        lines.append("")

    return '\n'.join(lines).strip()


def _format_item(row, prefix=None):
    tickers, topic, summary, link, narr, trending, rel, actionable, sub_topic, cat_type, signal = row

    clean = re.sub(r'https?://\S+', '', summary or '').strip()
    clean = re.sub(r'\s+', ' ', clean)
    if len(clean) > 200:
        clean = clean[:197].rsplit(' ', 1)[0] + '…'
    if not clean:
        return None

    ticker_list = [t.strip() for t in tickers.split(',') if t.strip()] if tickers else []
    label = ticker_list[0].upper() if ticker_list else None

    narr_str = f" `#{narr.split(',')[0]}`" if narr else ""
    cat_badge = f" [{cat_type}]" if cat_type else ""
    trend = " 🔥" if trending else ""

    if prefix:
        if label:
            return f"{prefix} *{label}:* {clean}{cat_badge}{narr_str}{trend} — [src]({link})"
        return f"{prefix} {clean}{cat_badge}{narr_str}{trend} — [src]({link})"

    if label:
        return f"*{label}:* {clean}{cat_badge}{narr_str}{trend} — [src]({link})"
    return f"{clean}{cat_badge}{narr_str}{trend} — [src]({link})"


# ── Main ──────────────────────────────────────────────────────────────────────

def monitor_twitter():
    bearer_token = load_credentials()
    list_urls    = load_lists()
    since_ids    = load_since_ids()

    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}] Twitter monitoring v2 (last {WINDOW_HOURS}h)")
    print(f"Fetching {len(list_urls)} lists | since_id: {'ON' if since_ids else 'OFF (first run)'}")
    print(f"Pre-filter: lightweight | Quality gate: AI relevance >= {MIN_RELEVANCE}\n")

    conn = sqlite3.connect(DB_PATH)

    seen_ids           = set()
    total_tweets       = 0
    stored_tweets      = 0
    prefilter_dropped  = 0
    ai_dropped         = 0
    tweets_to_classify = []
    new_since_ids      = dict(since_ids)

    for url in list_urls:
        list_id    = extract_list_id(url)
        is_curated = list_id == CURATED_LIST_ID
        since_id   = since_ids.get(list_id)
        print(f"List {list_id}{' ★' if is_curated else ''} {'(incr)' if since_id else '(full)'}...")

        tweets, newest_id = fetch_list_tweets(list_id, bearer_token, known_since_id=since_id)
        print(f"  {len(tweets)} new tweets")

        save_tweets_to_db(tweets, list_id)
        if newest_id:
            new_since_ids[list_id] = newest_id

        for tweet in tweets:
            if tweet['id'] in seen_ids:
                continue
            seen_ids.add(tweet['id'])
            total_tweets += 1

            store_in_archive(conn, tweet)

            if not passes_prefilter(tweet):
                prefilter_dropped += 1
                continue

            tweets_to_classify.append(tweet)

        time.sleep(1)

    # ── AI batch classification ──
    BATCH_SIZE = 15
    ai_has_key = load_anthropic_key() is not None

    if ai_has_key:
        print(f"\nAI classifying {len(tweets_to_classify)} tweets (batches of {BATCH_SIZE})...")
    else:
        print(f"\nNo Anthropic key — keyword fallback for {len(tweets_to_classify)} tweets")

    for i in range(0, len(tweets_to_classify), BATCH_SIZE):
        batch = tweets_to_classify[i:i + BATCH_SIZE]

        if ai_has_key:
            ai_results = classify_tweets_ai(batch)
            # Auto-learn project→ticker mappings from AI output
            learn_ticker_mappings(ai_results, batch)
        else:
            ai_results = [None] * len(batch)

        for tweet, ai_result in zip(batch, ai_results):
            classification = classify_tweet_with_ai(tweet, ai_result)
            if classification is None:
                ai_dropped += 1
                continue

            if store_in_news(conn, tweet, classification):
                stored_tweets += 1
                rel = classification.get('relevance_score', 0)
                act = "⚡" if classification.get('actionable') else ""
                print(f"  ✅ [{classification['topic']}|r={rel}{act}] @{tweet['author_username']}: {classification['summary'][:80]}")

    save_since_ids(new_since_ids)
    mark_trending(conn, seen_ids)

    # ── AI dedupe ──
    if ai_has_key and stored_tweets > 3:
        print("\n🧹 Running AI dedupe...")
        cleaned = deduplicate_with_ai(conn)
        if cleaned < stored_tweets:
            print(f"   Dedupe: {stored_tweets} → {cleaned} items")
            stored_tweets = cleaned

    update = generate_formatted_update(conn)
    conn.close()

    print(f"\n[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}] Done:")
    print(f"  {len(list_urls)} lists fetched")
    print(f"  {total_tweets} unique tweets seen")
    print(f"  {prefilter_dropped} dropped by pre-filter")
    print(f"  {ai_dropped} dropped by AI (relevance < {MIN_RELEVANCE} or SKIP)")
    print(f"  {stored_tweets} stored")

    if stored_tweets > 0:
        print("\n" + "=" * 80)
        print(update)
        print("=" * 80)

        # Send update directly via Telegram API to avoid formatter.py argument issues
        import requests as _requests
        bot_token = os.environ.get("TELEGRAM_BOT_TOKEN")
        chat_id = os.environ.get("TELEGRAM_CHAT_ID")
        if bot_token and chat_id and update:
            try:
                _requests.post(
                    f"https://api.telegram.org/bot{bot_token}/sendMessage",
                    json={"chat_id": chat_id, "text": update, "parse_mode": "Markdown"},
                    timeout=10
                )
                print("✅ Update sent to Telegram")
            except Exception as e:
                print(f"❌ Telegram send failed: {e}")



if __name__ == "__main__":
    try:
        if len(sys.argv) > 1 and sys.argv[1] == '--format-only':
            conn = sqlite3.connect(DB_PATH)
            print(generate_formatted_update(conn))
            conn.close()
        else:
            monitor_twitter()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        sys.exit(1)
