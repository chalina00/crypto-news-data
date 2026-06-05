# Crypto News Pipeline — Clean Data Export

**crypto-news.db** — 14,243 classified tweets with asset tickers assigned.
- Filtered from 231k raw tweets (6.1% pass rate)
- Date range: Jan 22 – Jun 5, 2026
- Topics: Insights, Project, Majors, Macro, DAT
- Fields: title, tickers, topic, sentiment, summary, narrative_tag, relevance_score, actionable, source_link

**twitter_monitor.py** — the scraper that populates the DB.
- Fetches from Torte API, classifies via LLM, writes to news table
- Needs: `.twitter-credentials.json`, `project-tickers.json`, `learned-tickers.json`, Telegram API key

## Quick start
```sql
-- Most-mentioned assets
SELECT tickers, COUNT(*) as mentions
FROM news GROUP BY tickers ORDER BY mentions DESC LIMIT 20;

-- Signals by topic
SELECT topic, COUNT(*) FROM news GROUP BY topic;
```
