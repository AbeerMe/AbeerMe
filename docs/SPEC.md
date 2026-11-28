# NewsWave — Specification (authoritative)

Source: project owner's brief, 2026-11-28. Section numbers below are referenced by docs/PLAN.md.
All values here are binding defaults; every numeric parameter must be configurable.

## Goal
Autonomous PAPER-TRADING system, starting equity $6,000, runs six months. Trades short-term momentum
caused by material company news.

Core philosophy: NEWS -> VOLUME -> MOMENTUM -> FIRST 9 EMA PULLBACK -> BREAKOUT -> ENTRY.
Do not try to beat Bloomberg to the headline; enter AFTER the news causes an observable market reaction.
The AI does NOT decide entries, stops, sizing, or exits. The AI has one job: CLASSIFY THE NEWS.
All trading logic is deterministic Python.

## 1. Technology
- Python 3.12+
- Alpaca: Paper Trading API; Real-Time News WebSocket; IEX real-time stock WebSocket; historical IEX data where available.
- AI: Claude Sonnet 5.5 (`claude-sonnet-5-5`), medium effort; one classification call per unique news event; no web searches, no tool calls, no extended research.
- Storage: SQLite initially; DB layer designed so PostgreSQL can replace it.
- Runtime: long-running daemon; reconnect automatically; survive crashes/restarts; persist all positions and state.
- No OpenBB dependency.

## 2. Secrets / Auth
Never hard-code credentials. Env vars: ALPACA_API_KEY, ALPACA_SECRET_KEY, ANTHROPIC_API_KEY, ALPACA_PAPER=true.
Do NOT scrape, extract, print, commit, or log Claude/Anthropic auth tokens (or any secret).
Provide .env.example and .gitignore; .env must never enter git.

## 3. Starting account
starting_equity = $6,000. PAPER ONLY. There must be absolutely no code path capable of switching to live
trading accidentally. Require TRADING_MODE=PAPER. Refuse to boot if a live Alpaca endpoint is supplied.

## 4. News ingestion
Connect continuously to wss://stream.data.alpaca.markets/v1beta1/news, subscribe news: ["*"].
Save per story: article_id, received_at, created_at, updated_at, headline, summary, content, symbols, source, url.
Deduplicate by Alpaca article ID. Also ticker-level duplicate protection (Benzinga publishes several updates
about one event): if essentially the same catalyst appears repeatedly, do not create a new setup each time.
Default duplicate/catalyst cooldown: 60 minutes.

## 5. Claude's only job
Input: ticker, headline, summary, optionally truncated article content. No charts, no sizing, no entries,
no research, no essays. Extremely blunt assessment of IMMEDIATE market impact.

SYSTEM PROMPT (use verbatim):
```
You classify breaking stock-market news for a short-term momentum system.

Determine the likely immediate directional implication of THIS NEWS,
not the long-term quality of the company.

Return BULLISH, NEUTRAL, or BEARISH.

Be conservative.

If the news is ambiguous, routine, promotional, already expected,
non-material, or you cannot clearly determine the direction:
NEUTRAL.

Do not invent information.
Do not research anything.
Do not predict price targets.
Do not explain extensively.

Examples of potentially bullish catalysts:
earnings beat
guidance raise
major contract
FDA approval
material acquisition premium
major strategic transaction
unexpectedly strong operating results

Examples of potentially bearish catalysts:
earnings miss
guidance cut
dilution/offering
regulatory failure
material lawsuit/adverse ruling
unexpected executive departure
major contract loss

Routine corporate announcements should normally be NEUTRAL.

Judge the likely immediate 0-60 minute reaction.

OUTPUT JSON ONLY.
```
OUTPUT SCHEMA:
```
{"direction": "BULLISH | NEUTRAL | BEARISH", "confidence": 0.00-1.00, "material": true|false,
 "catalyst": "short category", "reason": "maximum 12 words"}
```

## 6. AI gating
LONG candidate: direction == BULLISH AND material == true AND confidence >= 0.75. Anything else: do nothing.
NEUTRAL: nothing. BEARISH: nothing initially. Optional ALLOW_SHORTS=false. If true: BEARISH + material +
confidence >= 0.75 can create a SHORT candidate only if Alpaca reports asset tradable AND shortable AND
borrow status permits (easy_to_borrow). Otherwise nothing.

## 7. Symbol management
Free Alpaca feed: max 30 simultaneous stock subscriptions. Dynamic subscriptions. Reserve SPY, QQQ.
Remaining 28 slots event-driven: on qualifying news 1) subscribe 2) collect live IEX trades/quotes/bars
3) keep armed while setup active 4) unsubscribe after setup expires / trade closes 5) reuse slot.
LRU/event-priority manager. When full, priority: open positions > armed setups > newest high-confidence catalysts.

## 8. Universe filter
US equity only, tradable == true, price >= $3, price <= $500. Avoid OTC, obviously illiquid, halted.
Require reasonable liquidity. Store the exact reason whenever a ticker is rejected.

## 9. News freshness
Measure received_at - created_at, record latency. NEWS_MAX_AGE_SECONDS = 120. Older -> NO TRADE (still record).

## 10. News does not cause an instant buy
BULLISH NEWS != BUY. Bullish news only ARMS the ticker. The market must confirm.

## 11. Volume confirmation
Use IEX data consistently. Compare IEX volume only against historical IEX baselines (never SIP).
RVOL_MIN = 2.0: post-news 5-minute volume >= 2x normal IEX volume for that symbol/time-of-day.
MIN_IMPULSE_PCT = 1.5%. Bullish candidate must show price appreciation >= 1.5% AND RVOL >= 2.0 before
looking for a pullback. Configurable.

## 12. Chart
Primary timeframe 5-minute. Indicators: EMA 9, ATR 14. Optional logging: EMA 20, VWAP — must NOT gate trades in v1.

## 13. Setup (LONG)
A bullish qualifying news; B upward impulse; C volume confirms; D wait for FIRST meaningful pullback toward
9 EMA; E pullback must not destroy the impulse; F define pullback_high / pullback_low; G ENTRY: buy when price
breaks above pullback_high after the 9 EMA pullback. Not buying merely because price touched the EMA.

## 14. Pullback rules
Pullback begins after confirmed impulse; length 1-4 completed 5-minute bars; price must approach/touch EMA9
with tolerance EMA_TOUCH_TOLERANCE_ATR = 0.20. Reject if: price collapses significantly through EMA9; volume
disappears completely; price loses the entire news impulse; setup takes too long; new contradictory news.
SETUP_EXPIRATION_MINUTES = 45.

## 15. Entry
LONG trigger: current price > pullback_high + ATR * BREAKOUT_BUFFER_ATR (0.05). Appropriate Alpaca order.
Log signal timestamp, order timestamp, ack timestamp, fill timestamp (latency measurement).

## 16. Initial stop
technical_stop = pullback_low. MIN_STOP_ATR = 0.75 -> minimum stop distance ATR*0.75. Final stop distance
respects both structure and minimum ATR distance (i.e. the wider of the two). Never widen stop after entry.

## 17. Position size
Deterministic. RISK_PER_TRADE_PCT = 1.0% (~$60 on $6,000). shares = risk_dollars / abs(entry - stop),
rounded down safely (whole shares). MAX_POSITION_PCT = 35%. Never exceed available buying power.

## 18. Daily risk
MAX_DAILY_LOSS_PCT = 10% hard kill switch (catastrophe ceiling, not a target). MAX_CONCURRENT_POSITIONS = 3.
MAX_CONCURRENT_RISK_PCT = 3%. If daily realized + unrealized loss reaches 10%: cancel entries, cancel
outstanding opening orders, close open positions, disable trading until next session. Nothing overrides automatically.

## 19. Profit management
At +1R take 50% off. Remainder: ATR trailing exit. trail = highest_price_since_entry - ATR * ATR_TRAIL_MULTIPLIER (2.0).
Exit remainder when a completed 5-minute candle CLOSES below trail. No exit on one-tick dips.

## 20. Failed momentum exit
Immediately exit if: hard stop reached; material opposite-direction news; symbol non-tradable; position state
corrupted. Optional time stop: if trade cannot produce +0.5R within 60 minutes, close (configurable).

## 21. End of day
Intraday only, no overnight. No new positions after 15:30 ET. Close all before market close.
Exit reasons: STOP, TRAIL, PARTIAL_PROFIT, TIME_STOP, EOD, RISK_KILL, OPPOSITE_NEWS.

## 22. Shorts
Architecture built, default OFF (ALLOW_SHORTS=false). When on: BEARISH catalyst + volume confirmation +
downward impulse + first rally back toward EMA9 + break below pullback low = SHORT candidate. Only submit if
Alpaca reports shortable and acceptable borrow. Mirror long strategy. Never assume shortability.

## 23. Paper account
Alpaca PAPER only. Initial simulated equity $6,000. Record account equity after every event/order/fill. Produce equity curve.

## 24. Database
Tables: news_events, ai_classifications, symbols, market_events, setups, orders, fills, positions, trades,
daily_stats, system_events. Every rejected trade needs a reason. Reasons: AI_NEUTRAL, AI_LOW_CONFIDENCE,
NEWS_TOO_OLD, NO_VOLUME, NO_MOMENTUM, NO_PULLBACK, SETUP_EXPIRED, ILLIQUID, RISK_LIMIT, DUPLICATE_NEWS,
NO_MARKET_DATA, SHORT_UNAVAILABLE.

## 25. Log the funnel
Save EVERY stage of the decision process (stories -> bullish -> material -> volume -> momentum -> EMA pullback
-> entries -> results), not only completed trades.

## 26. Dashboard
Local web dashboard: account equity, daily P&L, total P&L, open positions; news today (Bullish/Neutral/Bearish);
armed symbols; current setup stage (NEWS, WAITING_FOR_VOLUME, WAITING_FOR_IMPULSE, WAITING_FOR_PULLBACK,
WAITING_FOR_BREAKOUT, IN_POSITION); recent trades; win rate, avg win, avg loss, profit factor, expectancy,
max drawdown, Sharpe, number of trades.

## 27. Live event view
Watch the bot think, persisted timeline, e.g.:
```
14:03:01 NVDA news received
14:03:02 Claude: BULLISH 0.92 - guidance raise
14:03:02 NVDA subscribed
14:08:00 RVOL 3.4
14:08:00 price impulse +3.1%
14:13:00 waiting for 9 EMA
14:18:00 9 EMA pullback confirmed
14:18:23 breakout triggered
14:18:24 BUY 17 NVDA @ ...
14:31:00 +1R -> sold 50%
14:46:00 trail raised
15:02:00 5m close below ATR trail
15:02:01 position closed
```

## 28. Six-month experiment
6 calendar months. No optimizing on individual losers. Bug fixes allowed. Any strategy parameter change must:
1) be timestamped 2) create a new strategy version (newswave_v1.0 -> newswave_v1.1) 3) preserve old results separately.

## 29. Monthly report
Auto-generated monthly: starting/ending equity, return, trades, wins, losses, win rate, avg winner, avg loser,
profit factor, expectancy, Sharpe, max drawdown. Breakdowns by catalyst type, confidence bucket, ticker,
market cap if available, time of day, RVOL, initial move %, ATR, entry latency. Answer: Did BULLISH news
outperform NEUTRAL? Did RVOL>=2 outperform lower RVOL? Did first EMA9 pullbacks work? How much did latency
matter? Were biggest profits concentrated in specific catalyst types?

## 30. Shadow signals
Record setups that WOULD have traded under different filters (neutral news, bearish news, RVOL 1.5-2.0,
second EMA9 pullbacks, short signals). Never execute. Track hypothetical outcomes separately.

## 31. Reliability
WebSocket reconnects, heartbeats, exponential backoff, rate-limit handling, duplicate prevention, order
reconciliation, position reconciliation, crash recovery, structured logging. On startup: fetch Alpaca
positions + open orders, compare with DB, repair safely. Never assume an order failed merely because a response timed out.

## 32. Testing
Unit tests: classification parser, dedup, volume calc, EMA, ATR, pullback detection, breakout detection,
position sizing, daily loss kill switch, trailing stop, short eligibility, subscription manager.
Integration tests with mocked Alpaca streams. Replay tests: historical news + bars streamed through the exact same engine.

## 33. Safety rule
Claude must NEVER have access to Alpaca order submission. Physically separate NewsClassifier from ExecutionEngine.
Flow: Alpaca News -> NewsClassifier -> structured JSON -> StrategyEngine -> RiskEngine -> ExecutionEngine -> Alpaca Paper.
The LLM cannot bypass RiskEngine.

## 34. Build order
1 skeleton+config+db; 2 news stream; 3 classifier; 4 dynamic IEX subscriptions; 5 bar builder+EMA9+ATR+RVOL;
6 setup state machine; 7 risk engine; 8 paper execution; 9 dashboard; 10 replay + failure tests;
11 observation-only mode for several sessions; 12 enable $6,000 paper trading.
DO NOT enable paper execution until automated tests pass.
