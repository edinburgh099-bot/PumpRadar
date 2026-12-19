# PumpRadar

Android MVP for monitoring Binance Spot USDT markets and flagging unusual momentum for manual review.

## Build
Push to `main` or run **Actions → Android APK → Run workflow**. Download the `PumpRadar-debug` artifact from a successful workflow run.

## Current MVP
- Public Binance Spot market data only; no exchange login or trading permissions.
- Candidate ranking uses 24h change, quote volume and trade count as a preliminary screening heuristic.
- Telegram alerts are optional and configured inside the app.
- Signals are informational, can be false positives, and are not trading advice.

## Telegram
Create a bot with BotFather, obtain your bot token, then send a message to the bot and obtain your chat ID. Enter both in the app. Do not share the token publicly.

## Market intelligence (1.1.0)
- Buyer/seller aggressor flow from up to 300 recent public Binance Spot aggregate trades per candidate.
- Public news headlines from CoinDesk and Cointelegraph RSS, refreshed about every five minutes.
- News matches are checked against the asset ticker; keyword sentiment is a rough indicator, not an AI fact-check.
- Candidate flow/news panels refresh about every 90 seconds for up to eight current candidates.

## Limitations
This is an initial build. It does not guarantee advance detection of pumps, detect coordinated manipulation, or execute trades. Keep API tokens private.
