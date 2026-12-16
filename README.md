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

## Limitations
This is an initial build. It does not guarantee advance detection of pumps, detect coordinated manipulation, or execute trades. Keep API tokens private.
