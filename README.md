# PumpRadar

Android MVP for monitoring Binance Spot USDT markets and flagging unusual momentum for manual review.

## Build
Push to `main` or run **Actions → Android APK → Run workflow**. Download the `PumpRadar-debug` artifact from a successful workflow run.

## Current MVP
- Public Binance Spot market data only; no exchange login or trading permissions.
- Candidate ranking uses public 24h ticker data and short-term price/volume changes.
- For active candidates, a separate public Binance Spot `aggTrade` stream estimates aggressive buyer/seller quote flow; it is not a guarantee of future direction.
- Stale candidates are marked as weakening and removed after a short grace period; weakening signals do not trigger Telegram alerts.
- Telegram alerts are optional and configured inside the app.
- Signals are informational, can be false positives, and are not trading advice.

## Telegram
Create a bot with BotFather, obtain your bot token, then send a message to the bot and obtain your chat ID. Enter both in the app. Do not share the token publicly.

## Limitations
- The real-time trade-flow stream is subscribed only for the current shortlist to keep connections and traffic bounded.
- Public RSS/news and social-source correlation are not included in this build yet; they are a separate next stage.
This build is experimental. It does not guarantee advance detection of pumps, detect coordinated manipulation, or execute trades. Keep API tokens private.

Build target: version 1.2.0 (debug APK).
