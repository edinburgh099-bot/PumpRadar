from pathlib import Path

root = Path("/tmp/pumpradar-src/PumpRadar")
main = root / "app/src/main/java/com/pumpradar/MainActivity.kt"
s = main.read_text()

def replace_once(old: str, new: str, label: str):
    global s
    count = s.count(old)
    if count != 1:
        raise SystemExit(f"Expected exactly one match for {label}, found {count}")
    s = s.replace(old, new, 1)

replace_once(
"""                val volumeMultiplier = volumeSnapshot?.volumeMultiplier ?: 0.0
""",
"""                val volumeMultiplier = volumeSnapshot?.volumeMultiplier ?: 0.0
                val technical = technicalCache[symbol]?.takeIf { now - it.updatedAt <= 180_000L }
                // A fresh bearish 15m structure vetoes bullish preparation and entry signals.
                // Missing higher-timeframe data is not treated as positive confirmation.
                val bearishHigherTimeframe = technical != null && technical.rsi15m > 0.0 &&
                    (!technical.trend15mBullish || technical.rsi15m < 38.0)
                val bearishShortTechnical = technical != null &&
                    (!technical.macdBullish || technical.forecast1 < 45 || technical.forecast3 < 45)
                val technicalDirectionReject = bearishHigherTimeframe || bearishShortTechnical
""",
"technical direction gate")

replace_once(
"""                val preparation = !losingMomentum && volumeSnapshot != null &&
""",
"""                val preparation = !losingMomentum && !technicalDirectionReject && volumeSnapshot != null &&
""",
"preparation direction filter")

replace_once(
"""                val technical = technicalCache[symbol]?.takeIf { now - it.updatedAt <= 180_000L }
                val technicalAdjustment = technical?.let {
""",
"""                val technicalAdjustment = technical?.let {
""",
"duplicate technical declaration")

replace_once(
"""                val technicalReject = freshTechnical?.let {
                    it.rsi > 72.0 || !it.macdBullish || it.forecast1 in 0..44 ||
                    (it.rsi15m > 0.0 && (it.rsi15m > 76.0 || !it.trend15mBullish)) ||
                    it.extensionFromEmaPct > 3.0
                } ?: false
""",
"""                val technicalReject = freshTechnical?.let {
                    it.rsi > 72.0 || !it.macdBullish || it.forecast1 < 45 || it.forecast3 < 45 ||
                    it.rsi15m <= 0.0 || it.rsi15m > 76.0 || !it.trend15mBullish ||
                    it.extensionFromEmaPct > 3.0
                } ?: true
""",
"strict LONG technical filter")

replace_once(
"""                val early = !losingMomentum && flowHasEvidence &&
""",
"""                val early = !losingMomentum && !technicalDirectionReject && flowHasEvidence &&
""",
"early impulse direction filter")

replace_once(
"""        if (token.isBlank() || chatId.isBlank()) return

        val now = System.currentTimeMillis()
""",
"""        if (token.isBlank() || chatId.isBlank()) return

        // Final send-time safety gate. Never send a bullish Telegram alert when 15m trend
        // is bearish/unknown, MACD is negative, or short-horizon direction scores are weak.
        val directionConfirmed = signal.technicalReady &&
            signal.rsi15m in 38.0..75.0 && signal.trend15mBullish &&
            signal.macdBullish && signal.forecast1 >= 45 && signal.forecast3 >= 45
        if (!directionConfirmed) {
            android.util.Log.i("PumpRadar", "Alert blocked by direction gate: ${signal.symbol} ${signal.stage}")
            return
        }

        val now = System.currentTimeMillis()
""",
"final Telegram direction gate")

main.write_text(s)

gradle = root / "app/build.gradle.kts"
g = gradle.read_text()
if 'versionName = "1.5.1"' not in g:
    raise SystemExit("Expected source version 1.5.1")
g = g.replace("versionCode = 29", "versionCode = 30", 1)
g = g.replace('versionName = "1.5.1"', 'versionName = "1.5.2"', 1)
gradle.write_text(g)

(root / "CHANGELOG_1.5.2.md").write_text("""# PumpRadar 1.5.2

- Added a multi-timeframe direction veto for PREPARE and EARLY candidates.
- LONG entry now requires fresh 1m/15m technical confirmation; missing data is not treated as bullish.
- Added a final Telegram send-time gate: 15m trend must be bullish, RSI(15m) must be 38–75, MACD must be bullish, and short-horizon direction scores must be at least 45.
- Prevents bullish alerts during a confirmed short-term downtrend, while keeping candidates visible for monitoring until confirmation is available.
""")
