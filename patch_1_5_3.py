from pathlib import Path

root = Path("/tmp/pumpradar-src/PumpRadar")
main = root / "app/src/main/java/com/pumpradar/MainActivity.kt"
s = main.read_text()

def once(old, new, label):
    global s
    n = s.count(old)
    if n < 1:
        raise SystemExit(f"{label}: expected at least one match, found {n}")
    s = s.replace(old, new, 1)

once(
"""    val change12hPct: Double = -999.0
)""",
"""    val change12hPct: Double = -999.0,
    val rsi5m: Double = -1.0,
    val trend5mBullish: Boolean = false,
    val bearish5mCandles: Int = 0,
    val bearish15mCandles: Int = 0
)""", "Signal fields")

once(
"""    val change12hPct: Double = -999.0
)
private data class CandidateTrack""",
"""    val change12hPct: Double = -999.0,
    val rsi5m: Double = -1.0, val trend5mBullish: Boolean = false,
    val bearish5mCandles: Int = 0, val bearish15mCandles: Int = 0
)
private data class CandidateTrack""", "TechnicalSnapshot fields")

once(
"""                        var snapshot = calculateTechnical(closes, highs, lows, quoteVolumes, tradeCounts, now)
                        try {
                            val higherUrl""",
"""                        var snapshot = calculateTechnical(closes, highs, lows, quoteVolumes, tradeCounts, now)
                        // Independently inspect closed 5m candles for faster direction changes.
                        try {
                            val fiveUrl = URL("https://api.binance.com/api/v3/klines?symbol=$symbol&interval=5m&limit=80")
                            val fiveConnection = fiveUrl.openConnection() as HttpURLConnection
                            fiveConnection.connectTimeout = 6000
                            fiveConnection.readTimeout = 6000
                            val fiveBody = fiveConnection.inputStream.bufferedReader().use { it.readText() }
                            fiveConnection.disconnect()
                            val fiveRows = JSONArray(fiveBody)
                            val fiveCloses = ArrayList<Double>()
                            var bearishFive = 0
                            for (j in 0 until (fiveRows.length() - 1).coerceAtLeast(0)) {
                                val row = fiveRows.optJSONArray(j) ?: continue
                                val open = row.optString(1).toDoubleOrNull() ?: continue
                                val close = row.optString(4).toDoubleOrNull() ?: continue
                                fiveCloses.add(close)
                                if (close < open) bearishFive++
                            }
                            if (fiveCloses.size >= 30) {
                                val deltas = fiveCloses.zipWithNext { a, b -> b - a }
                                val gains = deltas.map { max(0.0, it) }
                                val losses = deltas.map { max(0.0, -it) }
                                val avgGain = gains.takeLast(14).average()
                                val avgLoss = losses.takeLast(14).average()
                                val rsiFive = if (avgLoss <= 1e-12) 100.0 else 100.0 - 100.0 / (1.0 + avgGain / avgLoss)
                                fun emaFive(values: List<Double>, period: Int): Double {
                                    val alpha = 2.0 / (period + 1.0)
                                    var value = values.first()
                                    values.drop(1).forEach { value = alpha * it + (1.0 - alpha) * value }
                                    return value
                                }
                                val ema9 = emaFive(fiveCloses, 9)
                                val ema21 = emaFive(fiveCloses, 21)
                                snapshot = snapshot.copy(
                                    rsi5m = rsiFive,
                                    trend5mBullish = ema9 > ema21 && fiveCloses.last() > ema21,
                                    bearish5mCandles = bearishFive
                                )
                            }
                        } catch (_: Exception) { /* 5m confirmation remains unavailable; never counts as bullish. */ }
                        try {
                            val higherUrl""", "5m kline fetch")

once(
"""                            val higherCloses = ArrayList<Double>()
                            for (j in 0 until (higherRows.length() - 1).coerceAtLeast(0)) {
                                val row = higherRows.optJSONArray(j) ?: continue
                                row.optString(4).toDoubleOrNull()?.let { higherCloses.add(it) }
                            }""",
"""                            val higherCloses = ArrayList<Double>()
                            var bearishFifteen = 0
                            for (j in 0 until (higherRows.length() - 1).coerceAtLeast(0)) {
                                val row = higherRows.optJSONArray(j) ?: continue
                                val open = row.optString(1).toDoubleOrNull() ?: continue
                                val close = row.optString(4).toDoubleOrNull() ?: continue
                                higherCloses.add(close)
                                if (close < open) bearishFifteen++
                            }""", "15m candle structure")

once(
"""                                    change12hPct = if (higherCloses.size >= 49 && higherCloses[higherCloses.size - 49] > 0.0)
                                        (higherCloses.last() / higherCloses[higherCloses.size - 49] - 1.0) * 100.0 else -999.0
                                )""",
"""                                    change12hPct = if (higherCloses.size >= 49 && higherCloses[higherCloses.size - 49] > 0.0)
                                        (higherCloses.last() / higherCloses[higherCloses.size - 49] - 1.0) * 100.0 else -999.0,
                                    bearish15mCandles = bearishFifteen
                                )""", "15m bearish candle count")

# Strengthen the already-added 1.5.2 direction veto with the 5m layer and candle sequences.
once(
"""                val bearishHigherTimeframe = technical != null && technical.rsi15m > 0.0 &&
                    (!technical.trend15mBullish || technical.rsi15m < 38.0)
                val bearishShortTechnical = technical != null &&
                    (!technical.macdBullish || technical.forecast1 < 45 || technical.forecast3 < 45)
                val technicalDirectionReject = bearishHigherTimeframe || bearishShortTechnical""",
"""                val bearishFiveMinute = technical != null && technical.rsi5m > 0.0 &&
                    (technical.rsi5m < 42.0 || !technical.trend5mBullish || technical.bearish5mCandles >= 3)
                val bearishFifteenMinute = technical != null && technical.rsi15m > 0.0 &&
                    (technical.rsi15m < 38.0 || !technical.trend15mBullish || technical.bearish15mCandles >= 2)
                val bearishShortTechnical = technical != null &&
                    (!technical.macdBullish || technical.forecast1 < 45 || technical.forecast3 < 45)
                val technicalDirectionReject = bearishFiveMinute || bearishFifteenMinute || bearishShortTechnical""",
"5m/15m veto")

once(
"""                    it.rsi15m <= 0.0 || it.rsi15m > 76.0 || !it.trend15mBullish ||
                    it.extensionFromEmaPct > 3.0""",
"""                    it.rsi5m <= 0.0 || it.rsi5m < 42.0 || !it.trend5mBullish || it.bearish5mCandles >= 3 ||
                    it.rsi15m <= 0.0 || it.rsi15m > 76.0 || it.rsi15m < 38.0 ||
                    !it.trend15mBullish || it.bearish15mCandles >= 2 ||
                    it.extensionFromEmaPct > 3.0""", "LONG technical filter")

# Carry 5m/15m candle state into both candidate and LONG Signal objects.
once(
"""                        tech?.extensionFromEmaPct ?: -1.0,
                        if (book != null) bookImbalance""",
"""                        tech?.extensionFromEmaPct ?: -1.0,
                        if (book != null) bookImbalance""", "signal positional anchor")
# Add named fields to the EARLY/PREPARE signal constructor.
once(
"""                    change12h
                ))""",
"""                    change12h,
                    rsi5m = tech?.rsi5m ?: -1.0,
                    trend5mBullish = tech?.trend5mBullish ?: false,
                    bearish5mCandles = tech?.bearish5mCandles ?: 0,
                    bearish15mCandles = tech?.bearish15mCandles ?: 0
                ))""", "candidate signal fields")

once(
"""                        tech?.extensionFromEmaPct ?: -1.0,
                        change12hPct = change12h
                    ))""",
"""                        tech?.extensionFromEmaPct ?: -1.0,
                        change12hPct = change12h,
                        rsi5m = technicalCache[symbol]?.rsi5m ?: -1.0,
                        trend5mBullish = technicalCache[symbol]?.trend5mBullish ?: false,
                        bearish5mCandles = technicalCache[symbol]?.bearish5mCandles ?: 0,
                        bearish15mCandles = technicalCache[symbol]?.bearish15mCandles ?: 0
                    ))""", "LONG signal fields")

# Final Telegram gate: check both timeframes, actual buyer flow, MACD and candle structure.
once(
"""        val directionConfirmed = signal.technicalReady &&
            signal.rsi15m in 38.0..75.0 && signal.trend15mBullish &&
            signal.macdBullish && signal.forecast1 >= 45 && signal.forecast3 >= 45""",
"""        val directionConfirmed = signal.technicalReady &&
            signal.rsi5m in 42.0..75.0 && signal.trend5mBullish && signal.bearish5mCandles < 3 &&
            signal.rsi15m in 38.0..75.0 && signal.trend15mBullish && signal.bearish15mCandles < 2 &&
            signal.macdBullish && signal.forecast1 >= 45 && signal.forecast3 >= 45 &&
            signal.flowTrades >= 5 && signal.buyRatio >= 0.53 &&
            (!signal.bookReady || (signal.bookImbalance >= -0.15 && signal.spreadPct <= 0.25))""",
"final telegram gate")

once(
"""            if (signal.technicalReady) appendLine("Направленческая оценка 1/3/5 свечей: ${signal.forecast1}/${signal.forecast3}/${signal.forecast5} из 100 (не вероятность)")""",
"""            if (signal.technicalReady) appendLine("Направление 5м: RSI ${String.format(Locale.US, "%.1f", signal.rsi5m)}, EMA ${if (signal.trend5mBullish) "вверх" else "не подтверждён"}, красных свечей: ${signal.bearish5mCandles}")
            if (signal.technicalReady) appendLine("Направление 15м: RSI ${String.format(Locale.US, "%.1f", signal.rsi15m)}, EMA ${if (signal.trend15mBullish) "вверх" else "не подтверждён"}, красных свечей: ${signal.bearish15mCandles}")
            if (signal.technicalReady) appendLine("Направленческая оценка 1/3/5 свечей: ${signal.forecast1}/${signal.forecast3}/${signal.forecast5} из 100 (не вероятность)")""",
"telegram diagnostics")

gradle = root / "app/build.gradle.kts"
g = gradle.read_text()
if 'versionName = "1.5.2"' not in g:
    raise SystemExit("Expected version 1.5.2 after previous patch")
g = g.replace("versionCode = 30", "versionCode = 31", 1)
g = g.replace('versionName = "1.5.2"', 'versionName = "1.5.3"', 1)
gradle.write_text(g)
(root / "CHANGELOG_1.5.3.md").write_text("""# PumpRadar 1.5.3

- Added closed 5-minute candle RSI and EMA direction checks alongside the 15-minute trend.
- Counts bearish closed candles on 5m and 15m intervals; repeated bearish candles veto bullish preparation/entry signals.
- Final Telegram send-time check now requires 5m and 15m bullish confirmation, adequate buyer-aggressor flow, positive MACD/short-horizon forecasts, and no materially bearish order-book imbalance or excessive spread when book data is available.
- Alerts remain blocked when required technical confirmation is missing; single red candles do not independently cancel a signal.
""")
