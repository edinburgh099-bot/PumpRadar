package com.pumpradar

import org.json.JSONArray
import java.net.HttpURLConnection
import java.net.URL
import java.util.Locale

data class MarketIntel(
    val symbol: String,
    val buyQuote: Double,
    val sellQuote: Double,
    val buyRatio: Double,
    val tradeCount: Int,
    val newsCount: Int,
    val sentiment: Int,
    val headlines: List<String>,
    val updatedAt: Long
)

class MarketIntelAnalyzer {
    @Volatile private var cachedNews: List<Pair<String, String>> = emptyList()
    @Volatile private var newsFetchedAt = 0L

    fun analyze(symbols: List<String>): List<MarketIntel> {
        refreshNews()
        return symbols.distinct().take(8).mapNotNull { symbol ->
            try {
                val trades = JSONArray(get("https://api.binance.com/api/v3/aggTrades?symbol=$symbol&limit=300"))
                var buy = 0.0
                var sell = 0.0
                for (i in 0 until trades.length()) {
                    val trade = trades.getJSONObject(i)
                    val quote = trade.optString("p").toDoubleOrNull()?.times(
                        trade.optString("q").toDoubleOrNull() ?: 0.0
                    ) ?: 0.0
                    // m=true means buyer was maker, therefore seller was the taker.
                    if (trade.optBoolean("m")) sell += quote else buy += quote
                }
                val total = buy + sell
                val ratio = if (total > 0.0) buy / total else 0.5
                val base = symbol.removeSuffix("USDT").uppercase(Locale.US)
                val relevant = cachedNews.filter { (title, description) ->
                    val text = "$title $description".uppercase(Locale.US)
                    Regex("(^|[^A-Z0-9])" + Regex.escape(base) + "([^A-Z0-9]|$)").containsMatchIn(text)
                }.take(5)
                val positive = listOf("PARTNERSHIP", "LAUNCH", "LISTING", "APPROVAL", "ADOPTION", "INTEGRATION", "UPGRADE", "ETF", "ПАРТНЕРСТВ", "ЛИСТИНГ", "ЗАПУСК")
                val negative = listOf("HACK", "HACKED", "EXPLOIT", "SECURITY BREACH", "DELIST", "LAWSUIT", "INVESTIGATION", "SCAM", "ВЗЛОМ", "МОШЕННИЧЕСТВ", "ДЕЛИСТИНГ")
                val joined = relevant.joinToString(" ") { it.first + " " + it.second }.uppercase(Locale.US)
                val sentiment = positive.count { joined.contains(it) } - negative.count { joined.contains(it) }
                MarketIntel(symbol, buy, sell, ratio, trades.length(), relevant.size, sentiment,
                    relevant.map { it.first }, System.currentTimeMillis())
            } catch (_: Exception) { null }
        }
    }

    @Synchronized private fun refreshNews() {
        val now = System.currentTimeMillis()
        if (now - newsFetchedAt < 5 * 60 * 1000L && cachedNews.isNotEmpty()) return
        val feeds = listOf(
            "https://www.coindesk.com/arc/outboundfeeds/rss/",
            "https://cointelegraph.com/rss"
        )
        val collected = ArrayList<Pair<String, String>>()
        for (feed in feeds) {
            try {
                val xml = get(feed)
                val items = Regex("(?is)<item\\b.*?</item>").findAll(xml).take(80)
                for (item in items) {
                    val block = item.value
                    fun tag(name: String): String {
                        val raw = Regex("(?is)<$name(?:\\s[^>]*)?>(.*?)</$name>").find(block)?.groupValues?.get(1).orEmpty()
                        return raw.replace(Regex("<!\\[CDATA\\[(.*?)]]>", RegexOption.DOT_MATCHES_ALL), "$1")
                            .replace(Regex("<[^>]+>"), " ").replace("&amp;", "&")
                            .replace("&quot;", "\"").replace("&#39;", "'")
                            .replace(Regex("\\s+"), " ").trim()
                    }
                    val title = tag("title")
                    if (title.isNotBlank()) collected.add(title to tag("description"))
                }
            } catch (_: Exception) { }
        }
        cachedNews = collected.distinctBy { it.first }.take(150)
        newsFetchedAt = now
    }

    private fun get(address: String): String {
        val connection = URL(address).openConnection() as HttpURLConnection
        connection.connectTimeout = 8000
        connection.readTimeout = 10000
        connection.setRequestProperty("User-Agent", "PumpRadar/1.1 (Android; public market data)")
        return try {
            if (connection.responseCode !in 200..299) throw Exception("HTTP ${connection.responseCode}")
            connection.inputStream.bufferedReader().use { it.readText() }
        } finally { connection.disconnect() }
    }
}
