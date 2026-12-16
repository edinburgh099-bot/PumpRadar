package com.pumpradar

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.util.Locale

data class Signal(
    val symbol: String, val price: String, val dayChange: Double, val dayVolume: Double,
    val trades: Long, val score: Int, val volumeRatio: Double, val move3m: Double,
    val buyPressure: Double, val spread: Double, val reasons: String
)
private data class Candle(val open: Double, val high: Double, val low: Double, val close: Double, val quote: Double, val takerBuy: Double)

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent { PumpRadarScreen() }
    }
}

private fun getText(url: String): String {
    val c = URL(url).openConnection() as HttpURLConnection
    c.connectTimeout = 9000
    c.readTimeout = 9000
    c.setRequestProperty("User-Agent", "PumpRadar-Android/0.2")
    try {
        val code = c.responseCode
        val stream = if (code in 200..299) c.inputStream else c.errorStream
        val body = stream?.bufferedReader()?.use { it.readText() } ?: ""
        if (code !in 200..299) throw Exception("Binance HTTP $code")
        return body
    } finally { c.disconnect() }
}

private fun analyseKlines(symbol: String, price: String, dayChange: Double, dayVolume: Double, trades: Long, spread: Double, raw: String): Signal? {
    val a = JSONArray(raw)
    if (a.length() < 10) return null
    val candles = (0 until a.length() - 1).map { i ->
        val k = a.getJSONArray(i)
        Candle(k.optDouble(1), k.optDouble(2), k.optDouble(3), k.optDouble(4), k.optDouble(7), k.optDouble(10))
    }
    if (candles.size < 8) return null
    val recent = candles.takeLast(3)
    val baseline = candles.dropLast(3).takeLast(5)
    val baseAvg = baseline.map { it.quote }.average().coerceAtLeast(1.0)
    val ratio = recent.map { it.quote }.average() / baseAvg
    val firstOpen = recent.first().open
    if (firstOpen <= 0.0) return null
    val move = (recent.last().close / firstOpen - 1.0) * 100.0
    val quoteTotal = recent.sumOf { it.quote }.coerceAtLeast(1.0)
    val buyRatio = recent.sumOf { it.takerBuy } / quoteTotal
    var score = 0
    score += when {
        ratio >= 4.0 -> 35
        ratio >= 3.0 -> 30
        ratio >= 2.0 -> 24
        ratio >= 1.5 -> 12
        else -> 0
    }
    score += when {
        move in 0.7..3.5 -> 25
        move in 0.35..0.7 -> 16
        move in 3.5..5.0 -> 12
        move > 5.0 -> 3
        else -> 0
    }
    score += when {
        buyRatio >= 0.68 -> 20
        buyRatio >= 0.60 -> 15
        buyRatio >= 0.54 -> 9
        else -> 0
    }
    score += when {
        dayVolume >= 10_000_000 -> 10
        dayVolume >= 3_000_000 -> 7
        else -> 4
    }
    score += when {
        spread <= 0.05 -> 10
        spread <= 0.12 -> 7
        spread <= 0.25 -> 3
        else -> 0
    }
    val last = recent.last()
    val range = (last.high - last.low).coerceAtLeast(0.00000001)
    val upperWick = (last.high - maxOf(last.open, last.close)) / range
    if (upperWick > 0.65) score -= 15
    if (move > 5.0) score -= 10
    score = score.coerceIn(0, 100)
    val reasons = "Объём x${String.format(Locale.US, "%.1f", ratio)} • рост 3м ${String.format(Locale.US, "%+.2f", move)}% • покупки ${String.format(Locale.US, "%.0f", buyRatio * 100)}% • спред ${String.format(Locale.US, "%.2f", spread)}%"
    return Signal(symbol, price, dayChange, dayVolume, trades, score, ratio, move, buyRatio, spread, reasons)
}

private suspend fun scanMarket(): List<Signal> {
    val tickers = JSONArray(getText("https://api.binance.com/api/v3/ticker/24hr"))
    val eligible = mutableListOf<JSONObject>()
    for (i in 0 until tickers.length()) {
        val t = tickers.getJSONObject(i)
        val s = t.optString("symbol")
        if (!s.endsWith("USDT") || s.endsWith("UPUSDT") || s.endsWith("DOWNUSDT") || s.endsWith("BULLUSDT") || s.endsWith("BEARUSDT")) continue
        if (t.optDouble("quoteVolume") < 1_000_000 || t.optLong("count") < 1000) continue
        eligible.add(t)
    }
    val chosen = eligible.sortedByDescending { it.optDouble("quoteVolume") }.take(25)
    if (chosen.isEmpty()) return emptyList()
    val books = JSONArray(getText("https://api.binance.com/api/v3/ticker/bookTicker"))
    val spreads = HashMap<String, Double>()
    for (i in 0 until books.length()) {
        val b = books.getJSONObject(i)
        val bid = b.optDouble("bidPrice")
        val ask = b.optDouble("askPrice")
        if (bid > 0 && ask >= bid) spreads[b.optString("symbol")] = (ask - bid) / ((ask + bid) / 2.0) * 100.0
    }
    return coroutineScope {
        chosen.map { ticker ->
            async(Dispatchers.IO) {
                val symbol = ticker.optString("symbol")
                val spread = spreads[symbol] ?: 99.0
                if (spread > 0.25) return@async null
                try {
                    val raw = getText("https://api.binance.com/api/v3/klines?symbol=$symbol&interval=1m&limit=10")
                    analyseKlines(symbol, ticker.optString("lastPrice"), ticker.optDouble("priceChangePercent"), ticker.optDouble("quoteVolume"), ticker.optLong("count"), spread, raw)
                } catch (_: Exception) { null }
            }
        }.awaitAll().filterNotNull().sortedByDescending { it.score }
    }
}

@Composable
fun PumpRadarScreen() {
    val scope = rememberCoroutineScope()
    var signals by remember { mutableStateOf<List<Signal>>(emptyList()) }
    var loading by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Нажмите «Сканировать», чтобы найти ранние рыночные сигналы.") }
    var token by remember { mutableStateOf("") }
    var chatId by remember { mutableStateOf("") }
    var autoScan by remember { mutableStateOf(false) }
    val sent = remember { mutableStateMapOf<String, Long>() }

    fun sendTelegram(message: String, showStatus: Boolean = true) {
        if (token.isBlank() || chatId.isBlank()) {
            if (showStatus) status = "Укажите токен Telegram-бота и Chat ID."
            return
        }
        scope.launch {
            try {
                withContext(Dispatchers.IO) {
                    val body = "chat_id=${URLEncoder.encode(chatId, "UTF-8")}&text=${URLEncoder.encode(message, "UTF-8")}"
                    val c = URL("https://api.telegram.org/bot$token/sendMessage").openConnection() as HttpURLConnection
                    c.connectTimeout = 8000
                    c.readTimeout = 8000
                    c.requestMethod = "POST"
                    c.doOutput = true
                    c.setRequestProperty("Content-Type", "application/x-www-form-urlencoded")
                    c.outputStream.use { it.write(body.toByteArray()) }
                    val code = c.responseCode
                    val responseBody = (if (code in 200..299) c.inputStream else c.errorStream)
                        ?.bufferedReader()?.use { it.readText() }.orEmpty()
                    c.disconnect()

                    val response = try { JSONObject(responseBody) } catch (_: Exception) { JSONObject() }
                    val telegramOk = response.optBoolean("ok", false)
                    if (code !in 200..299 || !telegramOk) {
                        val description = response.optString("description").takeIf { it.isNotBlank() }
                        val errorCode = response.optInt("error_code", code)
                        val details = description ?: "Telegram не вернул описание ошибки"
                        throw Exception("HTTP $errorCode: $details")
                    }
                }
                if (showStatus) status = "Тестовое сообщение отправлено в Telegram."
            } catch (e: Exception) {
                if (showStatus) status = "Ошибка Telegram: ${e.message}"
            }
        }
    }

    fun refresh() {
        if (loading) return
        scope.launch {
            loading = true
            status = "Сканируем ликвидные USDT-пары и минутные свечи…"
            try {
                val result = withContext(Dispatchers.IO) { scanMarket() }
                signals = result
                val strong = result.filter { it.score >= 75 && it.volumeRatio >= 2.0 && it.move3m in 0.35..4.5 && it.buyPressure >= 0.54 && it.spread <= 0.25 }
                status = "Проверено до 25 ликвидных пар. Кандидатов: ${result.count { it.score >= 55 }}, сильных сигналов: ${strong.size}."
                val now = System.currentTimeMillis()
                strong.forEach { s ->
                    val last = sent[s.symbol] ?: 0L
                    if (now - last > 30 * 60 * 1000L) {
                        sendTelegram("🚨 PumpRadar: сильный ранний сигнал\n${s.symbol}\nОценка: ${s.score}/100\n${s.reasons}\nЦена: ${s.price} USDT\nЭто сигнал для проверки, не гарантия пампа.", false)
                        sent[s.symbol] = now
                    }
                }
            } catch (e: Exception) {
                status = "Ошибка сканирования: ${e.message ?: "проверьте интернет"}"
            } finally { loading = false }
        }
    }

    LaunchedEffect(autoScan) {
        while (autoScan) {
            delay(60_000)
            if (!loading) refresh()
        }
    }

    MaterialTheme(colorScheme = darkColorScheme(
        primary = Color(0xFF35D07F), background = Color(0xFF0B1118),
        surface = Color(0xFF151F2B), onSurface = Color(0xFFE8F0F7)
    )) {
        Column(Modifier.fillMaxSize().background(Color(0xFF0B1118)).padding(14.dp)) {
            Text("PUMP RADAR", fontSize = 26.sp, color = Color(0xFF35D07F))
            Text("Ранний сканер • Binance Spot • только уведомления", color = Color.LightGray, fontSize = 12.sp)
            Spacer(Modifier.height(10.dp))
            Button(onClick = { refresh() }, enabled = !loading, modifier = Modifier.fillMaxWidth()) {
                Text(if (loading) "Анализируем рынок…" else "Сканировать рынок")
            }
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text("Автосканирование раз в минуту (пока приложение открыто)", color = Color.LightGray, fontSize = 11.sp, modifier = Modifier.weight(1f))
                Switch(checked = autoScan, onCheckedChange = { autoScan = it })
            }
            Text(status, color = Color.LightGray, fontSize = 11.sp)
            Spacer(Modifier.height(8.dp))
            Text("Кандидаты по силе сигнала", color = Color.White, fontSize = 17.sp)
            LazyColumn(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(7.dp)) {
                items(signals, key = { it.symbol }) { s ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF151F2B)), shape = RoundedCornerShape(12.dp)) {
                        Column(Modifier.fillMaxWidth().padding(11.dp)) {
                            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Text(s.symbol, color = Color.White)
                                Text("${s.score}/100 • ${if (s.score >= 75) "СИЛЬНЫЙ" else if (s.score >= 55) "НАБЛЮДАТЬ" else "СЛАБЫЙ"}",
                                    color = if (s.score >= 75) Color(0xFF35D07F) else if (s.score >= 55) Color(0xFFFFC66D) else Color.Gray)
                            }
                            Text("Цена: ${s.price} USDT • 24ч: ${String.format(Locale.US, "%+.2f", s.dayChange)}%", color = Color.LightGray, fontSize = 11.sp)
                            Text(s.reasons, color = Color(0xFFB9C7D5), fontSize = 10.sp)
                            Text("Объём 24ч: ${String.format(Locale.US, "%,.0f", s.dayVolume)} USDT • сделок: ${s.trades}", color = Color.Gray, fontSize = 10.sp)
                        }
                    }
                }
            }
            Text("Telegram уведомления", color = Color.White, fontSize = 16.sp)
            OutlinedTextField(token, { token = it }, label = { Text("Bot Token") }, singleLine = true, modifier = Modifier.fillMaxWidth())
            OutlinedTextField(chatId, { chatId = it }, label = { Text("Chat ID") }, singleLine = true, modifier = Modifier.fillMaxWidth())
            Button(onClick = { sendTelegram("PumpRadar 0.2: тест связи. Уведомления включены.") }, modifier = Modifier.fillMaxWidth()) {
                Text("Отправить тест в Telegram")
            }
            Text("Фильтры: объём 24ч от 1 млн USDT, от 1000 сделок, спред до 0,25%, ускорение объёма, движение цены и доля покупок. Сильный сигнал не гарантирует памп. Автосканирование работает только пока приложение открыто.", color = Color(0xFFFFC66D), fontSize = 10.sp)
        }
    }
}
