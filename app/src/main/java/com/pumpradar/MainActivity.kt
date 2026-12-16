package com.pumpradar

import android.os.Bundle
import android.os.Handler
import android.os.Looper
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
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.util.ArrayDeque
import java.util.Locale
import java.util.concurrent.TimeUnit
import kotlin.math.max

data class Signal(
    val symbol: String,
    val price: String,
    val dayChange: Double,
    val dayVolume: Double,
    val trades5s: Long,
    val quote5s: Double,
    val move5s: Double,
    val score: Int,
    val candleMove: Double = 0.0,
    val greenCandles: Int = 0,
    val candleScore: Int = 0
)

private data class Sample(val time: Long, val price: Double, val quote: Double, val trades: Long)
private data class CandidateTrack(var signal: Signal, var hits: Int, var lastSeen: Long)

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent { PumpRadarScreen() }
    }
}

private class MarketScanner(
    private val onUpdate: (List<Signal>, Int) -> Unit,
    private val onStatus: (String) -> Unit
) {
    private val main = Handler(Looper.getMainLooper())
    private val client = OkHttpClient.Builder()
        .pingInterval(20, TimeUnit.SECONDS)
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .build()
    private val history = HashMap<String, ArrayDeque<Sample>>()
    private val candidateTracks = HashMap<String, CandidateTrack>()
    @Volatile private var stopped = false
    private var socket: WebSocket? = null
    private var endpointIndex = 0
    private val endpoints = listOf(
        "wss://stream.binance.com:443/ws/!ticker_1d@arr",
        "wss://data-stream.binance.vision:443/ws/!ticker_1d@arr",
        "wss://stream.binance.com:9443/ws/!ticker_1d@arr"
    )
    private var lastUiUpdate = 0L
    private var receivedFrames = 0L

    fun start() {
        stopped = false
        connect()
    }

    fun stop() {
        stopped = true
        socket?.close(1000, "App closed")
        socket = null
        client.dispatcher.executorService.shutdown()
    }

    private fun connect() {
        if (stopped) return
        main.post { onStatus("Подключаемся к Binance WebSocket…") }
        val endpoint = endpoints[endpointIndex % endpoints.size]
        val request = Request.Builder()
            .url(endpoint)
            .header("User-Agent", "PumpRadar-Android/0.4")
            .build()
        socket = client.newWebSocket(request, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                main.post { onStatus("Подключено к Binance (${endpoint.substringAfter("://").substringBefore("/")}). Получаем данные…") }
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                process(text)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                if (!stopped) {
                    endpointIndex = (endpointIndex + 1) % endpoints.size
                    main.post { onStatus("Поток закрыт ($code). Переключаем сервер Binance…") }
                    retry()
                }
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                endpointIndex = (endpointIndex + 1) % endpoints.size
                val detail = t.message ?: response?.code?.let { "HTTP $it" } ?: "ошибка сети"
                main.post { onStatus("Связь потеряна: $detail. Пробуем другой сервер Binance…") }
                if (!stopped) retry()
            }
        })
    }

    private fun retry() {
        main.postDelayed({ if (!stopped) connect() }, 5000)
    }

    private fun process(raw: String) {
        try {
            val root = JSONObjectOrArray.parse(raw)
            val arr = when (root) {
                is JSONArray -> root
                is JSONObject -> root.optJSONArray("data") ?: JSONArray()
                else -> JSONArray()
            }
            receivedFrames++
            val now = System.currentTimeMillis()
            val found = ArrayList<Signal>()
            var usdtPairs = 0
            var liquidPairs = 0
            for (i in 0 until arr.length()) {
                val t = arr.optJSONObject(i) ?: continue
                val symbol = t.optString("s")
                if (!symbol.endsWith("USDT") ||
                    symbol.endsWith("UPUSDT") || symbol.endsWith("DOWNUSDT") ||
                    symbol.endsWith("BULLUSDT") || symbol.endsWith("BEARUSDT")) continue
                usdtPairs++

                val dayVolume = t.optDouble("q")
                val dayTrades = t.optLong("n")
                val dayChange = t.optDouble("P")
                // Do not require a +3% daily pump: that can be too late for an early alert.
                // Keep a stronger 24h liquidity floor instead.
                if (dayVolume < 250_000.0 || dayTrades < 250) {
                    candidateTracks.remove(symbol)
                    continue
                }
                liquidPairs++

                val price = t.optString("c").toDoubleOrNull() ?: continue
                if (price <= 0.0) continue
                val quote = dayVolume
                val trades = dayTrades
                val queue = history.getOrPut(symbol) { ArrayDeque() }
                val last = queue.peekLast()
                if (last == null || now - last.time >= 900L) {
                    queue.addLast(Sample(now, price, quote, trades))
                } else {
                    queue.removeLast()
                    queue.addLast(Sample(now, price, quote, trades))
                }
                while (queue.isNotEmpty() && now - queue.peekFirst().time > 360_000L) queue.removeFirst()
                // Compare the latest 60-second activity with the preceding 60 seconds.
                // This detects acceleration without waiting for a large daily gain.
                if (queue.size < 60) continue
                val latest = queue.peekLast() ?: continue
                val previousWindow = queue.lastOrNull { now - it.time >= 120_000L } ?: continue
                val recentWindow = queue.lastOrNull { now - it.time >= 60_000L } ?: continue
                val recentQuote = (latest.quote - recentWindow.quote).coerceAtLeast(0.0)
                val previousQuote = (recentWindow.quote - previousWindow.quote).coerceAtLeast(0.0)
                val recentTrades = (latest.trades - recentWindow.trades).coerceAtLeast(0L)
                val previousTrades = (recentWindow.trades - previousWindow.trades).coerceAtLeast(0L)
                val quoteRatio = recentQuote / max(previousQuote, 1_000.0)
                val tradeRatio = recentTrades.toDouble() / max(previousTrades.toDouble(), 3.0)
                val move = (latest.price / recentWindow.price - 1.0) * 100.0

                if ((recentQuote < 5_000.0 && recentTrades < 12L) ||
                    (quoteRatio < 1.5 && tradeRatio < 1.5) ||
                    move !in -0.10..1.50) continue

                var score = 0
                score += when {
                    quoteRatio >= 4.0 -> 35
                    quoteRatio >= 2.5 -> 29
                    quoteRatio >= 1.8 -> 23
                    else -> 16
                }
                score += when {
                    tradeRatio >= 4.0 -> 30
                    tradeRatio >= 2.5 -> 25
                    tradeRatio >= 1.8 -> 20
                    else -> 14
                }
                score += when {
                    move in 0.10..0.60 -> 20
                    move in -0.10..0.10 -> 17
                    move in 0.60..1.00 -> 13
                    else -> 8
                }
                score += when {
                    dayVolume >= 10_000_000 -> 15
                    dayVolume >= 3_000_000 -> 12
                    dayVolume >= 1_000_000 -> 9
                    else -> 6
                }
                found.add(Signal(symbol, t.optString("c"), dayChange, dayVolume, recentTrades, recentQuote, move, score.coerceIn(0, 100)))
            }

            if (now - lastUiUpdate >= 1_000L) {
                lastUiUpdate = now
                // Require repeated confirmation and retain candidates briefly to prevent list flicker.
                for (signal in found) {
                    val track = candidateTracks[signal.symbol]
                    if (track == null) {
                        candidateTracks[signal.symbol] = CandidateTrack(signal, 1, now)
                    } else {
                        if (now - track.lastSeen >= 900L) track.hits += 1
                        track.signal = signal
                        track.lastSeen = now
                    }
                }
                // Refresh the visible candidate list continuously while retaining candidates briefly.
                candidateTracks.entries.removeAll { now - it.value.lastSeen > 180_000L }
                val result = candidateTracks.values
                    .filter { it.hits >= 2 && it.signal.score >= 58 }
                    .sortedWith(compareByDescending<CandidateTrack> { it.signal.score }.thenByDescending { it.hits })
                    .take(10)
                    .map { it.signal }
                main.post {
                    onUpdate(result, liquidPairs)
                    onStatus("Данные Binance получены • пар в потоке: ${arr.length()} • USDT: $usdtPairs • ликвидных: $liquidPairs • кадров: $receivedFrames")
                }
            }
        } catch (e: Exception) {
            main.post { onStatus("Ошибка обработки данных Binance: ${e.message ?: "неизвестный формат"}") }
        }
    }
}

private object JSONObjectOrArray {
    fun parse(raw: String): Any {
        val value = raw.trim()
        return if (value.startsWith("[")) JSONArray(value) else JSONObject(value)
    }
}

private fun sendTelegram(token: String, chatId: String, message: String): String {
    val body = "chat_id=${URLEncoder.encode(chatId, "UTF-8")}&text=${URLEncoder.encode(message, "UTF-8")}"
    val c = URL("https://api.telegram.org/bot$token/sendMessage").openConnection() as HttpURLConnection
    c.connectTimeout = 8000
    c.readTimeout = 8000
    c.requestMethod = "POST"
    c.doOutput = true
    c.setRequestProperty("Content-Type", "application/x-www-form-urlencoded")
    return try {
        c.outputStream.use { it.write(body.toByteArray()) }
        val code = c.responseCode
        val responseBody = (if (code in 200..299) c.inputStream else c.errorStream)
            ?.bufferedReader()?.use { it.readText() }.orEmpty()
        val response = try { JSONObject(responseBody) } catch (_: Exception) { JSONObject() }
        if (code !in 200..299 || !response.optBoolean("ok", false)) {
            throw Exception("HTTP ${response.optInt("error_code", code)}: ${response.optString("description", "ошибка Telegram")}")
        }
        "Сообщение отправлено в Telegram."
    } finally {
        c.disconnect()
    }
}

@Composable
fun PumpRadarScreen() {
    val context = LocalContext.current
    val prefs = remember { context.getSharedPreferences("pumpradar_settings", 0) }
    val scope = rememberCoroutineScope()
    var signals by remember { mutableStateOf<List<Signal>>(emptyList()) }
    var status by remember { mutableStateOf("Запускаем потоковый сканер…") }
    var token by remember { mutableStateOf(prefs.getString("bot_token", "") ?: "") }
    var chatId by remember { mutableStateOf(prefs.getString("chat_id", "") ?: "") }
    LaunchedEffect(token, chatId) {
        prefs.edit().putString("bot_token", token.trim()).putString("chat_id", chatId.trim()).apply()
    }
    var tracked by remember { mutableIntStateOf(0) }
    var telegramStatus by remember { mutableStateOf("") }
    var autoScan by remember { mutableStateOf(true) }
    var lastTelegramNotification by remember { mutableLongStateOf(0L) }
    val telegramCooldowns = remember { mutableMapOf<String, Long>() }
    val latestToken by rememberUpdatedState(token)
    val latestChatId by rememberUpdatedState(chatId)

    fun telegram(message: String, test: Boolean = false) {
        if (token.isBlank() || chatId.isBlank()) {
            telegramStatus = "Сначала укажи Bot Token и Chat ID."
            return
        }
        val currentToken = token.trim()
        val currentChat = chatId.trim()
        scope.launch {
            telegramStatus = "Отправляем сообщение…"
            try {
                val result = withContext(Dispatchers.IO) { sendTelegram(currentToken, currentChat, message) }
                telegramStatus = if (test) result else "Уведомление отправлено: $message"
            } catch (e: Exception) {
                telegramStatus = "Ошибка Telegram: ${e.message}"
            }
        }
    }

    DisposableEffect(autoScan) {
        val scanner = MarketScanner(
            onUpdate = { list, count ->
                signals = list
                tracked = count
                val now = System.currentTimeMillis()
                val best = list.filter { it.score >= 68 }
                    .sortedByDescending { it.score }
                    .firstOrNull { now - (telegramCooldowns[it.symbol] ?: 0L) >= 300_000L }
                if (best != null && now - lastTelegramNotification >= 60_000L &&
                    latestToken.isNotBlank() && latestChatId.isNotBlank()) {
                    lastTelegramNotification = now
                    telegramCooldowns[best.symbol] = now
                    val msg = "⚡ PumpRadar — ускорение активности\\n${best.symbol}\\nОценка: ${best.score}/100\\nИзменение цены за 60 сек: ${String.format(Locale.US, "%+.2f", best.move5s)}%\\nОборот за 60 сек: ${String.format(Locale.US, "%.0f", best.quote5s)} USDT\\nСделок за 60 сек: ${best.trades5s}\\nЦена: ${best.price} USDT\\nПроверь стакан, спред и ликвидность. Сигнал не гарантирует памп."
                    val t = latestToken.trim()
                    val chat = latestChatId.trim()
                    scope.launch {
                        try { withContext(Dispatchers.IO) { sendTelegram(t, chat, msg) } }
                        catch (e: Exception) { telegramStatus = "Ошибка Telegram: ${e.message}" }
                    }
                }
            },
            onStatus = { status = it }
        )
        if (autoScan) scanner.start() else status = "Мониторинг выключен пользователем."
        onDispose { scanner.stop() }
    }

    MaterialTheme(colorScheme = darkColorScheme(
        primary = Color(0xFF35D07F), background = Color(0xFF0B1118),
        surface = Color(0xFF151F2B), onSurface = Color(0xFFE8F0F7)
    )) {
        Column(Modifier.fillMaxSize().background(Color(0xFF0B1118)).padding(14.dp)) {
            Text("PUMP RADAR", fontSize = 26.sp, color = Color(0xFF35D07F))
            Text("0.6 • Binance Spot • поиск ускорения активности", color = Color.LightGray, fontSize = 12.sp)
            Spacer(Modifier.height(8.dp))
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(if (autoScan) "Мониторинг рынка включён" else "Мониторинг выключен", color = Color.LightGray, fontSize = 12.sp)
                Switch(checked = autoScan, onCheckedChange = { autoScan = it })
            }
            Text(status, color = Color(0xFFB9C7D5), fontSize = 11.sp)
            Text("Отслеживается пар: $tracked • кандидатов: ${signals.size}", color = Color(0xFF35D07F), fontSize = 11.sp)
            Spacer(Modifier.height(8.dp))
            Text("Кандидаты на возможный памп • до 10 монет", color = Color.White, fontSize = 17.sp)
            LazyColumn(Modifier.weight(1.8f), verticalArrangement = Arrangement.spacedBy(7.dp)) {
                items(signals, key = { it.symbol }) { s ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF151F2B)), shape = RoundedCornerShape(12.dp)) {
                        Column(Modifier.fillMaxWidth().padding(11.dp)) {
                            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Text(s.symbol, color = Color.White)
                                Text("Ранняя активность ${s.score}/100", color = if (s.score >= 75) Color(0xFF35D07F) else Color(0xFFFFC66D))
                            }
                            Text("Цена: ${s.price} USDT • 24ч: ${String.format(Locale.US, "%+.2f", s.dayChange)}%", color = Color.LightGray, fontSize = 11.sp)
                            Text("За 60 сек: ${String.format(Locale.US, "%.0f", s.quote5s)} USDT оборота • ${s.trades5s} сделок • цена ${String.format(Locale.US, "%+.2f", s.move5s)}%", color = Color(0xFFB9C7D5), fontSize = 11.sp)
                            Text("Оборот 24ч: ${String.format(Locale.US, "%,.0f", s.dayVolume)} USDT. Проверь стакан, спред и новости.", color = Color.Gray, fontSize = 10.sp)
                        }
                    }
                }
            }
            Text("Telegram уведомления", color = Color.White, fontSize = 16.sp)
            OutlinedTextField(token, { token = it }, label = { Text("Bot Token") }, singleLine = true, modifier = Modifier.fillMaxWidth())
            OutlinedTextField(chatId, { chatId = it }, label = { Text("Chat ID") }, singleLine = true, modifier = Modifier.fillMaxWidth())
            Button(onClick = { telegram("PumpRadar 0.3: тест связи. Потоковый мониторинг включён.", true) }, modifier = Modifier.fillMaxWidth()) {
                Text("Отправить тест в Telegram")
            }
            if (telegramStatus.isNotBlank()) Text(telegramStatus, color = Color(0xFFFFC66D), fontSize = 10.sp)
            Text("Ищем ускорение объёма и сделок за последнюю минуту относительно предыдущей. Рост +3% за сутки больше не обязателен. Telegram: не чаще 1 сообщения в минуту, повторный сигнал по одной монете — не чаще 5 минут. Это ранние признаки активности, а не гарантия пампа. Приложение должно оставаться открытым.", color = Color(0xFFFFC66D), fontSize = 10.sp)
        }
    }
}
