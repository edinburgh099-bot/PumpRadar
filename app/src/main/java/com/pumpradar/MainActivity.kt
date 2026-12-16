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
private data class MinuteCandle(val open: Double, val close: Double, val quote: Double, val trades: Long)
private data class CandidateTrack(var signal: Signal, var hits: Int, var lastSeen: Long)

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent { PumpRadarScreen() }
    }
}

private class MarketScanner(
    private val onUpdate: (List<Signal>, List<Signal>, Int) -> Unit,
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
            val foundRising = ArrayList<Signal>()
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
                // Do not require a +5% daily move: that would hide early setups.
                // Keep a basic liquidity floor to avoid the thinnest markets.
                if (dayVolume < 100_000.0 || dayTrades < 100) continue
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
                if (queue.size < 5) continue

                // Approximate one-minute candles from the live Binance ticker stream.
                val minuteCandles = queue.groupBy { it.time / 60_000L }.toSortedMap().values.map { bucket ->
                    val firstSample = bucket.first()
                    val lastSample = bucket.last()
                    MinuteCandle(firstSample.price, lastSample.price,
                        (lastSample.quote - firstSample.quote).coerceAtLeast(0.0),
                        (lastSample.trades - firstSample.trades).coerceAtLeast(0L))
                }
                if (minuteCandles.size >= 2) {
                    val previous = minuteCandles[minuteCandles.size - 2]
                    val current = minuteCandles.last()
                    val volumeGrowing = current.quote >= previous.quote * 0.8 || current.trades >= previous.trades
                    // Count consecutive green one-minute candles ending with the latest candle.
                    var greenStreak = 0
                    for (candle in minuteCandles.asReversed()) {
                        if (candle.close > candle.open) greenStreak++ else break
                    }
                    if (greenStreak >= 3) {
                        val streakStart = minuteCandles[minuteCandles.size - greenStreak]
                        val streakMove = (current.close / streakStart.open - 1.0) * 100.0
                        if (streakMove >= 3.0 && current.close > previous.close && volumeGrowing) {
                            val candleScore = (55 + (streakMove * 8).toInt() + if (volumeGrowing) 10 else 0).coerceIn(0, 100)
                            foundRising.add(Signal(symbol, t.optString("c"), dayChange, dayVolume, 0L, current.quote, streakMove, candleScore, streakMove, greenStreak, candleScore))
                        }
                    }
                }

                val first = queue.lastOrNull { now - it.time >= 4_500L } ?: continue
                val quoteDelta = (quote - first.quote).coerceAtLeast(0.0)
                val tradeDelta = (trades - first.trades).coerceAtLeast(0L)
                val move = (price / first.price - 1.0) * 100.0
                // Early-warning mode: activity must rise while price remains mostly flat.
                // Exclude coins that have already made a sharp move.
                if ((quoteDelta < 2_000.0 && tradeDelta < 5L) || move !in -0.20..0.35) continue

                var score = 0
                score += when {
                    quoteDelta >= 50_000 -> 35
                    quoteDelta >= 20_000 -> 30
                    quoteDelta >= 8_000 -> 25
                    quoteDelta >= 3_000 -> 18
                    else -> 10
                }
                score += when {
                    tradeDelta >= 50 -> 30
                    tradeDelta >= 25 -> 25
                    tradeDelta >= 10 -> 20
                    tradeDelta >= 5 -> 14
                    else -> 8
                }
                // Reward price stability before a breakout.
                score += when {
                    move in -0.05..0.12 -> 20
                    move in -0.15..-0.05 || move in 0.12..0.25 -> 14
                    else -> 8
                }
                score += when {
                    dayVolume >= 10_000_000 -> 15
                    dayVolume >= 3_000_000 -> 12
                    dayVolume >= 1_000_000 -> 8
                    else -> 4
                }
                found.add(Signal(symbol, t.optString("c"), dayChange, dayVolume, tradeDelta, quoteDelta, move, score.coerceIn(0, 100)))
            }

            if (now - lastUiUpdate >= 60_000L) {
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
                // Lists refresh once per minute, so candidates must survive across refreshes.
                candidateTracks.entries.removeAll { now - it.value.lastSeen > 180_000L }
                val result = candidateTracks.values
                    .filter { it.hits >= 2 && it.signal.score >= 58 }
                    .sortedWith(compareByDescending<CandidateTrack> { it.signal.score }.thenByDescending { it.hits })
                    .take(10)
                    .map { it.signal }
                val risingResult = foundRising.distinctBy { it.symbol }
                    .sortedWith(compareByDescending<Signal> { it.candleScore }.thenByDescending { it.candleMove })
                    .take(10)
                main.post {
                    onUpdate(result, risingResult, liquidPairs)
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
    var risingSignals by remember { mutableStateOf<List<Signal>>(emptyList()) }
    var status by remember { mutableStateOf("Запускаем потоковый сканер…") }
    var token by remember { mutableStateOf(prefs.getString("bot_token", "") ?: "") }
    var chatId by remember { mutableStateOf(prefs.getString("chat_id", "") ?: "") }
    LaunchedEffect(token, chatId) {
        prefs.edit().putString("bot_token", token.trim()).putString("chat_id", chatId.trim()).apply()
    }
    var tracked by remember { mutableIntStateOf(0) }
    var telegramStatus by remember { mutableStateOf("") }
    var autoScan by remember { mutableStateOf(true) }
    val sent = remember { mutableStateMapOf<String, Long>() }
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
            onUpdate = { list, risingList, count ->
                signals = list
                risingSignals = risingList
                tracked = count
                val now = System.currentTimeMillis()
                list.filter { it.score >= 68 }.forEach { s ->
                    val previous = sent[s.symbol] ?: 0L
                    if (now - previous > 30 * 60 * 1000L) {
                        sent[s.symbol] = now
                        val msg = "⚡ PumpRadar — ранний кандидат\n${s.symbol}\nОценка ранней активности: ${s.score}/100\nИзменение за 5 сек: ${String.format(Locale.US, "%+.2f", s.move5s)}%\nОборот за окно: ${String.format(Locale.US, "%.0f", s.quote5s)} USDT\nСделок за окно: ${s.trades5s}\nЦена: ${s.price} USDT\nПроверь стакан и ликвидность вручную. Это не прогноз и не гарантия пампа."
                        if (latestToken.isNotBlank() && latestChatId.isNotBlank()) {
                            val t = latestToken.trim()
                            val c = latestChatId.trim()
                            scope.launch {
                                try { withContext(Dispatchers.IO) { sendTelegram(t, c, msg) } }
                                catch (e: Exception) { telegramStatus = "Ошибка Telegram: ${e.message}" }
                            }
                        }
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
            Text("0.5 • Binance Spot • обновление списков раз в минуту", color = Color.LightGray, fontSize = 12.sp)
            Spacer(Modifier.height(8.dp))
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(if (autoScan) "Мониторинг рынка включён" else "Мониторинг выключен", color = Color.LightGray, fontSize = 12.sp)
                Switch(checked = autoScan, onCheckedChange = { autoScan = it })
            }
            Text(status, color = Color(0xFFB9C7D5), fontSize = 11.sp)
            Text("Отслеживается пар: $tracked • кандидатов: ${signals.size}", color = Color(0xFF35D07F), fontSize = 11.sp)
            Spacer(Modifier.height(8.dp))
            Text("Ранние кандидаты • до 10 монет", color = Color.White, fontSize = 17.sp)
            LazyColumn(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(7.dp)) {
                items(signals, key = { it.symbol }) { s ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF151F2B)), shape = RoundedCornerShape(12.dp)) {
                        Column(Modifier.fillMaxWidth().padding(11.dp)) {
                            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Text(s.symbol, color = Color.White)
                                Text("Ранняя активность ${s.score}/100", color = if (s.score >= 75) Color(0xFF35D07F) else Color(0xFFFFC66D))
                            }
                            Text("Цена: ${s.price} USDT • 24ч: ${String.format(Locale.US, "%+.2f", s.dayChange)}%", color = Color.LightGray, fontSize = 11.sp)
                            Text("За ~5 сек: +${String.format(Locale.US, "%.0f", s.quote5s)} USDT оборота • ${s.trades5s} сделок • цена ${String.format(Locale.US, "%+.2f", s.move5s)}%", color = Color(0xFFB9C7D5), fontSize = 11.sp)
                            Text("Оборот 24ч: ${String.format(Locale.US, "%,.0f", s.dayVolume)} USDT. Проверь стакан, спред и новости.", color = Color.Gray, fontSize = 10.sp)
                        }
                    }
                }
            }
            Spacer(Modifier.height(8.dp))
            Text("Начали расти • до 10 монет", color = Color(0xFF35D07F), fontSize = 17.sp)
            LazyColumn(Modifier.weight(0.8f), verticalArrangement = Arrangement.spacedBy(7.dp)) {
                items(risingSignals, key = { "rise_" + it.symbol }) { s ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF183126)), shape = RoundedCornerShape(12.dp)) {
                        Column(Modifier.fillMaxWidth().padding(10.dp)) {
                            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Text(s.symbol, color = Color.White)
                                Text("Рост ${String.format(Locale.US, "%+.2f", s.candleMove)}%", color = Color(0xFF35D07F))
                            }
                            Text("Подтверждение: ${s.greenCandles} зелёных минутных свечей подряд • рост за серию ${String.format(Locale.US, "%+.2f", s.candleMove)}% • оценка ${s.candleScore}/100", color = Color.LightGray, fontSize = 11.sp)
                            Text("Оборот 24ч: ${String.format(Locale.US, "%,.0f", s.dayVolume)} USDT. Проверь спред и стакан.", color = Color.Gray, fontSize = 10.sp)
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
            Text("Списки обновляются раз в минуту. Для ранних кандидатов важны рост торговой активности и стабильная цена, без обязательного роста за 24ч на +5%. В разделе «Начали расти» нужны минимум 3 зелёные минутные свечи подряд и рост серии от +3%; рост +5%, +10% и выше также показывается. После запуска нужно время для накопления истории. Это фильтры активности, не гарантия дальнейшего роста. Приложение должно оставаться открытым.", color = Color(0xFFFFC66D), fontSize = 10.sp)
        }
    }
}
