package com.pumpradar

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import android.os.IBinder
import android.os.Handler
import android.os.Looper
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.input.PasswordVisualTransformation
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
    val candleScore: Int = 0,
    val move1m: Double = 0.0,
    val move3m: Double = 0.0,
    val volumeMultiplier: Double = 0.0,
    val breakout: Boolean = false,
    val stage: String = "EARLY"
)

private data class Sample(val time: Long, val price: Double, val quote: Double, val trades: Long)
private data class CandidateTrack(var signal: Signal, var hits: Int, var lastSeen: Long)

private object MarketState {
    var pumpSignals by mutableStateOf<List<Signal>>(emptyList())
    var longSignals by mutableStateOf<List<Signal>>(emptyList())
    var status by mutableStateOf("Ожидаем данные Binance…")
    var tracked by mutableIntStateOf(0)
    var intelResults by mutableStateOf<List<MarketIntel>>(emptyList())
}

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent { PumpRadarScreen() }
    }
}

private class MarketScanner(
    private val onUpdate: (List<Signal>, List<Signal>, Int) -> Unit,
    private val onStatus: (String) -> Unit,
    private val onSignal: (Signal) -> Unit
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
            val longFound = ArrayList<Signal>()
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
                // Keep only liquid USDT spot pairs; daily percentage change is NOT a filter.
                if (dayVolume < 1_000_000.0 || dayTrades < 500) {
                    candidateTracks.remove(symbol)
                    history.remove(symbol)
                    continue
                }
                liquidPairs++

                val price = t.optString("c").toDoubleOrNull() ?: continue
                if (price <= 0.0) continue

                val samples = history.getOrPut(symbol) { ArrayDeque() }
                samples.addLast(Sample(now, price, dayVolume, dayTrades))
                while (samples.isNotEmpty() && now - samples.first.time > 420_000L) samples.removeFirst()
                fun sampleAt(target: Long): Sample? = samples.lastOrNull { it.time <= target }
                val oneMin = sampleAt(now - 60_000L) ?: continue
                val threeMin = sampleAt(now - 180_000L) ?: continue
                val fiveMin = sampleAt(now - 300_000L) ?: samples.firstOrNull() ?: continue
                val quote1m = max(0.0, dayVolume - oneMin.quote)
                val quote5m = max(0.0, dayVolume - fiveMin.quote)
                val avgQuotePerMin = quote5m / max(1.0, (now - fiveMin.time) / 60_000.0)
                val volumeMultiplier = if (avgQuotePerMin > 0.0) quote1m / avgQuotePerMin else 0.0
                val move1m = (price / oneMin.price - 1.0) * 100.0
                val move3m = (price / threeMin.price - 1.0) * 100.0
                val thirtySec = sampleAt(now - 30_000L)
                val move30s = thirtySec?.let { (price / it.price - 1.0) * 100.0 } ?: 0.0
                val localHigh = samples.filter { it.time >= now - 180_000L && it.time < now - 2_000L }
                    .maxOfOrNull { it.price } ?: price
                val pullbackFromHigh = if (localHigh > 0.0) (price / localHigh - 1.0) * 100.0 else 0.0
                val breakout = price > localHigh
                // Reject exhausted moves: falling short-term momentum or a deep pullback from the recent high.
                val losingMomentum = move1m < -0.15 || move30s < -0.08 || pullbackFromHigh < -0.80
                if (losingMomentum) candidateTracks.remove(symbol)

                // Preliminary spot LONG ranking from public 24h ticker + short-term price/volume data.
                // Directional buyer/seller flow and news sentiment are not yet connected.
                val liquidityPoints = when {
                    dayVolume >= 50_000_000.0 -> 20
                    dayVolume >= 20_000_000.0 -> 17
                    dayVolume >= 10_000_000.0 -> 14
                    dayVolume >= 5_000_000.0 -> 11
                    dayVolume >= 2_000_000.0 -> 8
                    else -> 4
                }
                val activityPoints = when {
                    dayTrades >= 500_000 -> 15
                    dayTrades >= 200_000 -> 12
                    dayTrades >= 100_000 -> 9
                    dayTrades >= 30_000 -> 6
                    else -> 2
                }
                val trendPoints = when {
                    dayChange in 0.5..6.0 -> 15
                    dayChange > 6.0 && dayChange <= 10.0 -> 10
                    dayChange in 0.0..0.5 -> 8
                    dayChange < 0.0 && dayChange >= -1.5 -> 5
                    else -> 1
                }
                val momentumPoints = when {
                    move3m >= 0.2 && move3m <= 1.8 -> 15
                    move3m > 1.8 && move3m <= 3.0 -> 11
                    move3m > 0.0 -> 8
                    move3m >= -0.4 -> 5
                    else -> 1
                }
                val volumePoints = when {
                    volumeMultiplier >= 1.4 && volumeMultiplier <= 3.5 -> 15
                    volumeMultiplier > 3.5 -> 10
                    volumeMultiplier >= 1.0 -> 9
                    else -> 3
                }
                val overextensionPenalty = when {
                    dayChange > 15.0 || move3m > 5.0 -> 18
                    dayChange > 10.0 || move3m > 3.5 -> 10
                    else -> 0
                }
                val longScore = (liquidityPoints + activityPoints + trendPoints +
                    momentumPoints + volumePoints + 15 - overextensionPenalty).coerceIn(0, 100)

                // Long is an ENTRY signal, not a general popularity/liquidity ranking.
                // Exclude coins whose impulse is already extended or losing strength.
                val longEntryEligible = !losingMomentum &&
                    dayChange <= 12.0 &&
                    move1m in 0.20..1.30 &&
                    move30s >= 0.08 &&
                    move3m in 0.25..2.50 &&
                    volumeMultiplier in 1.8..5.5 &&
                    breakout &&
                    pullbackFromHigh >= -0.35
                if (longEntryEligible) {
                    val entryScore = (longScore + 8 +
                        (if (move1m >= 0.35 && move1m <= 0.90) 5 else 0) +
                        (if (volumeMultiplier in 2.0..4.0) 5 else 0)).coerceIn(1, 100)
                    longFound.add(Signal(
                        symbol, t.optString("c"), dayChange, dayVolume, dayTrades,
                        quote1m, move1m, entryScore, move1m, 0, entryScore,
                        move1m, move3m, volumeMultiplier, breakout, "LONG"
                    ))
                }

                // "Possible pump" means the move is starting now, not merely that it rose earlier.
                // Require positive 1m and 30s momentum, rising turnover, and limited retracement.
                val early = volumeMultiplier >= 2.0 && move1m in 0.20..1.30 &&
                    move30s >= 0.08 && pullbackFromHigh >= -0.35 &&
                    move3m in 0.0..2.5 && dayChange <= 12.0 && breakout
                val accelerating = volumeMultiplier >= 1.8 && move3m in 0.25..2.5 &&
                    move1m in 0.20..1.30 && move30s >= 0.08 &&
                    pullbackFromHigh >= -0.35 && dayChange <= 12.0 && breakout
                if (losingMomentum || (!early && !accelerating)) continue
                val confirmed = move3m >= 1.0 && move1m >= 0.4 &&
                    move30s >= 0.10 && volumeMultiplier >= 2.5 && breakout
                val volumeScore = (volumeMultiplier * 20.0 + max(0.0, move1m) * 8.0 +
                    max(0.0, move3m) * 4.0 + if (breakout) 10.0 else 0.0).toInt().coerceIn(1, 100)
                found.add(Signal(
                    symbol, t.optString("c"), dayChange, dayVolume,
                    dayTrades, quote1m, move1m, volumeScore,
                    move1m, 0, volumeScore, move1m, move3m, volumeMultiplier,
                    breakout, if (confirmed) "CONFIRMED" else "EARLY"
                ))
            }

            if (now - lastUiUpdate >= 1_000L) {
                lastUiUpdate = now
                // Require repeated ticker confirmation and retain candidates briefly to prevent list flicker.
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
                // Keep a signal visible briefly, but do not leave stale/finished pumps on screen.
                candidateTracks.entries.removeAll { now - it.value.lastSeen > 90_000L }
                val pumpResult = candidateTracks.values
                    .filter { it.hits >= 2 }
                    .sortedWith(compareByDescending<CandidateTrack> { it.signal.score }.thenByDescending { it.hits })
                    .take(20)
                    .map { it.signal }
                val longResult = longFound
                    .distinctBy { it.symbol }
                    .sortedByDescending { it.score }
                    .take(10)
                // Automatic Telegram alerts are emitted from the scanner; the service applies per-coin cooldown.
                (pumpResult + longResult).distinctBy { it.symbol to it.stage }.forEach { signal ->
                    if ((signal.stage == "LONG" && signal.score >= 50) ||
                        (signal.stage != "LONG" && signal.score >= 45)) onSignal(signal)
                }
                main.post {
                    onUpdate(pumpResult, longResult, liquidPairs)
                    onStatus("Binance live • USDT: $usdtPairs • ликвидных: $liquidPairs • кадров: $receivedFrames")
                }
            }
        } catch (e: Exception) {
            main.post { onStatus("Ошибка обработки данных Binance: ${e.message ?: "неизвестный формат"}") }
        }
    }
}

class MarketMonitorService : Service() {
    private var scanner: MarketScanner? = null
    private val intelAnalyzer = MarketIntelAnalyzer()
    @Volatile private var lastIntelPoll = 0L
    private val alertCooldownMs = 10 * 60 * 1000L

    private fun sendSignalAlert(signal: Signal) {
        val prefs = getSharedPreferences("pump_radar_settings", Context.MODE_PRIVATE)
        val token = prefs.getString("bot_token", "").orEmpty().trim()
        val chatId = prefs.getString("chat_id", "").orEmpty().trim()
        if (token.isBlank() || chatId.isBlank()) return

        val now = System.currentTimeMillis()
        val key = "alert_${signal.symbol}_${signal.stage}"
        val previous = prefs.getLong(key, 0L)
        if (now - previous < alertCooldownMs) return
        prefs.edit().putLong(key, now).apply()

        val kind = if (signal.stage == "LONG") "ПЕРСПЕКТИВНЫЙ LONG" else "ВОЗМОЖНЫЙ ПАМП"
        val message = buildString {
            appendLine("🔎 PumpRadar • $kind")
            appendLine("Монета: ${signal.symbol}")
            appendLine("Оценка: ${signal.score}/100")
            appendLine("Цена: ${signal.price} USDT")
            appendLine("Изменение 1м: ${String.format(Locale.US, "%+.2f", signal.move1m)}% • 3м: ${String.format(Locale.US, "%+.2f", signal.move3m)}%")
            appendLine("Объём: ${String.format(Locale.US, "%.1f", signal.volumeMultiplier)}× среднего")
            appendLine("Оборот 24ч: ${String.format(Locale.US, "%,.0f", signal.dayVolume)} USDT")
            appendLine("Стадия: ${signal.stage}")
            append("Сигнал аналитический, не гарантия роста. Проверь график и риск перед входом.")
        }
        Thread {
            try {
                sendTelegram(token, chatId, message)
            } catch (e: Exception) {
                android.util.Log.e("PumpRadar", "Telegram alert failed: ${e.message}")
                prefs.edit().putLong(key, previous).apply()
            }
        }.start()
    }

    override fun onCreate() {
        super.onCreate()
        val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            manager.createNotificationChannel(
                NotificationChannel(CHANNEL_ID, "PumpRadar мониторинг", NotificationManager.IMPORTANCE_LOW)
            )
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val notification = Notification.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .setContentTitle("PumpRadar работает")
            .setContentText("Сканирование Binance Spot продолжается в фоне")
            .setOngoing(true)
            .setCategory(Notification.CATEGORY_SERVICE)
            .build()
        startForeground(NOTIFICATION_ID, notification)

        if (scanner == null) {
            scanner = MarketScanner(
                onUpdate = { pumps, longs, count ->
                    MarketState.pumpSignals = pumps
                    MarketState.longSignals = longs
                    MarketState.tracked = count
                    val now = System.currentTimeMillis()
                    if (now - lastIntelPoll >= 90_000L) {
                        lastIntelPoll = now
                        val symbols = (pumps + longs).map { it.symbol }.distinct().take(8)
                        if (symbols.isNotEmpty()) Thread {
                            val results = intelAnalyzer.analyze(symbols)
                            MarketState.intelResults = results
                        }.start()
                    }
                },
                onStatus = { MarketState.status = it },
                onSignal = { signal -> sendSignalAlert(signal) }
            ).also { it.start() }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        scanner?.stop()
        scanner = null
        MarketState.status = "Мониторинг остановлен."
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    companion object {
        private const val CHANNEL_ID = "pumpradar_monitor"
        private const val NOTIFICATION_ID = 4101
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
private fun SignalCard(s: Signal) {
    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF151F2B)), shape = RoundedCornerShape(12.dp)) {
        Column(Modifier.fillMaxWidth().padding(10.dp)) {
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(s.symbol, color = Color.White)
                Text("Сила: ${s.score}/100", color = if (s.stage == "CONFIRMED") Color(0xFF35D07F) else Color(0xFFFFC66D))
            }
            Text("Цена: ${s.price} USDT • 1м: ${String.format(Locale.US, "%+.2f", s.move1m)}% • 3м: ${String.format(Locale.US, "%+.2f", s.move3m)}%", color = Color.LightGray, fontSize = 11.sp)
            Text("Объём 1м: ${String.format(Locale.US, "%.1f", s.volumeMultiplier)}× среднего • пробой: ${if (s.breakout) "да" else "нет"}", color = Color(0xFFB9C7D5), fontSize = 11.sp)
            Text("Оборот 24ч: ${String.format(Locale.US, "%,.0f", s.dayVolume)} USDT", color = Color.Gray, fontSize = 10.sp)
        }
    }
}

@Composable
fun PumpRadarScreen() {
    val context = LocalContext.current
    val pumpSignals = MarketState.pumpSignals
    val longSignals = MarketState.longSignals
    val status = MarketState.status
    val tracked = MarketState.tracked
    val intelResults = MarketState.intelResults
    var autoScan by remember { mutableStateOf(true) }
    val prefs = remember { context.getSharedPreferences("pump_radar_settings", Context.MODE_PRIVATE) }
    var telegramToken by remember { mutableStateOf(prefs.getString("bot_token", "") ?: "") }
    var telegramChatId by remember { mutableStateOf(prefs.getString("chat_id", "") ?: "") }
    var telegramStatus by remember { mutableStateOf("Telegram ещё не проверен") }
    val scope = rememberCoroutineScope()
    val notificationPermission = rememberLauncherForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { granted ->
        if (!granted) telegramStatus = "Разреши уведомления Android, чтобы видеть работу службы."
    }

    LaunchedEffect(Unit) {
        if (Build.VERSION.SDK_INT >= 33 &&
            context.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            notificationPermission.launch(Manifest.permission.POST_NOTIFICATIONS)
        }
    }
    LaunchedEffect(autoScan) {
        val serviceIntent = Intent(context, MarketMonitorService::class.java)
        if (autoScan) {
            if (Build.VERSION.SDK_INT >= 26) context.startForegroundService(serviceIntent)
            else context.startService(serviceIntent)
        } else {
            context.stopService(serviceIntent)
        }
    }

    MaterialTheme(colorScheme = darkColorScheme(
        primary = Color(0xFF35D07F), background = Color(0xFF0B1118),
        surface = Color(0xFF151F2B), onSurface = Color(0xFFE8F0F7)
    )) {
        Column(Modifier.fillMaxSize().background(Color(0xFF0B1118)).verticalScroll(rememberScrollState()).padding(14.dp)) {
            Text("PUMP RADAR", fontSize = 26.sp, color = Color(0xFF35D07F))
            Text("1.1 • Binance Spot • order flow + news • фон", color = Color.LightGray, fontSize = 12.sp)
            Spacer(Modifier.height(8.dp))
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(if (autoScan) "Мониторинг рынка включён" else "Мониторинг выключен", color = Color.LightGray, fontSize = 12.sp)
                Switch(checked = autoScan, onCheckedChange = { autoScan = it })
            }
            Text(status, color = Color(0xFFB9C7D5), fontSize = 11.sp)
            Text("Отслеживается пар: $tracked • кандидатов: ${pumpSignals.size}", color = Color(0xFF35D07F), fontSize = 11.sp)
            Spacer(Modifier.height(8.dp))
            val earlySignals = pumpSignals.filter { it.stage == "EARLY" }
            val confirmedSignals = pumpSignals.filter { it.stage == "CONFIRMED" }
            Text("ВОЗМОЖНЫЙ ПАМП • ${pumpSignals.size}", color = Color(0xFFFFC66D), fontSize = 17.sp)
            Column(verticalArrangement = Arrangement.spacedBy(7.dp)) {
                (earlySignals + confirmedSignals).forEach { s -> SignalCard(s) }
            }
            Spacer(Modifier.height(6.dp))
            Text("ПЕРСПЕКТИВНЫЙ LONG • ${longSignals.size}", color = Color(0xFF35D07F), fontSize = 17.sp)
            Column(verticalArrangement = Arrangement.spacedBy(7.dp)) {
                longSignals.forEach { s -> SignalCard(s) }
            }
            Spacer(Modifier.height(8.dp))
            Text("ПОТОК ПОКУПОК / ПРОДАЖ И НОВОСТИ", color = Color(0xFF65B9FF), fontSize = 16.sp)
            Text("Публичные агрегированные сделки Binance (последние до 300 сделок на монету) + заголовки CoinDesk и Cointelegraph RSS. Проверка примерно раз в 90 секунд.", color = Color.LightGray, fontSize = 10.sp)
            if (intelResults.isEmpty()) {
                Text("Ожидаем кандидатов для проверки потока и новостей…", color = Color.Gray, fontSize = 11.sp)
            } else {
                intelResults.forEach { item ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF151F2B))) {
                        Column(Modifier.fillMaxWidth().padding(10.dp)) {
                            Text(item.symbol, color = Color.White)
                            Text("Покупатели-агрессоры: ${String.format(Locale.US, "%.1f", item.buyRatio * 100)}% • продавцы-агрессоры: ${String.format(Locale.US, "%.1f", (1.0 - item.buyRatio) * 100)}%", color = if (item.buyRatio >= 0.55) Color(0xFF35D07F) else if (item.buyRatio <= 0.45) Color(0xFFFF8B8B) else Color.LightGray, fontSize = 11.sp)
                            Text("Оборот покупок: ${String.format(Locale.US, "%.0f", item.buyQuote)} USDT • продаж: ${String.format(Locale.US, "%.0f", item.sellQuote)} USDT • сделок: ${item.tradeCount}", color = Color.LightGray, fontSize = 10.sp)
                            Text("Совпадений в новостях: ${item.newsCount} • тональность по ключевым словам: ${if (item.sentiment > 0) "позитивная" else if (item.sentiment < 0) "негативная" else "нейтральная / неясная"}", color = Color(0xFFB9C7D5), fontSize = 10.sp)
                            item.headlines.take(3).forEach { headline -> Text("• $headline", color = Color.Gray, fontSize = 10.sp) }
                        }
                    }
                }
            }
            Spacer(Modifier.height(8.dp))
            Text("TELEGRAM • проверка связи", color = Color.White, fontSize = 15.sp)
            OutlinedTextField(
                value = telegramToken, onValueChange = { telegramToken = it },
                label = { Text("Bot Token") }, singleLine = true,
                visualTransformation = PasswordVisualTransformation(),
                modifier = Modifier.fillMaxWidth()
            )
            OutlinedTextField(
                value = telegramChatId, onValueChange = { telegramChatId = it },
                label = { Text("Chat ID") }, singleLine = true,
                modifier = Modifier.fillMaxWidth()
            )
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                Button(
                    modifier = Modifier.weight(1f),
                    onClick = {
                        prefs.edit().putString("bot_token", telegramToken.trim())
                            .putString("chat_id", telegramChatId.trim()).apply()
                        telegramStatus = "Настройки сохранены на телефоне."
                    }
                ) { Text("СОХРАНИТЬ") }
                Button(
                    modifier = Modifier.weight(1f),
                    enabled = telegramToken.isNotBlank() && telegramChatId.isNotBlank(),
                    onClick = {
                        telegramStatus = "Отправляем тестовое сообщение…"
                        scope.launch {
                            telegramStatus = withContext(Dispatchers.IO) {
                                try {
                                    sendTelegram(
                                        telegramToken.trim(), telegramChatId.trim(),
                                        "✅ PumpRadar: тест Telegram успешен. Binance Spot мониторинг работает."
                                    )
                                } catch (e: Exception) {
                                    "Ошибка Telegram: ${e.message ?: "неизвестная ошибка"}"
                                }
                            }
                        }
                    }
                ) { Text("ПРОВЕРИТЬ") }
            }
            Text(telegramStatus, color = Color(0xFFB9C7D5), fontSize = 11.sp)
            Text("Поток показывает долю агрессивных покупок/продаж только в последних полученных сделках, а не весь рынок. Новости ищутся по тикеру в двух RSS-источниках; совпадение не доказывает влияние новости на цену. Данные могут быть неполными, сигналы не являются гарантией роста.", color = Color(0xFFFFC66D), fontSize = 10.sp)
        }
    }
}
