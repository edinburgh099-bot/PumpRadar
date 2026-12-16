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
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder

data class Coin(val symbol: String, val price: String, val change: Double, val volume: Double, val trades: Long)

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent { PumpRadarScreen() }
    }
}

@Composable
fun PumpRadarScreen() {
    val scope = rememberCoroutineScope()
    var coins by remember { mutableStateOf<List<Coin>>(emptyList()) }
    var loading by remember { mutableStateOf(false) }
    var status by remember { mutableStateOf("Нажмите «Обновить», чтобы проверить рынок Binance Spot.") }
    var token by remember { mutableStateOf("") }
    var chatId by remember { mutableStateOf("") }
    var threshold by remember { mutableStateOf("5") }

    fun refresh() {
        scope.launch {
            loading = true
            status = "Получаем публичные данные Binance…"
            try {
                val result = withContext(Dispatchers.IO) {
                    val conn = URL("https://api.binance.com/api/v3/ticker/24hr").openConnection() as HttpURLConnection
                    conn.connectTimeout = 12000
                    conn.readTimeout = 12000
                    try {
                        val arr = JSONArray(conn.inputStream.bufferedReader().use { it.readText() })
                        val list = mutableListOf<Coin>()
                        for (i in 0 until arr.length()) {
                            val o = arr.getJSONObject(i)
                            val s = o.optString("symbol")
                            if (!s.endsWith("USDT")) continue
                            val qv = o.optDouble("quoteVolume", 0.0)
                            val trades = o.optLong("count", 0)
                            val change = o.optDouble("priceChangePercent", 0.0)
                            if (qv < 500000 || trades < 500) continue
                            list.add(Coin(s, o.optString("lastPrice"), change, qv, trades))
                        }
                        list.sortedByDescending { it.change }.take(30)
                    } finally { conn.disconnect() }
                }
                coins = result
                status = "Обновлено. Показаны до 30 USDT-пар с объёмом от 500 000 USDT и 500 сделок за 24 ч. Это предварительный фильтр, не прогноз пампа."
            } catch (e: Exception) {
                status = "Не удалось получить данные: ${e.message ?: "проверьте интернет"}"
            } finally { loading = false }
        }
    }

    fun sendTelegram(message: String) {
        if (token.isBlank() || chatId.isBlank()) { status = "Для Telegram укажите токен бота и Chat ID."; return }
        scope.launch {
            try {
                withContext(Dispatchers.IO) {
                    val body = "chat_id=${URLEncoder.encode(chatId, "UTF-8")}&text=${URLEncoder.encode(message, "UTF-8")}"
                    val c = URL("https://api.telegram.org/bot$token/sendMessage").openConnection() as HttpURLConnection
                    c.requestMethod = "POST"; c.doOutput = true
                    c.setRequestProperty("Content-Type", "application/x-www-form-urlencoded")
                    c.outputStream.use { it.write(body.toByteArray()) }
                    val code = c.responseCode
                    c.disconnect()
                    if (code !in 200..299) throw Exception("Telegram HTTP $code")
                }
                status = "Тестовое сообщение отправлено в Telegram."
            } catch (e: Exception) { status = "Ошибка Telegram: ${e.message}" }
        }
    }

    MaterialTheme(colorScheme = darkColorScheme(
        primary = Color(0xFF35D07F), background = Color(0xFF0B1118),
        surface = Color(0xFF151F2B), onSurface = Color(0xFFE8F0F7)
    )) {
        Column(Modifier.fillMaxSize().background(Color(0xFF0B1118)).padding(16.dp)) {
            Text("PUMP RADAR", fontSize = 26.sp, color = Color(0xFF35D07F))
            Text("Ранний мониторинг рынка • Binance Spot", color = Color.LightGray, fontSize = 13.sp)
            Spacer(Modifier.height(14.dp))
            Button(onClick = { refresh() }, enabled = !loading, modifier = Modifier.fillMaxWidth()) {
                Text(if (loading) "Загрузка…" else "Обновить рынок")
            }
            Spacer(Modifier.height(8.dp))
            Text(status, color = Color.LightGray, fontSize = 12.sp)
            Spacer(Modifier.height(12.dp))
            Text("Кандидаты USDT", color = Color.White, fontSize = 18.sp)
            LazyColumn(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                items(coins) { coin ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color(0xFF151F2B)), shape = RoundedCornerShape(12.dp)) {
                        Column(Modifier.fillMaxWidth().padding(12.dp)) {
                            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Text(coin.symbol, color = Color.White)
                                Text(String.format("%+.2f%%", coin.change), color = if (coin.change >= 0) Color(0xFF35D07F) else Color(0xFFFF6B6B))
                            }
                            Text("Цена: ${coin.price} USDT", color = Color.LightGray, fontSize = 12.sp)
                            Text("Объём 24ч: ${String.format("%,.0f", coin.volume)} USDT • Сделок: ${coin.trades}", color = Color.Gray, fontSize = 11.sp)
                        }
                    }
                }
            }
            Spacer(Modifier.height(8.dp))
            Text("Telegram уведомления", color = Color.White, fontSize = 18.sp)
            OutlinedTextField(token, { token = it }, label = { Text("Bot Token") }, singleLine = true, modifier = Modifier.fillMaxWidth())
            OutlinedTextField(chatId, { chatId = it }, label = { Text("Chat ID") }, singleLine = true, modifier = Modifier.fillMaxWidth())
            Button(onClick = { sendTelegram("PumpRadar: тест связи. Уведомления включены.") }, modifier = Modifier.fillMaxWidth()) {
                Text("Отправить тест в Telegram")
            }
            Text("Важно: приложение пока использует 24-часовые данные для первичного отбора. Оно не гарантирует обнаружение пампа заранее и не торгует автоматически. Не вводите API-ключи Binance.", color = Color(0xFFFFC66D), fontSize = 11.sp)
        }
    }
}
