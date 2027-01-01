package recloudstream

import android.content.SharedPreferences
import android.util.Log
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.lagradost.cloudstream3.Actor
import com.lagradost.cloudstream3.ActorData
import com.lagradost.cloudstream3.CommonActivity
import com.lagradost.cloudstream3.DubStatus
import com.lagradost.cloudstream3.ErrorLoadingException
import com.lagradost.cloudstream3.HomePageResponse
import com.lagradost.cloudstream3.LoadResponse
import com.lagradost.cloudstream3.LoadResponse.Companion.addTrailer
import com.lagradost.cloudstream3.MainAPI
import com.lagradost.cloudstream3.MainPageData
import com.lagradost.cloudstream3.MainPageRequest
import com.lagradost.cloudstream3.Score
import com.lagradost.cloudstream3.SearchResponse
import com.lagradost.cloudstream3.ShowStatus
import com.lagradost.cloudstream3.SubtitleFile
import com.lagradost.cloudstream3.TvType
import com.lagradost.cloudstream3.addDubStatus
import com.lagradost.cloudstream3.app
import com.lagradost.cloudstream3.mainPageOf
import com.lagradost.cloudstream3.network.CloudflareKiller
import com.lagradost.cloudstream3.newAnimeLoadResponse
import com.lagradost.cloudstream3.newAnimeSearchResponse
import com.lagradost.cloudstream3.newEpisode
import com.lagradost.cloudstream3.newHomePageResponse
import com.lagradost.cloudstream3.newSubtitleFile
import com.lagradost.cloudstream3.WatchProgressListener
import com.lagradost.cloudstream3.utils.ExtractorLink
import com.lagradost.cloudstream3.utils.ExtractorLinkType
import com.lagradost.cloudstream3.utils.Qualities
import com.lagradost.cloudstream3.utils.loadExtractor
import com.lagradost.cloudstream3.utils.newExtractorLink
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Interceptor
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.ResponseBody
import okhttp3.ResponseBody.Companion.toResponseBody
import java.io.IOException
import java.net.InetAddress
import java.net.URLEncoder
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

internal val sharedJsonMapper: ObjectMapper by lazy {
    jacksonObjectMapper().apply {
        configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
    }
}

private val mapper: ObjectMapper get() = sharedJsonMapper
private val MEDIA_TYPE_JSON = "application/json".toMediaTypeOrNull()

// SỬA LỖI (structured concurrency): trong Kotlin coroutines, CancellationException LÀ
// một subtype của Exception. Các khối "catch (e: Exception) { /* nuốt lỗi */ }" nằm bên
// trong những coroutine có thể bị hủy (vd. bên trong withTimeoutOrNull(), hoặc bên trong
// awaitAll() nơi 1 sibling lỗi sẽ hủy các sibling còn lại) trước đây vô tình bắt luôn cả
// CancellationException, khiến việc hủy coroutine bị "nuốt" thay vì lan truyền tiếp như
// cơ chế hủy chuẩn của coroutine yêu cầu. Hậu quả cụ thể: withTimeoutOrNull(25_000) ở
// loadLinks() có thể KHÔNG thực sự dừng được task con (vd. HydraxExtractor.getLinks())
// nếu công việc bên trong tự bắt hết Exception bao gồm cả tín hiệu hủy — task tiếp tục
// chạy ngầm tốn mạng/CPU dù bên ngoài coi như đã "hết giờ". Dùng hàm helper này ở mọi
// nơi cần bắt lỗi rộng nhưng phải cho tín hiệu hủy đi qua nguyên vẹn.
private suspend inline fun <T> catchNonCancellation(block: () -> T, onError: (Exception) -> T): T {
    return try {
        block()
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        currentCoroutineContext().ensureActive()
        onError(e)
    }
}

private fun toJson(value: Any?): String {
    return try {
        mapper.writeValueAsString(value)!!
    } catch (e: Exception) {
        value.toString()
    }
}

// HIỆU NĂNG: Log.d/Log.w của Android build chuỗi thông điệp NGAY LẬP TỨC (string
// interpolation, thường ghép hàng chục biến mỗi dòng ở file này) trước khi kiểm tra
// xem log có thực sự được ghi ra hay không — tốn CPU dù build release lọc bỏ log debug
// ở tầng logger. getVideoInterceptor() chạy trên MỌI segment video tải về trong lúc
// phát (có thể hàng trăm lần/phút với bitrate cao chia segment nhỏ), nên đây là hot
// path đáng kể nhất trong toàn bộ plugin. Dùng logD/logW với lambda để chuỗi chỉ được
// build khi Log.isLoggable(tag, level) trả về true.
private val FIRST_INT_REGEX = Regex("\\d+")

/** Pure helper: extracts the first integer (e.g. "12/24" -> 12, "Tập 5" -> 5). */
internal fun firstIntOrNull(str: String?): Int? =
    str?.let { FIRST_INT_REGEX.find(it)?.value?.toIntOrNull() }

/**
 * Pure helper: resolves a displayable positive episode count for cards.
 * - Never emits `0` (hides broken "Sub 0" badges).
 * - If `currentEpisode` is explicitly `"0"` (0 episodes uploaded), returns `null` rather than
 *   misleadingly falling back to `totalEpisodes`.
 */
internal fun resolveEpisodeCount(currentEpisode: String?, totalEpisodes: String?): Int? {
    if (!currentEpisode.isNullOrBlank()) {
        val cur = firstIntOrNull(currentEpisode)
        return cur?.takeIf { it > 0 }
    }
    return firstIntOrNull(totalEpisodes)?.takeIf { it > 0 }
}

/** Pure helper: extracts a plausible 4-digit release year from `year` or ISO `aired_from`. */
internal fun parseYear(year: String?, airedFrom: String?): Int? {
    val direct = year?.trim()?.toIntOrNull()
    if (direct != null && direct in 1900..2100) return direct
    val fromIso = airedFrom?.trim()?.take(4)?.toIntOrNull()
    return fromIso?.takeIf { it in 1900..2100 }
}

/** Pure helper: parses stream quality label (e.g. "1080p", "FHD", "720p", "HD") to height int, or null if unknown. */
internal fun parseStreamQuality(quality: String?): Int? {
    if (quality.isNullOrBlank()) return null
    val lower = quality.trim().lowercase(Locale.ROOT)
    val digits = firstIntOrNull(lower)
    if (digits != null && digits >= 144) return digits
    return when {
        lower.contains("4k") || lower.contains("uhd") -> 2160
        lower.contains("fhd") || lower.contains("full hd") -> 1080
        lower.contains("hd") -> 720
        lower.contains("sd") -> 480
        else -> null
    }
}

/** Pure helper: normalizes API status string to "ongoing", "completed", or null (leaves Upcoming null). */
internal fun normalizeShowStatus(status: String?): String? = when (status?.trim()?.lowercase(Locale.ROOT)) {
    "ongoing", "currently airing", "airing" -> "ongoing"
    "completed", "finished", "finished airing" -> "completed"
    else -> null
}

private const val TS_PACKET_SIZE = 188
private const val TS_MIN_SYNC_LEN = TS_PACKET_SIZE * 3

/** Pure helper: O(1) verification that 3 consecutive MPEG-TS sync bytes (0x47) exist at [offset]. */
internal fun hasValidTsSyncAt(data: ByteArray, validLen: Int, offset: Int): Boolean {
    if (offset < 0 || offset + TS_PACKET_SIZE * 2 >= validLen || offset + TS_PACKET_SIZE * 2 >= data.size) {
        return false
    }
    return data[offset] == 0x47.toByte() &&
        data[offset + TS_PACKET_SIZE] == 0x47.toByte() &&
        data[offset + TS_PACKET_SIZE * 2] == 0x47.toByte()
}

/** Pure helper: returns true for transient HTTP codes worth one fast retry on idempotent GETs. */
internal fun isTransientHttpCode(code: Int): Boolean =
    code == 429 || code == 502 || code == 503 || code == 504

/**
 * Pure helper: triggers zero-latency next-episode preload once playback crosses 85% of a real
 * episode (>= 60s), covering ending skips (~88-90%) and full ending playback cleanly.
 */
internal fun shouldPreloadNextEpisode(positionMs: Long, durationMs: Long): Boolean {
    if (durationMs < 60_000L || durationMs > Long.MAX_VALUE / 100L || positionMs <= 0L) return false
    return positionMs >= (durationMs * 85L) / 100L
}

/**
 * Pure helper: triggers a lightweight seg0 cache-eviction refresh once playback crosses 94%
 * of a real episode (>= 60s), ensuring auto-advance at 100% still hits RAM even on low-RAM TVs
 * where ending playback evicted the 85%-preloaded seg0 from LRU.
 */
internal fun shouldRefreshNextEpisodeSegment(positionMs: Long, durationMs: Long): Boolean {
    if (durationMs < 60_000L || durationMs > Long.MAX_VALUE / 100L || positionMs <= 0L) return false
    return positionMs >= (durationMs * 94L) / 100L
}

/** Pure helper: computes epoch-ms token expiry from server `expires_in` seconds, or `0L` if unknown. */
internal fun computeTokenExpiryMs(nowMs: Long, expiresInSec: Long?): Long {
    if (expiresInSec == null || expiresInSec <= 0L) return 0L
    val deltaMs = expiresInSec.coerceAtMost(86_400L * 30L) * 1000L
    return nowMs + deltaMs
}

/** Pure helper: returns true when a known token expiry is within [leadMs] (default 90s) or already past. */
internal fun shouldProactivelyRefreshToken(
    nowMs: Long,
    expiresAtMs: Long,
    leadMs: Long = 90_000L
): Boolean = expiresAtMs > 0L && nowMs + leadMs >= expiresAtMs

/**
 * Pure zero-reflection parser for episode data payloads (`"123"` or `"[123,456]"`).
 * Avoids Jackson `TypeReference` + reflection allocations on every `onWatchProgress` tick and `loadLinks`.
 */
internal fun parseEpisodeIds(data: String): List<Int>? {
    val trimmed = data.trim()
    if (trimmed.isEmpty()) return null
    if (trimmed[0] != '[') {
        val single = trimmed.toIntOrNull() ?: return null
        return listOf(single)
    }
    if (trimmed[trimmed.length - 1] != ']') return null
    val out = ArrayList<Int>(4)
    var i = 1
    val end = trimmed.length - 1
    while (i < end) {
        while (i < end && (trimmed[i] == ' ' || trimmed[i] == ',' || trimmed[i] == '\t' || trimmed[i] == '\n' || trimmed[i] == '\r')) {
            i++
        }
        if (i >= end) break
        val start = i
        if (trimmed[i] == '-') i++
        while (i < end && trimmed[i] in '0'..'9') i++
        if (i == start || (i == start + 1 && trimmed[start] == '-')) return null
        val value = trimmed.substring(start, i).toIntOrNull() ?: return null
        out.add(value)
    }
    return out
}

/** Pure zero-allocation parser returning the first episode ID from `"123"` or `"[123,456]"`. */
internal fun parseFirstEpisodeId(data: String): Int? {
    val trimmed = data.trim()
    if (trimmed.isEmpty()) return null
    if (trimmed[0] != '[') return trimmed.toIntOrNull()
    if (trimmed[trimmed.length - 1] != ']') return null
    var i = 1
    val end = trimmed.length - 1
    while (i < end && (trimmed[i] == ' ' || trimmed[i] == '\t' || trimmed[i] == '\n' || trimmed[i] == '\r')) i++
    if (i >= end) return null
    val start = i
    if (trimmed[i] == '-') i++
    while (i < end && trimmed[i] in '0'..'9') i++
    if (i == start || (i == start + 1 && trimmed[start] == '-')) return null
    if (i < end && trimmed[i] != ',' && trimmed[i] != ' ' && trimmed[i] != '\t' && trimmed[i] != '\n' && trimmed[i] != '\r') {
        return null
    }
    return trimmed.substring(start, i).toIntOrNull()
}

/** Pure helper: finds the first valid MPEG-TS sync offset (3 consecutive 0x47 bytes spaced 188B apart). */
internal fun findMpegTsOffset(data: ByteArray): Int {
    if (data.size < TS_MIN_SYNC_LEN) return -1

    val lastValidIndex = data.size - TS_MIN_SYNC_LEN
    for (i in 0..lastValidIndex) {
        if (hasValidTsSyncAt(data, data.size, i)) {
            return i
        }
    }
    return -1
}

private inline fun logD(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.DEBUG)) Log.d(tag, message())
}

private inline fun logW(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.WARN)) Log.w(tag, message())
}

class Anime47Provider : MainAPI(), WatchProgressListener {

    // TAG dùng để lọc log riêng cho provider này, vd:
    //   adb logcat -s Anime47Provider:V
    private val TAG = "Anime47Provider"

    override var mainUrl = "https://anime47.best"
    // Domain API hay đổi (anime47.love đã chết/không phản hồi -> app treo 120s rồi báo
    // "Timed out waiting for 120000 ms"). Bản .cs3 chạy được dùng animevui.com làm domain
    // mặc định, thử lần lượt các domain dự phòng, và nếu không domain nào dùng được thì
    // tự dò từ file JS của site. Port lại từ bản dịch ngược Anime47_5.cs3.
    private val apiBaseUrl = "https://animevui.com/api"
    private val apiBaseMutex = Mutex()
    @Volatile private var resolvedApiBase: String? = null
    @Volatile private var siteFallbackAttempted: Boolean = false

    /**
     * Zero-RTT cold start: uses `apiBaseUrl` immediately without wasting a blocking 45 KB probe
     * round-trip on startup; falls back to auto-detecting the API domain from site JS lazily only
     * if a real API request hits an I/O failure.
     */
    private fun apiBase(): String = resolvedApiBase ?: apiBaseUrl

    private suspend fun recoverApiBaseFromSite(failedBase: String): String? {
        if (siteFallbackAttempted) return null
        return apiBaseMutex.withLock {
            val current = resolvedApiBase
            if (current != null && current != failedBase) return@withLock current
            if (siteFallbackAttempted) return@withLock null
            siteFallbackAttempted = true
            val detected = detectApiBaseFromSite()
            if (detected != null && detected != failedBase) {
                logD(TAG) { "API base fallback detected from site = $detected" }
                resolvedApiBase = detected
                detected
            } else {
                null
            }
        }
    }

    private suspend fun detectApiBaseFromSite(): String? {
        return try {
            val html = app.get(mainUrl, interceptor = interceptor, timeout = 15).text
            val jsPath = apiJsPathRegex.find(html)?.value ?: return null
            val js = app.get(mainUrl + jsPath, interceptor = interceptor, timeout = 15).text
            apiUrlRegex.find(js)?.value
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            null
        }
    }
    override var name = "Anime47"
    override val hasMainPage = true
    override var lang = "vi"
    override val hasDownloadSupport = true
    override val supportedTypes = setOf(TvType.Anime, TvType.Cartoon)

    private val interceptor by lazy { CloudflareKiller() }

    // HIỆU NĂNG: scope nền riêng (SupervisorJob + IO dispatcher) cho các tác vụ
    // "best effort", không ảnh hưởng tới nội dung chính (điểm danh, lưu lịch sử xem).
    // SupervisorJob đảm bảo lỗi ở 1 tác vụ nền không hủy các tác vụ nền khác. Dùng scope
    // độc lập với coroutine gọi getMainPage()/loadLinks() (thay vì coroutineScope { } lồng
    // vào request chính) để việc launch những tác vụ này KHÔNG bắt request chính phải chờ
    // chúng hoàn thành trước khi trả kết quả — true fire-and-forget.
    private val backgroundScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    internal fun close() {
        runCatching { backgroundScope.cancel() }
    }

    // SỬA LỖI (race condition + đăng xuất không hoàn toàn): trước đây cachedToken là
    // "var" thường thuộc riêng instance, được đọc ở ensureToken() và ghi/null-hoá ở
    // fetchApi() (dòng "cachedToken = null") mà KHÔNG qua tokenMutex. Khi loadLinks()
    // chạy song song nhiều episode (mỗi cái tự gọi fetchApi() -> có thể tự phát hiện
    // token cũ hết hạn), nhiều coroutine có thể đồng thời set cachedToken = null ngay
    // sau khi một coroutine khác vừa login lại thành công và set token mới -> token mới
    // bị ghi đè về null, gây login lại thừa liên tục, tốn round-trip mạng.
    //
    // Đồng thời, vì token trước đây chỉ nằm trong biến instance, thao tác "Xóa thông
    // tin đăng nhập" ở màn hình cài đặt (1 class hoàn toàn tách biệt) không có cách nào
    // vô hiệu hoá được token đang cache trong provider đang chạy — tài khoản coi như
    // chưa thực sự đăng xuất khỏi phiên hiện tại. Nay dùng chung AtomicReference cấp
    // companion (Session.sharedCachedToken): vừa đọc/ghi an toàn giữa nhiều coroutine,
    // vừa cho phép Settings gọi Session.invalidateCachedSession() để đăng xuất ngay lập
    // tức instance provider đang chạy mà không cần giữ tham chiếu tới nó.
    private var cachedToken: String?
        get() = Session.sharedCachedToken.get()
        set(value) = Session.sharedCachedToken.set(value)

    // ===================== DCC: điểm danh & lưu lịch sử xem =====================
    // Xác nhận qua DevTools (bắt request thật của web anime47.love):
    //  - Điểm danh hằng ngày: gọi GET "$apiBaseUrl/dcc/info" một lần mỗi session
    //    (lần đầu getMainPage được gọi), tương đương hành vi "mở web/app" của user
    //    thật. Server tự xử lý điểm danh phía họ khi phát hiện phiên truy cập mới.
    //  - Lưu lịch sử xem: gọi POST "$apiBaseUrl/profile/history/mark-episode" với
    //    body {"episode_id": <id>} khi user mở 1 tập và lấy được link phát. Đây là
    //    hành vi thật (tương ứng "user đã mở tập này ra xem"), phản ánh đúng sự thật
    //    về phía app, không giả lập gì thêm.
    //
    // LƯU Ý QUAN TRỌNG: mark-episode CHỈ lưu lịch sử, KHÔNG phải nơi cộng điểm DCC.
    // Theo DevTools, điểm "+N DCC" thật ra được cộng bởi endpoint riêng
    // "$apiBaseUrl/dcc/watch-progress", được web gọi lặp lại mỗi ~30 giây trong lúc
    // phát với { episode_id, progress_seconds, seconds_watched: 30 }, và server chỉ
    // thưởng điểm khi progress_seconds tích lũy đạt khoảng ~80% thời lượng tập.
    //
    // CẬP NHẬT: trước đây Cloudstream's loadLinks() không có cách nào biết chính xác
    // player đang phát đến giây thứ mấy hoặc user có thực sự đang xem hay không, nên
    // watch-progress không được gọi (xem lịch sử git). App hiện đã có hook thật từ
    // player (interface WatchProgressListener trong module library, được
    // GeneratorPlayer.kt gọi định kỳ mỗi ~15s trong lúc video ĐANG THỰC SỰ playing,
    // cộng thêm 1 lần bắt buộc khi vị trí đạt ≥95% thời lượng để không bỏ lỡ report
    // cuối trước khi tập kết thúc). Vì đây là vị trí phát thật (đọc trực tiếp từ
    // ExoPlayer), việc forward nó qua onWatchProgress() bên dưới không phải giả lập —
    // nó phản ánh đúng những gì user đang thực sự xem, tương đương hành vi heartbeat
    // của web thật. Xem implementation ở cuối file (onWatchProgress).
    //
    // Cả hai request (điểm danh, lưu lịch sử) đều "best effort": lỗi mạng/hết hạn
    // token không được throw ra ngoài, để không làm gián đoạn việc xem phim nếu hệ
    // thống điểm gặp sự cố.
    // Chặn watch-progress request chồng chéo cho CÙNG 1 episode: GeneratorPlayer đã tự
    // throttle ở phía nó (15s / near-end), nhưng thêm 1 lớp mutex-per-call ở đây để
    // đảm bảo 2 lần gọi onWatchProgress() rất sát nhau (vd. do nhiều episode trong
    // cùng 1 batch loadLinks trước đó, hoặc app gọi lại khi resume) không tạo ra 2
    // request POST song song race nhau tới cùng backend cho cùng 1 episode_id.
    private val watchProgressMutex = Mutex()

    // Lưu ý: hai hàm dưới đây (triggerDailyCheckinOnce, markEpisodeWatched) chỉ được gọi
    // qua "backgroundScope.launch { ... }" (xem getMainPage()/loadEpisodeStreams()), tức
    // luôn chạy trong 1 coroutine job độc lập mà không có nơi nào await() kết quả của nó.
    // Vì vậy "catch (e: Exception)" nuốt cả CancellationException ở đây là AN TOÀN và
    // đúng ý: nếu job nền này bị hủy (vd. app tắt hẳn), nuốt lỗi chỉ khiến hàm kết thúc
    // êm thấm thay vì log lỗi không cần thiết — không có coroutine cha nào chờ tín hiệu
    // hủy này để tiếp tục logic khác. Khác với các "catch (e: Exception)" trong đường đi
    // chính (getMainPage/search/load/loadLinks) đã được sửa dùng catchNonCancellation()
    // hoặc rethrow CancellationException tường minh.
    private suspend fun triggerDailyCheckinOnce() {
        if (Session.sharedCheckinDone.get()) return
        if (!Session.checkinInFlight.compareAndSet(false, true)) return
        try {
            var headers = getAuthHeaders()
            val token = headers["Authorization"]?.removePrefix("Bearer ") ?: return
            var ok = false
            var needsRefresh = false
            app.get(
                "${apiBase()}/dcc/info",
                headers = headers,
                interceptor = interceptor,
                timeout = 10
            ).okhttpResponse.use { resp ->
                if (resp.isSuccessful) {
                    ok = true
                } else if (resp.code == 401) {
                    needsRefresh = true
                }
            }
            if (!ok && needsRefresh) {
                headers = getAuthHeaders(forceRefresh = true, staleToken = token)
                if (headers.containsKey("Authorization")) {
                    app.get(
                        "${apiBase()}/dcc/info",
                        headers = headers,
                        interceptor = interceptor,
                        timeout = 10
                    ).okhttpResponse.use { resp ->
                        ok = resp.isSuccessful
                    }
                }
            }
            if (ok) {
                Session.sharedCheckinDone.set(true)
            }
        } catch (e: Exception) {
            // Không chặn luồng chính nếu điểm danh lỗi (mạng, token hết hạn, v.v.); lần sau tự thử lại.
        } finally {
            Session.checkinInFlight.set(false)
        }
    }

    private suspend fun markEpisodeWatched(episodeId: Int) {
        try {
            val headers = getAuthHeaders()
            if (!headers.containsKey("Authorization")) return // chưa đăng nhập, bỏ qua

            val body = "{\"episode_id\":$episodeId}".toRequestBody(MEDIA_TYPE_JSON)

            app.post(
                "${apiBase()}/profile/history/mark-episode",
                headers = headers + mapOf(
                    "origin" to mainUrl,
                    "referer" to "$mainUrl/"
                ),
                requestBody = body,
                interceptor = interceptor,
                timeout = 10
            ).okhttpResponse.use { /* consume/close connection cleanly */ }
        } catch (e: Exception) {
            // Best effort: không làm gián đoạn việc phát video nếu báo điểm thất bại
        }
    }

    // SỬA LỖI/TÍNH NĂNG MỚI (cộng điểm DCC theo thời gian xem thật qua app): implement
    // WatchProgressListener.onWatchProgress(), được GeneratorPlayer.kt gọi định kỳ với
    // vị trí phát THẬT đọc trực tiếp từ ExoPlayer (xem ghi chú tại dailyCheckinDone ở
    // trên). "data" ở đây chính là cùng 1 chuỗi mà loadLinks(data, ...) nhận được cho
    // episode đang phát — parse giống hệt cách loadLinks() đã làm để lấy episode_id.
    //
    // Trường hợp "data" là một mảng nhiều episode_id (xem loadLinks: data.startsWith("["))
    // xảy ra khi provider gộp nhiều tập vào 1 lần loadLinks (vd. server "phát liên tục" trả
    // về nhiều nguồn cho nhiều tập cùng lúc) — nhưng người dùng tại một thời điểm chỉ đang
    // thực sự xem 1 tập. Không có cách nào từ vị trí phát đơn lẻ suy ra CHÍNH XÁC tập nào
    // trong danh sách đó đang hiển thị, nên trong trường hợp này ta lấy phần tử ĐẦU TIÊN
    // (tập được nạp trước, nhiều khả năng nhất là tập đang xem) thay vì báo progress cho
    // toàn bộ danh sách — báo cho cả danh sách sẽ làm sai lệch progress_seconds của các tập
    // KHÁC mà user không thực sự xem.
    override suspend fun onWatchProgress(data: String, positionMs: Long, durationMs: Long) {
        if (durationMs <= 0L || positionMs <= 0L) return // tránh chia cho 0 / dữ liệu chưa sẵn sàng

        val resolvedEpisodeId: Int = parseFirstEpisodeId(data) ?: run {
            logW(TAG) { "onWatchProgress: không parse được data='$data' thành episodeId" }
            return
        }

        val progressSeconds = (positionMs / 1000L).toInt()
        if (progressSeconds <= 0) return // chưa xem gì đáng kể, không cần báo

        // Two-stage zero-latency episode transition:
        // - Phase 1 (>= 85%): pre-warm watch API, metadata/playlists, CDN DNS, and seg0 (covers Skip-ED).
        // - Phase 2 (>= 94%): lightweight seg0-only re-warm if LRU evicted it during the ending (covers 100% auto-next).
        val targetPhase = when {
            shouldRefreshNextEpisodeSegment(positionMs, durationMs) -> 2
            shouldPreloadNextEpisode(positionMs, durationMs) -> 1
            else -> 0
        }
        if (targetPhase > 0) {
            val nowMs = System.currentTimeMillis()
            val launchPhase = synchronized(Session.prewarmedNextEpisodes) {
                val prev = Session.prewarmedNextEpisodes[resolvedEpisodeId]
                val prevPhase = if (prev == null || nowMs - prev.second >= WATCH_PRELOAD_TTL_MS) 0 else prev.first
                if (targetPhase > prevPhase) {
                    Session.prewarmedNextEpisodes[resolvedEpisodeId] = targetPhase to nowMs
                    if (prevPhase == 0) 1 else 2
                } else {
                    0
                }
            }
            if (launchPhase > 0) {
                backgroundScope.launch { preloadNextEpisode(resolvedEpisodeId, seg0Only = (launchPhase == 2)) }
            }
        }

        // SỬA LỖI (structured concurrency): dùng catchNonCancellation() thay vì catch
        // trần — xem ghi chú đầy đủ tại khai báo hàm helper ở đầu file. Quan trọng ở
        // đây vì onWatchProgress() được gọi từ ticker của GeneratorPlayer (coroutine có
        // thể bị hủy khi Fragment destroy/ticker stop giữa chừng), nên phải để tín hiệu
        // hủy lan truyền đúng thay vì bị nuốt bởi catch(e: Exception) thông thường.
        catchNonCancellation({
            watchProgressMutex.withLock {
                postWatchProgress(resolvedEpisodeId, progressSeconds, forceRefresh = false)
            }
        }, onError = { e ->
            // Best effort: lỗi mạng/token không được làm gián đoạn playback.
            logW(TAG) { "onWatchProgress: LỖI episodeId=$resolvedEpisodeId: ${e.message}" }
        })
    }

    // SỬA LỖI (token hết hạn giữa lúc xem phim dài -> watch-progress âm thầm thất bại
    // không cộng điểm): onWatchProgress() trước đây chỉ gọi getAuthHeaders() (không
    // forceRefresh) rồi app.post() thẳng, khác với fetchApi() (dùng cho toàn bộ luồng
    // chính getMainPage/search/load/loadLinks) vốn tự phát hiện response
    // 401/PRIVATE_MODE/TOKEN_EXPIRED và đăng nhập lại 1 lần trước khi coi là lỗi thật.
    // Vì phiên xem 1 tập có thể kéo dài hàng chục phút (nhiều lần gọi onWatchProgress
    // mỗi ~15s), token hoàn toàn có thể hết hạn giữa chừng — không có logic refresh ở
    // đây thì mọi lần báo tiến độ SAU thời điểm đó sẽ lặng lẽ thất bại (bị nuốt bởi
    // catchNonCancellation ở trên, đúng ý "best effort" nhưng không có cơ hội tự phục
    // hồi), khiến progress_seconds server nhận được dừng lại giữa chừng dù user vẫn
    // đang xem tiếp bình thường -> không đạt ngưỡng ~80% để cộng điểm.
    //
    // Áp dụng lại đúng pattern retry-1-lần đã có ở fetchApi(): thử với token hiện tại
    // trước, nếu response cho thấy token hỏng (401 hoặc body chứa các dấu hiệu ở
    // looksExpiredOrUnauthorized) thì ép đăng nhập lại (forceRefresh=true, kèm
    // staleToken để ensureToken() biết token nào cần thay dưới lock) rồi gọi lại đúng
    // 1 lần. Không retry vô hạn để tránh loop nếu tài khoản thực sự đã mất hiệu lực
    // (mật khẩu đổi, bị khoá, ...).
    private suspend fun postWatchProgress(
        episodeId: Int,
        progressSeconds: Int,
        forceRefresh: Boolean,
        staleToken: String? = null
    ) {
        val headers = getAuthHeaders(forceRefresh = forceRefresh, staleToken = staleToken)
        val currentToken = headers["Authorization"]?.removePrefix("Bearer ")
        if (currentToken == null) {
            logD(TAG) { "postWatchProgress: SKIPPED (chưa đăng nhập / không lấy được token) episodeId=$episodeId" }
            return
        }

        // Mirror hành vi heartbeat ~30s của web thật (xem ghi chú tại dailyCheckinDone).
        val body = "{\"episode_id\":$episodeId,\"progress_seconds\":$progressSeconds,\"seconds_watched\":30}"
            .toRequestBody(MEDIA_TYPE_JSON)

        val response = app.post(
            "${apiBase()}/dcc/watch-progress",
            headers = headers + mapOf(
                "origin" to mainUrl,
                "referer" to "$mainUrl/"
            ),
            requestBody = body,
            interceptor = interceptor,
            timeout = 10
        )

        val respCode: Int
        val looksStale: Boolean
        try {
            respCode = response.code
            // SỬA LỖI (staleToken thiếu -> retry không thực sự login lại): truyền
            // currentToken (token VỪA DÙNG cho request vừa thất bại) làm staleToken khi
            // retry. ensureToken(forceRefresh=true, staleToken=...) chỉ bỏ qua việc login
            // lại nếu cachedToken hiện tại KHÁC staleToken (tức đã có coroutine khác login
            // lại thành công). Nếu gọi forceRefresh=true mà không truyền staleToken (=null),
            // và cachedToken vẫn đang là chính token hỏng vừa dùng (trường hợp phổ biến
            // nhất — không có ai khác đua login), điều kiện "existing != staleToken" so
            // token-hỏng với null sẽ luôn đúng -> ensureToken trả về NGUYÊN token hỏng đó
            // mà không hề gọi lại /auth/login, khiến retry lặp lại y hệt lỗi 401 ban đầu.
            looksStale = !forceRefresh &&
                (respCode == 401 || looksExpiredOrUnauthorized(response.text))
        } finally {
            runCatching { response.okhttpResponse.close() }
        }
        if (looksStale) {
            logW(TAG) { "postWatchProgress: episodeId=$episodeId token hết hạn (code=$respCode), thử đăng nhập lại rồi retry 1 lần" }
            postWatchProgress(episodeId, progressSeconds, forceRefresh = true, staleToken = currentToken)
            return
        }

        logD(TAG) {
            "postWatchProgress: đã báo episodeId=$episodeId progress_seconds=$progressSeconds code=$respCode"
        }
    }

    // GHI CHÚ BẢO MẬT (không sửa trong bản này để tránh phá vỡ UI cài đặt đang hoạt
    // động ổn định): mật khẩu hiện lưu dạng plaintext trong SharedPreferences thường.
    // Điều này chỉ lộ dữ liệu nếu thiết bị đã bị root/truy cập vật lý trực tiếp vào
    // filesystem của app (nằm ngoài sandbox Android bình thường) — không phải lỗ hổng
    // qua mạng. Nếu muốn nâng cấp: thay bằng androidx.security-crypto's
    // EncryptedSharedPreferences, nhưng lưu ý Anime47SettingsFragment dùng
    // PreferenceFragmentCompat với EditTextPreference đọc/ghi qua
    // preferenceManager.sharedPreferences mặc định — cần viết PreferenceDataStore tuỳ
    // chỉnh trỏ vào EncryptedSharedPreferences rồi gọi preferenceManager.preferenceDataStore
    // = ... để cả 2 phía (đọc ở đây, ghi ở SettingsFragment) luôn dùng chung 1 store.
    private val prefs: SharedPreferences?
        get() {
            val activity = CommonActivity.activity ?: return null
            return activity.getSharedPreferences("anime47_prefs", android.content.Context.MODE_PRIVATE)
        }

    override val mainPage: List<MainPageData> = mainPageOf(
        "/home-page/latest-episode-posts?lang=vi" to "Anime Mới Cập Nhật",
        "/home-page/trending-carousel?lang=vi" to "Đang Thịnh Hành",
        "/sidebar/top-anime?lang=vi#week" to "Xem Nhiều Trong Tuần",
        "/anime/filter?lang=vi&sort=views" to "Xem Nhiều Nhất",
        "/anime/filter?lang=vi&type=tv&sort=views" to "Anime TV Nổi Bật",
        "/anime/filter?lang=vi&type=movie&sort=views" to "Anime Movie Nổi Bật"
    )

    private val subtitleLanguageMap: Map<String, List<String>> = mapOf(
        "Vietnamese" to listOf("tiếng việt", "vietnamese", "vietsub", "viet", "vi"),
        "English" to listOf("tiếng anh", "english", "engsub", "eng", "en")
    )

    // ===================== Helper methods =====================

    private fun fixUrl(url: String?): String? {
        if (url.isNullOrBlank()) return null
        if (url.contains("via.placeholder.com", ignoreCase = true)) return null
        if (url.startsWith("http://", ignoreCase = true) || url.startsWith("https://", ignoreCase = true)) return url
        if (url.startsWith("//")) return "https:$url"

        val path = if (url.startsWith("/")) url else "/$url"
        return if (mainUrl.startsWith("http://", ignoreCase = true) || mainUrl.startsWith("https://", ignoreCase = true)) {
            "$mainUrl$path"
        } else {
            "https:$mainUrl$path"
        }
    }

    private fun createSearchResponse(
        title: String,
        poster: String?,
        link: String,
        year: Int? = null,
        episodes: Int? = null
    ): SearchResponse {
        return newAnimeSearchResponse(title, link, TvType.Anime) {
            this.posterUrl = fixUrl(poster)
            this.year = year
            if (episodes != null && episodes > 0) {
                addDubStatus(DubStatus.Subbed, episodes)
            }
        }
    }

    private fun postToSearchResponse(post: Post): SearchResponse? {
        val link = fixUrl(post.link) ?: return null
        val title = post.title?.takeIf { it.isNotBlank() } ?: return null
        val poster = post.poster ?: post.image ?: post.posterUrl
        val year = parseYear(post.year, post.aired_from)
        val epCount = resolveEpisodeCount(post.current_episode, post.episodes ?: post.totalEpisodes)
        return createSearchResponse(title, poster, link, year, epCount)
    }

    private fun toTvType(detail: DetailPost): TvType {
        // Lưu ý: luôn trả về TvType.Anime (hoặc Cartoon) thay vì TvType.AnimeMovie / TvType.OVA.
        // Lý do: CloudStream hiển thị UI "single play" (không có danh sách tập) cho các
        // TvType thuộc nhóm Movie/OVA, nên nếu một "movie" trên Anime47 thực chất có nhiều
        // tập/phần (rất phổ biến với OVA, special, hoặc movie nhiều phần), toàn bộ các tập
        // từ tập 2 trở đi sẽ bị ẩn khỏi người dùng ("mất tập"). Dùng TvType.Anime cho mọi
        // trường hợp để app luôn hiển thị danh sách tập đầy đủ, kể cả khi chỉ có 1 tập.
        return when {
            detail.title != null && detail.title.contains("Hoạt Hình Trung Quốc", ignoreCase = true) -> TvType.Cartoon
            else -> TvType.Anime
        }
    }

    private fun mapSubtitleLabel(label: String): String {
        val trimmedLower = label.trim().lowercase(Locale.ROOT)
        if (trimmedLower.isBlank()) return "Subtitle"

        for ((standardName, keywords) in subtitleLanguageMap) {
            if (keywords.any { trimmedLower.contains(it) }) {
                return standardName
            }
        }

        val trimmed = label.trim()
        return if (trimmed.isNotEmpty()) {
            val firstChar = trimmed[0]
            val firstCharUpper = if (firstChar.isLowerCase()) {
                firstChar.titlecase(Locale.ROOT)
            } else {
                firstChar.toString()
            }
            firstCharUpper + trimmed.substring(1)
        } else {
            trimmed
        }
    }

    // Delegate to pure top-level helper so unit tests run cleanly without Android mocks.
    internal fun findMpegTsOffset(data: ByteArray): Int = recloudstream.findMpegTsOffset(data)

    // Token từ Anime47 có thời hạn ngắn (JWT hết hạn sau một khoảng thời gian).
    // Trước đây token được cache mãi mãi trong biến instance (cachedToken) và không
    // bao giờ được làm mới, dẫn tới lỗi: xem được vài tập/video rồi API bắt đầu trả
    // về "PRIVATE_MODE" (token đã hết hạn) và app quăng lỗi yêu cầu người dùng tự vào
    // cài đặt đăng nhập lại. Sửa: khi phát hiện token cũ không còn dùng được, tự động
    // login lại bằng email/password đã lưu (forceRefresh = true), hoàn toàn trong nền,
    // và chỉ retry request một lần thay vì bắt người dùng thao tác thủ công.
    private val tokenMutex = Mutex()

    // staleToken: khi forceRefresh=true, đây là token mà caller đã thấy bị server từ
    // chối (hết hạn/401). Dùng để so sánh dưới lock thay vì luôn luôn login lại — nếu
    // một coroutine khác đã kịp login lại và cachedToken hiện tại KHÁC staleToken (tức
    // đã có token mới hơn), coroutine hiện tại tái sử dụng luôn token đó thay vì gọi
    // /auth/login thêm một lần nữa. Tránh trường hợp N coroutine cùng phát hiện 1 token
    // hết hạn (vd. N tập phim tải song song) và tạo N request login trùng lặp thay vì 1.
    private suspend fun ensureToken(forceRefresh: Boolean = false, staleToken: String? = null): String? {
        if (!forceRefresh) {
            val existing = cachedToken
            if (!existing.isNullOrBlank()) {
                val now = System.currentTimeMillis()
                val expAt = Session.sharedTokenExpiresAtMs.get()
                if (expAt > 0L && now >= expAt) {
                    // Token is already past its known expiry -> refresh synchronously below.
                    logD(TAG) { "ensureToken: token đã quá hạn ($expAt), làm mới ngay" }
                } else {
                    if (shouldProactivelyRefreshToken(now, expAt)) {
                        val lastAttempt = Session.lastProactiveRefreshAttemptMs.get()
                        if (now - lastAttempt >= PROACTIVE_REFRESH_COOLDOWN_MS &&
                            Session.proactiveRefreshInFlight.compareAndSet(false, true)
                        ) {
                            Session.lastProactiveRefreshAttemptMs.set(now)
                            // Still valid! Return immediately in 0ms while refreshing silently in background.
                            backgroundScope.launch {
                                try {
                                    ensureToken(forceRefresh = true, staleToken = existing)
                                } finally {
                                    Session.proactiveRefreshInFlight.set(false)
                                }
                            }
                        }
                    }
                    logD(TAG) { "ensureToken: dùng token đã cache (forceRefresh=false)" }
                    return existing
                }
            }
        }

        val effectiveStale = staleToken ?: if (!forceRefresh) cachedToken else null
        logD(TAG) { "ensureToken: cần lấy token mới (forceRefresh=$forceRefresh), chờ tokenMutex" }
        // Mutex tránh trường hợp nhiều coroutine (vd. loadLinks chạy song song cho
        // nhiều episodeId) cùng phát hiện token hết hạn và spam login song song.
        return tokenMutex.withLock {
            logD(TAG) { "ensureToken: đã giành được tokenMutex" }
            // Sau khi giành được lock, kiểm tra lại: có thể một coroutine khác đã
            // login lại thành công trong lúc chờ, nên không cần login lại lần nữa.
            val existing = cachedToken
            val nowLocked = System.currentTimeMillis()
            val expLocked = Session.sharedTokenExpiresAtMs.get()
            if (!forceRefresh) {
                if (!existing.isNullOrBlank() && (expLocked <= 0L || nowLocked < expLocked)) {
                    logD(TAG) { "ensureToken: token đã được coroutine khác cập nhật trong lúc chờ lock, dùng luôn" }
                    return@withLock existing
                }
            } else if (!existing.isNullOrBlank() && existing != effectiveStale) {
                // Một coroutine khác đã login lại thành công với token mới (khác với
                // token mà caller này biết là đã hỏng) trong lúc chờ lock -> dùng luôn,
                // không cần gọi /auth/login thêm lần nữa.
                logD(TAG) { "ensureToken: coroutine khác đã login lại thành công với token mới trong lúc chờ lock, bỏ qua login lại" }
                return@withLock existing
            }

            // Fast silent refresh via /auth/refresh-token first (avoids /auth/login rate limits & device bloat).
            val savedRefresh = Session.sharedRefreshToken.get()
            if (!savedRefresh.isNullOrBlank()) {
                val refreshed = tryRefreshTokenLocked(savedRefresh)
                if (!refreshed.isNullOrBlank()) {
                    return@withLock refreshed
                }
            }

            val email = (prefs?.getString("anime47_email", "") ?: "").trim()
            val password = prefs?.getString("anime47_password", "") ?: ""

            if (email.isBlank() || password.isBlank()) {
                logW(TAG) { "ensureToken: DỪNG - chưa cấu hình email/password trong Settings, không thể đăng nhập" }
                return@withLock null
            }

            try {
                logD(TAG) { "ensureToken: gọi POST ${resolvedApiBase ?: apiBaseUrl}/auth/login" }
                val body = toJson(LoginRequest(email, password))
                    .toRequestBody(MEDIA_TYPE_JSON)

                val response = app.post(
                    "${apiBase()}/auth/login",
                    headers = mapOf(
                        "origin" to mainUrl,
                        "referer" to "$mainUrl/"
                    ),
                    requestBody = body,
                    interceptor = interceptor,
                    timeout = 15
                )
                logD(TAG) { "ensureToken: /auth/login trả về HTTP code=${response.code} successful=${response.isSuccessful}" }

                val loginResponse: LoginResponse = mapper.readValue(
                    response.text,
                    LoginResponse::class.java
                )
                val newToken = loginResponse.access_token
                if (!newToken.isNullOrBlank()) {
                    applyNewTokensLocked(newToken, loginResponse.refresh_token, loginResponse.expires_in)
                    logD(TAG) { "ensureToken: login THÀNH CÔNG, đã cập nhật cachedToken (độ dài=${newToken.length}, expires_in=${loginResponse.expires_in})" }
                } else {
                    Log.e(TAG, "ensureToken: THẤT BẠI - /auth/login trả về access_token rỗng/null. Response 300 ký tự đầu: ${response.text.take(300)}")
                }
                newToken
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e(TAG, "ensureToken: THẤT BẠI - exception khi gọi /auth/login: ${e.message}", e)
                null
            }
        }
    }

    private suspend fun tryRefreshTokenLocked(refreshToken: String): String? {
        return try {
            val body = toJson(RefreshTokenRequest(refreshToken)).toRequestBody(MEDIA_TYPE_JSON)
            val response = app.post(
                "${apiBase()}/auth/refresh-token",
                headers = mapOf(
                    "origin" to mainUrl,
                    "referer" to "$mainUrl/"
                ),
                requestBody = body,
                interceptor = interceptor,
                timeout = 10
            )
            try {
                if (!response.isSuccessful) {
                    logD(TAG) { "tryRefreshTokenLocked: HTTP ${response.code}, fallback về /auth/login" }
                    if (response.code == 401 || response.code == 403) {
                        Session.sharedRefreshToken.set(null)
                    }
                    return null
                }
                val parsed: LoginResponse = mapper.readValue(response.text, LoginResponse::class.java)
                val freshAccess = parsed.access_token
                if (!freshAccess.isNullOrBlank()) {
                    applyNewTokensLocked(freshAccess, parsed.refresh_token ?: refreshToken, parsed.expires_in)
                    logD(TAG) { "tryRefreshTokenLocked: refresh THÀNH CÔNG (expires_in=${parsed.expires_in})" }
                    freshAccess
                } else {
                    null
                }
            } finally {
                runCatching { response.okhttpResponse.close() }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logD(TAG) { "tryRefreshTokenLocked: lỗi ${e.message}, fallback về /auth/login" }
            null
        }
    }

    private fun applyNewTokensLocked(newToken: String, newRefresh: String?, expiresInSec: Long?) {
        val oldToken = Session.sharedCachedToken.getAndSet(newToken)
        if (!newRefresh.isNullOrBlank()) {
            Session.sharedRefreshToken.set(newRefresh)
        }
        Session.sharedTokenExpiresAtMs.set(computeTokenExpiryMs(System.currentTimeMillis(), expiresInSec))
        Session.lastProactiveRefreshAttemptMs.set(0L)
        if (oldToken.isNullOrBlank()) {
            // Transitioning from guest -> authenticated: drop guest-scoped cached responses.
            // Routine same-user token rotation keeps warm API cache intact (account switch uses invalidateCachedSession).
            Session.apiCache.clear()
        }
    }

    private suspend fun getAuthHeaders(forceRefresh: Boolean = false, staleToken: String? = null): Map<String, String> {
        val token = ensureToken(forceRefresh, staleToken)
        return if (token != null) {
            mapOf("Authorization" to "Bearer $token")
        } else {
            logD(TAG) { "getAuthHeaders: không có token khả dụng, trả về headers rỗng (request sẽ đi không kèm Authorization)" }
            emptyMap()
        }
    }

    private fun looksExpiredOrUnauthorized(text: String): Boolean {
        return text.contains("\"PRIVATE_MODE\"") ||
            text.contains("\"UNAUTHORIZED\"", ignoreCase = true) ||
            text.contains("\"unauthorized\"", ignoreCase = true) ||
            text.contains("\"TOKEN_EXPIRED\"", ignoreCase = true) ||
            text.contains("jwt expired", ignoreCase = true)
    }

    // HIỆU NĂNG: cache phản hồi API 90s (trang chủ, tìm kiếm, thông tin phim, danh sách tập).
    // Quay lại trang trước / mở lại phim / gõ lại từ khoá hiện ngay, không gọi mạng. KHÔNG cache
    // endpoint watch (chứa link stream, có token ngắn hạn).
    // Cache cookie preflight của server FE (4 phút): phát lại/đổi tập cùng URL không phải
    // chờ thêm 1 round-trip preflight trước khi trả link cho player.
    private fun <K, V> evictExpiredOrOldest(
        cache: java.util.concurrent.ConcurrentHashMap<K, Pair<Long, V>>,
        maxSize: Int,
        ttlMs: Long,
        now: Long
    ) {
        if (cache.size < maxSize) return
        cache.entries.removeAll { now - it.value.first >= ttlMs }
        val excess = cache.size - maxSize + 1
        if (excess > 0) {
            cache.entries.sortedBy { it.value.first }
                .take(maxOf(excess, maxSize / 4))
                .forEach { cache.remove(it.key, it.value) }
        }
    }

    private fun feCookieGet(url: String): String? =
        Session.feCookieCache[url]?.takeIf { System.currentTimeMillis() - it.first < 240_000L }?.second
    private fun feCookiePut(url: String, cookie: String) {
        val now = System.currentTimeMillis()
        evictExpiredOrOldest(Session.feCookieCache, maxSize = 64, ttlMs = 240_000L, now = now)
        Session.feCookieCache[url] = now to cookie
    }

    private fun feHostKey(url: String): String? =
        extractHostFast(url)?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }

    private fun feHostCookieGet(url: String): String? {
        val host = feHostKey(url) ?: return null
        return Session.feCookieByHost[host]?.takeIf { System.currentTimeMillis() - it.first < 600_000L }?.second
    }

    private fun feHostCookiePut(url: String, cookie: String) {
        val host = feHostKey(url) ?: return
        val now = System.currentTimeMillis()
        evictExpiredOrOldest(Session.feCookieByHost, maxSize = 16, ttlMs = 600_000L, now = now)
        Session.feCookieByHost[host] = now to cookie
    }

    private fun watchPreloadGet(episodeId: Int): ApiWatchResponse? {
        val hit = Session.watchPreloadCache[episodeId] ?: return null
        if (System.currentTimeMillis() - hit.first >= WATCH_PRELOAD_TTL_MS) {
            Session.watchPreloadCache.remove(episodeId, hit)
            return null
        }
        return hit.second
    }

    private fun watchPreloadPut(episodeId: Int, resp: ApiWatchResponse) {
        val cache = Session.watchPreloadCache
        val now = System.currentTimeMillis()
        if (cache.size >= MAX_WATCH_PRELOAD_ENTRIES) {
            cache.entries.removeAll { now - it.value.first >= WATCH_PRELOAD_TTL_MS }
            if (cache.size >= MAX_WATCH_PRELOAD_ENTRIES) {
                val oldestKey = cache.entries.minByOrNull { it.value.first }?.key
                if (oldestKey != null) cache.remove(oldestKey)
            }
        }
        cache[episodeId] = now to resp
    }

    private fun buildFeHeaders(url: String, referer: String, cookie: String? = null): MutableMap<String, String> {
        val headers = mutableMapOf(
            "Referer" to referer,
            "User-Agent" to "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
            "sec-ch-ua" to "\"Chromium\";v=\"120\", \"Not?A_Brand\";v=\"24\"",
            "sec-ch-ua-mobile" to "?1",
            "sec-ch-ua-platform" to "\"Android\""
        )
        if (url.contains("vlogphim.net", ignoreCase = true)) {
            // RFC 6454 Origin must NOT have a trailing slash; OkHttp sets Host/:authority automatically.
            headers["Origin"] = mainUrl.trimEnd('/')
        }
        if (!cookie.isNullOrEmpty()) {
            headers["Cookie"] = cookie
        }
        return headers
    }

    /**
     * Single-flight watch-info fetcher shared between `loadEpisodeStreams`, `preLoadNextLinks` (80%),
     * and `preloadNextEpisode` (85%/94%) so overlapping calls never duplicate `/anime/watch/episode/{id}`.
     */
    private suspend fun fetchWatchResponseSingleFlight(episodeId: Int): ApiWatchResponse? {
        watchPreloadGet(episodeId)?.let { return it }
        return withKeyedMutex(Session.watchInflightLocks, episodeId) {
            watchPreloadGet(episodeId)?.let { return@withKeyedMutex it }
            val fetched: ApiWatchResponse? = fetchApi("${apiBase()}/anime/watch/episode/$episodeId?lang=vi")
            if (fetched != null && !fetched.streams.isNullOrEmpty()) {
                watchPreloadPut(episodeId, fetched)
            }
            fetched
        }
    }

    /** Zero-HTTP DNS pre-resolve for streaming hosts while user views the anime detail page. */
    private fun preResolveStreamingHostsOnce() {
        val now = System.currentTimeMillis()
        val last = Session.lastStreamingDnsWarmMs.get()
        if (now - last < 300_000L) return
        if (!Session.lastStreamingDnsWarmMs.compareAndSet(last, now)) return
        backgroundScope.launch {
            for (host in STREAMING_DNS_HOSTS) {
                runCatching { InetAddress.getAllByName(host) }
            }
        }
    }

    /**
     * Best-effort next-episode preload triggered at >=85% watch progress:
     * caches the next episode's watch API, pre-warms metadata/playlists + DNS for all servers,
     * and pre-fetches segment 0 ONLY for the currently active playback engine (zero RAM/bandwidth waste).
     */
    private suspend fun preloadNextEpisode(currentEpisodeId: Int, seg0Only: Boolean = false) {
        if (MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.NORMAL) return
        val nextIds = synchronized(Session.nextEpisodeMap) { Session.nextEpisodeMap[currentEpisodeId] } ?: return
        if (nextIds.isEmpty()) return

        val hyLast = HydraxInterceptor.lastActiveAtMs
        val feLast = FeHlsEngine.lastActiveAtMs
        val preferHy = hyLast > 0L && hyLast >= feLast
        val preferFe = feLast > 0L && feLast >= hyLast
        if (seg0Only && !preferHy && !preferFe) return
        val referer = "$mainUrl/"

        catchNonCancellation({
            for (nextId in nextIds.take(2)) {
                if (MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.NORMAL) break
                val watchResp: ApiWatchResponse = if (seg0Only) {
                    watchPreloadGet(nextId) ?: continue
                } else {
                    fetchWatchResponseSingleFlight(nextId) ?: continue
                }
                val streams = watchResp.streams.orEmpty()
                logD(TAG) { "preloadNextEpisode: current=$currentEpisodeId -> next=$nextId (${streams.size} streams, seg0Only=$seg0Only, preferHy=$preferHy, preferFe=$preferFe)" }
                for (stream in streams) {
                    val url = stream.url?.takeIf { it.isNotBlank() } ?: continue
                    when {
                        HydraxExtractor.isHydraxUrl(url) -> {
                            if (seg0Only && !preferHy) continue
                            catchNonCancellation({
                                HydraxExtractor.prewarmStream(url, referer, warmSegment0 = preferHy)
                            }, onError = { e ->
                                logD(TAG) { "preloadNextEpisode: HY prewarm lỗi next=$nextId: ${e.message}" }
                            })
                        }
                        url.contains("drive.google.com", ignoreCase = true) ||
                            url.contains("youtube.com", ignoreCase = true) ||
                            url.contains("youtu.be", ignoreCase = true) ||
                            url.substringBefore('?').endsWith(".mp4", ignoreCase = true) -> Unit
                        else -> {
                            if (seg0Only && !preferFe) continue
                            val cookie = feCookieGet(url) ?: feHostCookieGet(url)
                            val headers = buildFeHeaders(url, referer, cookie)
                            FeHlsEngine.warmUpUrlAsync(url, headers, warmSegments = preferFe)
                        }
                    }
                }
            }
        }, onError = { e ->
            logD(TAG) { "preloadNextEpisode: bỏ qua lỗi current=$currentEpisodeId: ${e.message}" }
        })
    }

    private val WATCH_PRELOAD_TTL_MS = 240_000L
    private val MAX_WATCH_PRELOAD_ENTRIES = 6

    private val API_CACHE_TTL_MS = 90_000L

    private fun apiCacheGet(url: String): String? {
        if (url.contains("/anime/watch/")) return null
        val hit = Session.apiCache[url] ?: return null
        return if (System.currentTimeMillis() - hit.first < API_CACHE_TTL_MS) hit.second else null
    }

    private fun apiCachePut(url: String, text: String) {
        if (url.contains("/anime/watch/")) return
        val now = System.currentTimeMillis()
        evictExpiredOrOldest(Session.apiCache, maxSize = 64, ttlMs = API_CACHE_TTL_MS, now = now)
        Session.apiCache[url] = now to text
    }

    private suspend inline fun <reified T> fetchApi(url: String): T {
        val isCacheable = !url.contains("/anime/watch/")
        if (isCacheable) {
            apiCacheGet(url)?.let { cached ->
                try {
                    return mapper.readValue(cached, T::class.java)
                } catch (_: Exception) { /* cache hỏng -> tải lại bình thường */ }
            }
            return withKeyedMutex(Session.apiInflightLocks, url) {
                apiCacheGet(url)?.let { cached ->
                    try {
                        return@withKeyedMutex mapper.readValue(cached, T::class.java)
                    } catch (_: Exception) { /* reload */ }
                }
                fetchApiUncached(url)
            }
        }
        return fetchApiUncached(url)
    }

    private suspend inline fun <reified T> fetchApiUncached(url: String): T {
        logD(TAG) { "fetchApi: GET url=$url" }
        var headers = getAuthHeaders()
        var activeUrl = url
        var firstResponse = try {
            app.get(
                activeUrl,
                headers = headers,
                interceptor = interceptor,
                timeout = 15
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // Lazy domain recovery if default apiBaseUrl becomes unreachable (0ms cost on healthy runs).
            val curBase = apiBase()
            val recovered = if (activeUrl.startsWith(curBase)) recoverApiBaseFromSite(curBase) else null
            if (recovered != null) {
                activeUrl = recovered + activeUrl.removePrefix(curBase)
                if (!headers.containsKey("Authorization")) {
                    headers = getAuthHeaders()
                }
                app.get(
                    activeUrl,
                    headers = headers,
                    interceptor = interceptor,
                    timeout = 15
                )
            } else {
                Log.e(TAG, "fetchApi: THẤT BẠI - lỗi mạng khi GET url=$activeUrl: ${e.message}", e)
                throw e
            }
        }
        // Single fast non-blocking retry on transient edge errors (429/502/503/504) for idempotent GETs.
        if (isTransientHttpCode(firstResponse.code)) {
            val failedCode = firstResponse.code
            runCatching { firstResponse.okhttpResponse.close() }
            logW(TAG) { "fetchApi: HTTP $failedCode cho url=$activeUrl -> retry nhanh sau 150ms" }
            delay(150L)
            firstResponse = app.get(
                activeUrl,
                headers = headers,
                interceptor = interceptor,
                timeout = 15
            )
        }
        val firstCode: Int
        var text = try {
            firstCode = firstResponse.code
            logD(TAG) { "fetchApi: url=$url trả về HTTP code=$firstCode successful=${firstResponse.isSuccessful}" }
            firstResponse.text
        } finally {
            runCatching { firstResponse.okhttpResponse.close() }
        }

        // Token cũ không còn hợp lệ (hết hạn hoặc bị thu hồi) hoặc request trả về mã
        // 401: xoá cache, ép đăng nhập lại một lần rồi thử lại request thay vì bắt
        // người dùng tự vào cài đặt đăng nhập lại.
        val looksStale = looksExpiredOrUnauthorized(text) || firstCode == 401
        if (looksStale) {
            logW(TAG) { "fetchApi: url=$url phát hiện token hết hạn/không hợp lệ (code=$firstCode), thử đăng nhập lại rồi retry 1 lần" }
            // SỬA LỖI (race condition): không còn "cachedToken = null" ở đây ngoài
            // mutex — thao tác này trước đây có thể vô tình xoá mất token mới mà một
            // coroutine khác vừa login lại thành công (xem ghi chú tại ensureToken()).
            // Thay vào đó truyền token cũ (đã biết là hỏng) vào ensureToken() để nó tự
            // quyết định dưới lock: chỉ login lại nếu cachedToken hiện tại vẫn đúng là
            // token hỏng này; nếu đã có ai đó thay bằng token mới hơn thì dùng luôn.
            val staleToken = headers["Authorization"]?.removePrefix("Bearer ")
            val retryHeaders = getAuthHeaders(forceRefresh = true, staleToken = staleToken)

            // Nếu retryHeaders không có Authorization, có 2 khả năng: (a) chưa từng
            // đăng nhập từ đầu -> giữ nguyên lỗi gốc là đúng ý; hoặc (b) đã có tài
            // khoản lưu nhưng login lại thất bại thật sự (sai mật khẩu đã lưu, hoặc
            // mất mạng ngay lúc login) -> cũng không có gì để retry thêm, giữ nguyên
            // response gốc (text) là lựa chọn hợp lý duy nhất; looksExpiredOrUnauthorized()
            // bên dưới sẽ bắt lại và báo lỗi rõ ràng cho người dùng trong cả hai trường hợp.
            if (retryHeaders.containsKey("Authorization")) {
                logD(TAG) { "fetchApi: retry GET url=$activeUrl với token mới" }
                var retryResponse = app.get(
                    activeUrl,
                    headers = retryHeaders,
                    interceptor = interceptor,
                    timeout = 15
                )
                if (isTransientHttpCode(retryResponse.code)) {
                    runCatching { retryResponse.okhttpResponse.close() }
                    delay(150L)
                    retryResponse = app.get(
                        activeUrl,
                        headers = retryHeaders,
                        interceptor = interceptor,
                        timeout = 15
                    )
                }
                text = try {
                    logD(TAG) { "fetchApi: retry url=$activeUrl trả về HTTP code=${retryResponse.code} successful=${retryResponse.isSuccessful}" }
                    retryResponse.text
                } finally {
                    runCatching { retryResponse.okhttpResponse.close() }
                }
            } else {
                logW(TAG) { "fetchApi: url=$url không retry được vì không lấy được token mới (chưa đăng nhập hoặc login lại thất bại)" }
            }
        }

        if (looksExpiredOrUnauthorized(text)) {
            Log.e(TAG, "fetchApi: DỪNG - url=$url vẫn báo cần đăng nhập sau khi retry. 300 ký tự đầu response: ${text.take(300)}")
            throw ErrorLoadingException("Trang web yêu cầu đăng nhập. Vui lòng mở cài đặt tiện ích để cấu hình tài khoản.")
        }

        return try {
            mapper.readValue(text, T::class.java).also { apiCachePut(url, text) }
        } catch (e: Exception) {
            Log.e(TAG, "fetchApi: THẤT BẠI - không parse được JSON từ url=$url: ${e.message}. 300 ký tự đầu response: ${text.take(300)}", e)
            throw e
        }
    }

    override suspend fun getMainPage(
        page: Int,
        request: MainPageRequest
    ): HomePageResponse {
        // HIỆU NĂNG: chạy điểm danh độc lập trên backgroundScope, không block trang chủ.
        backgroundScope.launch { triggerDailyCheckinOnce() }

        val rawPath = request.data
        val cleanPath = rawPath.substringBefore('#')
        val fragment = rawPath.substringAfter('#', "")
        val isPaginatedFilter = cleanPath.startsWith("/anime/filter")

        // Các mục trang chủ cố định (/home-page/*, /sidebar/top-anime) không hỗ trợ phân trang.
        if (!isPaginatedFilter && page > 1) {
            return newHomePageResponse(request.name, emptyList(), false)
        }

        val url = if (isPaginatedFilter) {
            "${apiBase()}$cleanPath&page=$page"
        } else {
            "${apiBase()}$cleanPath"
        }

        val (posts, hasNext) = try {
            when {
                cleanPath.startsWith("/home-page/trending-carousel") -> {
                    val arr: Array<Post> = fetchApi(url)
                    arr.toList() to false
                }
                cleanPath.startsWith("/home-page/") -> {
                    val resp: ApiHomeListResponse = fetchApi(url)
                    (resp.data ?: emptyList()) to false
                }
                cleanPath.startsWith("/sidebar/top-anime") -> {
                    val resp: ApiTopAnimeResponse = fetchApi(url)
                    val list = when (fragment) {
                        "day" -> resp.day
                        "month" -> resp.month
                        "year" -> resp.year
                        "all" -> resp.all
                        else -> resp.week
                    } ?: resp.day ?: resp.all ?: emptyList()
                    list to false
                }
                else -> {
                    val resp: ApiFilterResponse = fetchApi(url)
                    val data = resp.data
                        ?: throw ErrorLoadingException("Cấu trúc dữ liệu trang chủ đã thay đổi hoặc tài khoản chưa kích hoạt.")
                    val list = data.posts
                        ?: throw ErrorLoadingException("Cấu trúc dữ liệu trang chủ đã thay đổi hoặc tài khoản chưa kích hoạt.")
                    val pag = data.pagination
                    val next = if (pag != null && pag.current_page != null && pag.last_page != null) {
                        pag.current_page < pag.last_page
                    } else {
                        list.size >= 24
                    }
                    list to next
                }
            }
        } catch (e: ErrorLoadingException) {
            throw e
        } catch (e: IOException) {
            throw ErrorLoadingException("Không thể kết nối tới máy chủ Anime47. Vui lòng kiểm tra kết nối mạng và thử lại.")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            throw ErrorLoadingException("Cấu trúc dữ liệu trang chủ đã thay đổi hoặc tài khoản chưa kích hoạt.")
        }

        if (posts.isEmpty()) {
            throw ErrorLoadingException(
                "Máy chủ Anime47 trả về danh sách rỗng (url=$url). " +
                    "Hãy mở cài đặt tiện ích và đăng nhập tài khoản, hoặc kiểm tra lại domain API."
            )
        }

        val items = posts.mapNotNull { postToSearchResponse(it) }

        if (items.isEmpty()) {
            throw ErrorLoadingException("Có ${posts.size} mục nhưng không đọc được mục nào (thiếu title/link). Cấu trúc API có thể đã đổi.")
        }

        return newHomePageResponse(request.name, items, hasNext)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val encoded = URLEncoder.encode(query, "UTF-8")
        val url = "${apiBase()}/search/full/?lang=vi&keyword=$encoded&page=1"

        // SỬA LỖI: tương tự getMainPage(), lỗi mạng thật sự trước đây bị nuốt im lặng
        // thành "không có kết quả" (emptyList()), khiến người dùng tưởng tìm kiếm không
        // ra gì trong khi thực chất là mất kết nối/timeout. Chỉ coi là "không có kết
        // quả" khi lỗi đến từ parse/dữ liệu; lỗi mạng được báo rõ ràng.
        val response: ApiSearchResponse? = try {
            fetchApi(url)
        } catch (e: ErrorLoadingException) {
            throw e
        } catch (e: IOException) {
            throw ErrorLoadingException("Không thể kết nối tới máy chủ Anime47. Vui lòng kiểm tra kết nối mạng và thử lại.")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            null
        }

        val results = response?.results ?: return emptyList()

        return results.mapNotNull { item ->
            val link = fixUrl(item.link) ?: return@mapNotNull null
            val title = item.title?.takeIf { it.isNotBlank() } ?: return@mapNotNull null
            createSearchResponse(
                title,
                item.image,
                link,
                null,
                resolveEpisodeCount(item.current_episode, item.episodes)
            )
        }
    }

    override suspend fun load(url: String): LoadResponse {
        // HIỆU NĂNG: dùng animeIdRegex ở cấp companion (biên dịch 1 lần duy nhất khi
        // class được load) thay vì tạo Regex mới mỗi lần load() được gọi (tức mỗi lần
        // người dùng mở 1 trang chi tiết phim) — cùng tinh thần tối ưu đã áp dụng cho
        // cdnFixRegex, tránh chi phí compile regex lặp lại không cần thiết.
        val animeId = animeIdRegex
            .find(url.substringBefore('?').substringBefore('#').trimEnd('/'))
            ?.groupValues
            ?.get(1)

        if (animeId.isNullOrBlank() || animeId.toIntOrNull() == null) {
            throw IllegalArgumentException("Invalid anime ID from URL")
        }

        // Pre-resolve streaming CDN DNS in background (0 HTTP requests) while user views anime details.
        preResolveStreamingHostsOnce()

        try {
            val (infoResponse, episodeResponse, recsResponse) = coroutineScope {
                val infoTask = async {
                    fetchApi<ApiDetailResponse>("${apiBase()}/anime/info/$animeId?lang=vi")
                }
                val episodesTask = async {
                    fetchApi<ApiEpisodeResponse>("${apiBase()}/anime/$animeId/episodes?lang=vi")
                }
                // SỬA LỖI: "recommendations" chỉ là dữ liệu phụ (gợi ý phim liên quan),
                // không thiết yếu để xem phim. Trước đây recsTask.await() nằm chung
                // trong cùng 1 khối với info/episodes nên nếu endpoint recommendations
                // lỗi/timeout (vốn dễ chập chờn hơn vì không quan trọng bằng, có thể bị
                // server ưu tiên thấp hơn), toàn bộ load() ném exception khiến người
                // dùng KHÔNG xem được phim dù title + danh sách tập vẫn tải bình thường.
                // Bắt lỗi riêng cho recsTask, coi recommendations rỗng nếu lỗi thay vì
                // làm hỏng toàn bộ trang chi tiết phim.
                //
                // SỬA LỖI (structured concurrency): recsTask nằm trong cùng coroutineScope
                // với infoTask/episodesTask — nếu 1 trong 2 task đó lỗi, coroutineScope sẽ
                // tự hủy các sibling còn lại (bao gồm recsTask). "catch (e: Exception)"
                // trần trước đây sẽ nuốt luôn CancellationException đó, khiến recsTask
                // tiếp tục gọi mạng dù phần còn lại của load() đã thất bại và sắp bị vứt
                // bỏ — vừa lãng phí băng thông vừa làm coroutineScope phải chờ 1 request
                // không còn ý nghĩa gì hoàn tất trước khi thực sự ném lỗi ra ngoài.
                val recsTask = async {
                    try {
                        fetchApi<ApiRecommendationResponse>("${apiBase()}/anime/info/$animeId/recommendations?lang=vi")
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        null
                    }
                }
                Triple(infoTask.await(), episodesTask.await(), recsTask.await())
            }

            val detail = infoResponse.data
                ?: throw ErrorLoadingException("Không tải được chi tiết anime (dữ liệu trống).")

            val title = detail.title ?: "Unknown Title"
            val posterUrl = fixUrl(detail.poster)
            val backgroundPosterUrl = fixUrl(detail.cover)
            val plot = detail.description
            val tags = detail.genres
                ?.mapNotNull { it.name }
                ?.filter { it.isNotBlank() }
            val year = parseYear(detail.year, detail.aired_from)
            val tvType = toTvType(detail)
            val showStatus = when (normalizeShowStatus(detail.status)) {
                "ongoing" -> ShowStatus.Ongoing
                "completed" -> ShowStatus.Completed
                else -> null
            }
            val score = detail.score?.toString()?.let { Score.from10(it) }
            val trailerUrls = detail.videos
                ?.mapNotNull { it.url?.takeIf(String::isNotBlank) }
                ?.distinct()

            val actors = detail.characters?.mapNotNull { character ->
                val name = character.name ?: return@mapNotNull null
                ActorData(
                    Actor(name, fixUrl(character.image_url)),
                    roleString = character.role
                )
            }

            val episodeItems = episodeResponse.teams.orEmpty()
                .flatMap { it.groups.orEmpty() }
                .flatMap { it.episodes.orEmpty() }
                .filter { it.id != null && it.number != null }

            val sortedEpisodeGroups = episodeItems
                .groupBy { it.number!! }
                .entries
                .sortedBy { it.key }
                .map { (number, items) ->
                    val ids = items.mapNotNull { it.id }.distinct()
                    val data = ids.joinToString(prefix = "[", postfix = "]")
                    ids to newEpisode(data) {
                        this.name = "Tập $number"
                        this.episode = number
                    }
                }

            synchronized(Session.nextEpisodeMap) {
                for (i in 0 until sortedEpisodeGroups.lastIndex) {
                    val nextIds = sortedEpisodeGroups[i + 1].first
                    if (nextIds.isNotEmpty()) {
                        for (epId in sortedEpisodeGroups[i].first) {
                            Session.nextEpisodeMap[epId] = nextIds
                        }
                    }
                }
            }

            val episodes = sortedEpisodeGroups.map { it.second }

            val recommendations = recsResponse?.data?.mapNotNull { item ->
                val link = fixUrl(item.link) ?: return@mapNotNull null
                createSearchResponse(
                    item.title ?: "",
                    item.poster,
                    link,
                    parseYear(item.year, item.aired_from),
                    resolveEpisodeCount(item.current_episode, item.episodes)
                )
            }

            return newAnimeLoadResponse(title, url, tvType) {
                this.posterUrl = posterUrl
                this.backgroundPosterUrl = backgroundPosterUrl
                this.plot = plot
                this.tags = tags
                this.year = year
                this.showStatus = showStatus
                this.score = score
                this.actors = actors
                this.recommendations = recommendations
                this.episodes = mutableMapOf(DubStatus.Subbed to episodes)
                if (!trailerUrls.isNullOrEmpty()) {
                    addTrailer(trailerUrls)
                }
            }
        } catch (e: ErrorLoadingException) {
            // SỬA LỖI: ErrorLoadingException do fetchApi() ném ra khi phát hiện cần
            // đăng nhập (token hết hạn/không hợp lệ và tự động login lại thất bại)
            // trước đây bị catch (Exception) bên dưới nuốt mất và bọc lại thành một
            // IOException chung chung ("Lỗi tải thông tin phim: ..."), làm mất đi
            // thông báo rõ ràng "Vui lòng mở cài đặt tiện ích để cấu hình tài khoản"
            // mà CloudStream có thể xử lý/hiển thị khác biệt so với lỗi I/O thông
            // thường. Cho lỗi này xuyên qua nguyên vẹn, nhất quán với cách getMainPage()
            // và search() đã xử lý.
            throw e
        } catch (e: CancellationException) {
            // SỬA LỖI: không bọc CancellationException thành IOException — làm vậy sẽ
            // biến 1 tín hiệu hủy coroutine hợp lệ (vd. người dùng thoát màn hình chi
            // tiết phim trước khi load() xong) thành 1 lỗi I/O "thật", có thể khiến
            // CloudStream hiển thị nhầm thông báo lỗi cho người dùng dù không có gì sai.
            throw e
        } catch (e: Exception) {
            throw IOException("Lỗi tải thông tin phim: ${e.message}", e)
        }
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        logD(TAG) { "loadLinks: BẮT ĐẦU data=$data" }

        val episodeIds: List<Int> = parseEpisodeIds(data) ?: run {
            Log.e(TAG, "loadLinks: DỪNG - không parse được data='$data' thành episodeId(s)")
            return false
        }

        logD(TAG) { "loadLinks: episodeIds=$episodeIds" }
        if (episodeIds.isEmpty()) {
            logW(TAG) { "loadLinks: DỪNG - episodeIds rỗng" }
            return false
        }

        val loaded = AtomicBoolean(false)
        val referer = "$mainUrl/"

        // HIỆU NĂNG: các episode được xử lý song song với nhau (map { async { ... } }),
        // và bên trong mỗi episode, mọi server FE/HY của episode đó cũng chạy song song
        // (xem loadEpisodeStreams). Tổng thời gian loadLinks() chỉ còn phụ thuộc vào
        // request/server chậm nhất trong toàn bộ tập hợp, thay vì tổng dồn tuần tự.
        //
        // ĐỘ ỔN ĐỊNH: mỗi episode được bọc trong withTimeoutOrNull(25s) — nếu không có
        // giới hạn này, một server bị treo (CDN không phản hồi nhưng không đóng kết nối
        // để trigger timeout ở tầng OkHttp) có thể khiến awaitAll() bên ngoài chờ vô
        // thời hạn dù các episode/server khác đã xong từ lâu.
        //
        // SỬA LỖI (ngân sách thời gian không khớp): trước đây comment ở đây ước tính "15s
        // watch-info + embed 15s + 1 retry" là đủ trong 25s, nhưng đó là phép cộng sai —
        // watch-info (fetchApi, timeout=15s) chạy TRƯỚC, rồi các stream mới chạy song
        // song, và bên trong nhánh HY, fetchMp4Metadata() có thể tự gọi app.get() TUẦN
        // TỰ tới 2 lần (mỗi lần timeout riêng) nếu lần đầu lỗi/5xx. Trường hợp xấu nhất
        // thực tế là watch-info (tới 15s) + embed lần 1 (tới HY_EMBED_TIMEOUT_MS) + embed
        // lần 2 (tới HY_EMBED_TIMEOUT_MS) chạy TUẦN TỰ trong cùng 1 coroutine con — với
        // giá trị 15s cũ cho mỗi lần embed, tổng có thể lên tới 15+15+15=45s, vượt xa
        // ngân sách 25s và khiến withTimeoutOrNull hủy giữa chừng oan uổng dù server đang
        // phản hồi chậm nhưng vẫn trong giới hạn hợp lý của chính nó. Hạ timeout mỗi lần
        // gọi embed xuống HY_EMBED_TIMEOUT_MS (8s) để tổng trường hợp xấu nhất
        // (15 + 8 + 8 = 31s vẫn hơi vượt, nên đồng thời nới outer timeout xuống còn phụ
        // thuộc vào EPISODE_TIMEOUT_MS bên dưới thay vì hằng số rời rạc) — xem
        // EPISODE_TIMEOUT_MS.
        coroutineScope {
            episodeIds.map { id ->
                async {
                    withTimeoutOrNull(EPISODE_TIMEOUT_MS) {
                        loadEpisodeStreams(id, referer, loaded, subtitleCallback, callback)
                    }
                }
            }.awaitAll()
        }

        logD(TAG) { "loadLinks: KẾT THÚC - loaded=${loaded.get()} cho episodeIds=$episodeIds" }
        return loaded.get()
    }

    /** Tải toàn bộ server (FE/HY/...) của một episode, chạy song song với nhau. */
    private suspend fun loadEpisodeStreams(
        episodeId: Int,
        referer: String,
        loaded: AtomicBoolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ) {
        // SỬA LỖI (structured concurrency): dùng catchNonCancellation() thay vì
        // "catch (e: Exception)" trần — xem ghi chú đầy đủ tại khai báo hàm helper ở đầu
        // file. Quan trọng nhất cho hàm này vì nó luôn được gọi bên trong
        // withTimeoutOrNull(25_000) ở loadLinks(): nếu lỗi mạng thật sự xảy ra CÙNG LÚC
        // timeout kích hoạt, catch trần trước đây có thể vô tình nuốt luôn tín hiệu hủy
        // do timeout gửi xuống, khiến coroutine (và bất kỳ awaitAll() con nào bên trong)
        // không dừng đúng lúc như kỳ vọng.
        catchNonCancellation({
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId gọi watch-info API" }
            val watchResponse: ApiWatchResponse? = fetchWatchResponseSingleFlight(episodeId)
            val streams = watchResponse?.streams
            if (streams == null) {
                Log.e(TAG, "loadEpisodeStreams: episodeId=$episodeId DỪNG - watch-info trả về null hoặc không có 'streams' (watchResponse=$watchResponse)")
                return@catchNonCancellation
            }
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId nhận được ${streams.size} stream(s): ${streams.map { it.server_name to it.player_type }}" }

            val seenSubtitles = java.util.Collections.newSetFromMap(
                java.util.concurrent.ConcurrentHashMap<String, Boolean>()
            )
            val episodeLoaded = coroutineScope {
                streams.map { stream ->
                    async { loadSingleStream(stream, referer, loaded, seenSubtitles, subtitleCallback, callback) }
                }.awaitAll().any { it }
            }
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId hoàn tất, episodeLoaded=$episodeLoaded" }

            // Báo "đã xem" lên hệ thống DCC chỉ khi thực sự lấy được ít nhất 1 link
            // phát cho episode này (tránh cộng điểm cho tập lỗi/rỗng).
            //
            // HIỆU NĂNG: chạy nền (backgroundScope.launch, không await) thay vì chờ
            // tuần tự — markEpisodeWatched() là "best effort" (đã tự nuốt lỗi bên
            // trong), người dùng đã có link phát rồi nên không có lý do gì để loadLinks()
            // phải trì hoãn trả về (và do đó trì hoãn việc player bắt đầu phát) chỉ để
            // chờ 1 request ghi log lịch sử xem hoàn tất.
            if (episodeLoaded) {
                backgroundScope.launch { markEpisodeWatched(episodeId) }
            }
        }, onError = { e ->
            // bỏ qua lỗi từng episode riêng lẻ, không chặn các episode khác
            Log.e(TAG, "loadEpisodeStreams: episodeId=$episodeId LỖI: ${e.message}", e)
        })
    }

    /** Tải một server/stream đơn lẻ (FE hoặc HY) và forward link/subtitle qua callback. */
    private suspend fun loadSingleStream(
        stream: Stream,
        referer: String,
        loaded: AtomicBoolean,
        seenSubtitles: MutableSet<String>,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val url = stream.url
        logD(TAG) { "loadSingleStream: server=${stream.server_name} player_type=${stream.player_type} url=$url" }
        if (url == null || url.isBlank()) {
            logW(TAG) { "loadSingleStream: bỏ qua server=${stream.server_name} vì url rỗng/null" }
            return false
        }

        suspend fun forwardSubtitles() {
            stream.subtitles?.forEach { subtitle ->
                val file = subtitle.file
                if (!file.isNullOrBlank() && seenSubtitles.add(file)) {
                    subtitleCallback(newSubtitleFile(mapSubtitleLabel(subtitle.label ?: "Vietnamese"), file))
                }
            }
        }

        // Server "HY" (Hydrax/Abyss.to) không trả về m3u8 thật, mà là một trang embed
        // chứa metadata mã hóa AES-CTR (xem HydraxExtractor.kt). Phải đi qua
        // HydraxExtractor + HydraxInterceptor thay vì coi url là m3u8 trực tiếp.
        if (HydraxExtractor.isHydraxUrl(url)) {
            logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện là HY (Hydrax), gọi HydraxExtractor.getLinks" }
            // SỬA LỖI (structured concurrency): xem ghi chú tại catchNonCancellation() —
            // giữ nguyên tín hiệu hủy (timeout/sibling lỗi trong awaitAll) thay vì để
            // catch trần nuốt mất, đặc biệt quan trọng vì HydraxExtractor.getLinks() có
            // thể tự thực hiện tới 2 lần gọi mạng tuần tự (retry 1 lần trong
            // fetchMp4Metadata), là nhánh dễ vượt quá ngân sách thời gian cho phép nhất.
            val hyLoaded = catchNonCancellation({
                val hydraxLinks = HydraxExtractor.getLinks(
                    streamUrl = url,
                    providerName = name,
                    serverName = stream.server_name,
                    referer = referer
                )
                hydraxLinks.forEach { callback(it) }
                logD(TAG) { "loadSingleStream: server=${stream.server_name} HY trả về ${hydraxLinks.size} link" }
                hydraxLinks.isNotEmpty()
            }, onError = { e ->
                Log.e(TAG, "loadSingleStream: server=${stream.server_name} HY LỖI: ${e.message}", e)
                false // bỏ qua lỗi riêng của HY, không chặn các server khác
            })
            if (hyLoaded) loaded.set(true)
            forwardSubtitles()
            return hyLoaded
        }

        // External iframe embeds (Google Drive, YouTube, etc.) delegate to CloudStream's extractors
        // instead of failing as invalid M3U8 playlists.
        val isExternalEmbed = url.contains("drive.google.com", ignoreCase = true) ||
            url.contains("youtube.com", ignoreCase = true) ||
            url.contains("youtu.be", ignoreCase = true)
        if (isExternalEmbed) {
            val extracted = catchNonCancellation({
                loadExtractor(url, referer, subtitleCallback, callback)
            }, onError = { e ->
                logW(TAG) { "loadSingleStream: server=${stream.server_name} external extractor lỗi: ${e.message}" }
                false
            })
            if (extracted) loaded.set(true)
            forwardSubtitles()
            return extracted
        }

        // Direct MP4 streams bypass HLS preflight cleanly.
        val isDirectMp4 = url.substringBefore('?').endsWith(".mp4", ignoreCase = true)
        val parsedQuality = parseStreamQuality(stream.quality) ?: Qualities.Unknown.value

        // Chấp nhận mọi server có URL hợp lệ (FE, Backup, ...).
        logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện là FE/khác (mp4=$isDirectMp4 quality=$parsedQuality)" }

        val headers = buildFeHeaders(url, referer)
        if (headers.containsKey("Origin")) {
            logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện url vlogphim.net, thêm Origin=${headers["Origin"]}" }
        }

        // Zero-blocking FE startup:
        // - Cold session (neither URL nor host cookie cached yet): run a single fast preflight to
        //   capture Set-Cookie + warm playlist/seg0.
        // - Warm host (Episode 2+, replay, or preloaded next ep): skip blocking preflight (0ms!)
        //   and trigger single-flight async warm-up so ExoPlayer launches immediately and joins it.
        var cookieHeader: String? = feCookieGet(url) ?: feHostCookieGet(url)
        var preflightOk = false
        var preflightPlaylistText: String? = null
        var preflightFinalUrl: String = url
        if (!isDirectMp4 && cookieHeader == null) catchNonCancellation({
            val preflight = app.get(
                url,
                headers = headers,
                interceptor = interceptor,
                timeout = 5
            )
            preflight.okhttpResponse.use { okResp ->
                preflightFinalUrl = okResp.request.url.toString()
                val contentType = okResp.header("Content-Type") ?: ""
                val setCookies = FeHlsPure.collectRedirectSetCookies(okResp)
                if (setCookies.isNotEmpty()) {
                    cookieHeader = FeHlsPure.mergeCookieHeader(cookieHeader, setCookies)
                    logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận ${setCookies.size} Set-Cookie" }
                }
                if (okResp.isSuccessful) {
                    val declaredLen = okResp.body.contentLength()
                    if (declaredLen <= 512L * 1024L) {
                        val candidate = runCatching {
                            val src = okResp.body.source()
                            if (src.request(512L * 1024L + 1L)) null else src.readUtf8()
                        }.getOrNull()
                        if (candidate != null && candidate.trimStart().startsWith("#EXTM3U")) {
                            preflightPlaylistText = candidate
                        } else if (Log.isLoggable(TAG, Log.DEBUG) && candidate != null) {
                            logW(TAG) { "loadSingleStream: server=${stream.server_name} PREFLIGHT không bắt đầu bằng '#EXTM3U' (ct=$contentType)" }
                        }
                    }
                    preflightOk = true
                } else if (setCookies.isNotEmpty()) {
                    preflightOk = true
                }
            }
        }, onError = { e ->
            logW(TAG) { "loadSingleStream: server=${stream.server_name} PREFLIGHT LỖI khi kiểm tra url=$url: ${e.message}" }
        })

        if (preflightOk) {
            val cookieVal = cookieHeader ?: ""
            feCookiePut(url, cookieVal)
            feHostCookiePut(url, cookieVal)
        }
        val resolvedCookie = cookieHeader
        if (!resolvedCookie.isNullOrEmpty()) {
            headers["Cookie"] = resolvedCookie
        }

        val cachedPlaylistForQuality = preflightPlaylistText ?: if (!isDirectMp4) FeHlsEngine.getCachedPlaylistText(url) else null
        val effectiveQuality = if (parsedQuality != Qualities.Unknown.value) {
            parsedQuality
        } else {
            cachedPlaylistForQuality?.let { FeHlsPure.parseMasterMaxHeight(it) } ?: Qualities.Unknown.value
        }

        // Kick off background variant playlist & segment 0+1 warm-up while ExoPlayer initializes.
        if (!isDirectMp4) {
            val preflightText = preflightPlaylistText
            if (preflightText != null) {
                FeHlsEngine.warmUpFromPlaylist(
                    playlistUrl = url,
                    playlistText = preflightText,
                    playlistHeaders = HashMap(headers),
                    warmSegments = true,
                    finalUrl = preflightFinalUrl
                )
            } else {
                FeHlsEngine.warmUpUrlAsync(url, HashMap(headers), warmSegments = true)
            }
        }

        val feLoaded = catchNonCancellation({
            val linkType = if (isDirectMp4) ExtractorLinkType.VIDEO else ExtractorLinkType.M3U8
            val link = newExtractorLink(name, stream.server_name ?: name, url, linkType) {
                this.referer = referer
                this.headers = headers
                this.quality = effectiveQuality
            }

            logD(TAG) { "loadSingleStream: server=${stream.server_name} link $linkType, gửi callback" }
            callback(link)
            true
        }, onError = { e ->
            Log.e(TAG, "loadSingleStream: server=${stream.server_name} FE LỖI: ${e.message}", e)
            false
        })

        if (feLoaded) loaded.set(true)
        forwardSubtitles()
        return feLoaded
    }

    /**
     * LƯU Ý: Class ẩn danh gốc "Anime47Provider$getVideoInterceptor$1" (triển khai Interceptor)
     * KHÔNG có trong file .cs3 / bản decompile được cung cấp, nên phần dưới đây được suy luận
     * hợp lý từ tên hàm findMpegTsOffset() và regex domain, không phải dịch chính xác 100% từ bytecode gốc.
     * Vui lòng kiểm tra và điều chỉnh lại nếu bạn có bản gốc chính xác hơn.
     */
    override fun getVideoInterceptor(extractorLink: ExtractorLink): Interceptor? {
        // Link Hydrax/Abyss trỏ về host relay nội bộ (xem HydraxExtractor.buildRelayUrl);
        // mọi request Range của player phải đi qua HydraxInterceptor để dịch sang giao thức
        // segment-token thật của Abyss. Không chạm vào logic CDN nonprofit.asia bên dưới.
        if (extractorLink.url.contains(HydraxExtractor.RELAY_HOST)) {
            return HydraxInterceptor
        }
        return feVideoInterceptor
    }

    // Reusable interceptor instance for FE/nonprofit.asia streams (avoids per-link lambda allocation).
    private val feVideoInterceptor = Interceptor { chain ->
            var request = chain.request()

            // SỬA LỖI (root cause thật sự của "Sorry, you have been blocked" trên CDN
            // segment): loadSingleStream() gắn cứng header "authority" = host của
            // pl.vlogphim.net (domain playlist gốc) + "Origin" = referer vào toàn bộ
            // ExtractorLink. Cloudstream/OkHttp áp các header này cho MỌI request phái
            // sinh từ cùng player session, kể cả các request tới segment nằm trên domain
            // HOÀN TOÀN KHÁC (cdn4.nonprofit.asia, cdn6.nonprofit.asia...) được liệt kê
            // bên trong sub-playlist m3u8. Hệ quả: request tới CDN segment mang header
            // "authority: pl.vlogphim.net" không khớp Host thật (nonprofit.asia) — bị
            // Cloudflare trên CDN đó coi là request giả mạo/bất thường và trả về trang
            // chặn "Sorry, you have been blocked" (đã xác nhận qua ảnh chụp thực tế),
            // với Content-Type bị đội lốt "image/png" khiến trước đây bị hiểu lầm là ảnh
            // PNG thật. Sửa: nếu host thật của request KHÁC domain mà header
            // "authority"/"Origin" đang trỏ tới, loại bỏ 2 header đó (để OkHttp tự set
            // đúng theo Host thật) trước khi cho request đi tiếp.
            val requestHost = request.url.host
            val authorityHeader = request.header("authority")
            val originHeader = request.header("Origin")
            val isNonprofit = FeHlsPure.isNonprofitCdnUrl(request.url.toString())
            if ((authorityHeader != null && !authorityHeader.equals(requestHost, ignoreCase = true)) ||
                (isNonprofit && originHeader != null)
            ) {
                logD(TAG) { "getVideoInterceptor: dọn header authority/Origin lệch domain cho host=$requestHost" }
                request = request.newBuilder()
                    .removeHeader("authority")
                    .removeHeader("Origin")
                    .build()
            }

            // 1. Zero-RTT RAM cache hit for preflighted/pre-warmed .m3u8 playlists.
            FeHlsEngine.getCachedPlaylistResponse(request)?.let { cachedPlaylistResp ->
                StreamHealthStats.segmentsSeen.incrementAndGet()
                return@Interceptor cachedPlaylistResp
            }

            // 2. Accelerated FE HLS segment path: RAM cache hit (instant seek), progressive in-flight
            // prefetch join, or urgent progressive streaming with parallel lookahead + cancel-on-seek.
            if (isNonprofit) {
                FeHlsEngine.serveSegmentOrNull(request)?.let { acceleratedResp ->
                    StreamHealthStats.segmentsSeen.incrementAndGet()
                    StreamHealthStats.maybeLogSummary(TAG)
                    return@Interceptor acceleratedResp
                }
            }

            val interceptorStartMs = System.currentTimeMillis()
            StreamHealthStats.segmentsSeen.incrementAndGet()

            // THÔNG LƯỢNG (throughput) THEO TỪNG CDN CON: log riêng thời gian chain.proceed()
            // (thời gian mạng thật, bao gồm cả thời gian server phản hồi header — KHÔNG tính
            // thời gian đọc body vì response ở đây mới chỉ có header) và host thật
            // (cdn1..cdn7.nonprofit.asia) để so sánh: nếu 1 CDN con cụ thể luôn chậm hơn hẳn
            // hoặc hay timeout hơn các CDN khác, sẽ lộ ra qua việc lọc log theo "cdnHost=".
            val proceedStartMs = System.currentTimeMillis()
            var response = chain.proceed(request)
            // Fast single retry for transient CDN edge errors (429/502/503/504) on idempotent GETs.
            if (isTransientHttpCode(response.code) && request.method.equals("GET", ignoreCase = true)) {
                val failedCode = response.code
                response.close()
                StreamHealthStats.transientRetries.incrementAndGet()
                logW(TAG) { "getVideoInterceptor: HTTP $failedCode từ host=${request.url.host}, retry nhanh 1 lần sau 120ms" }
                try {
                    Thread.sleep(120L)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    throw IOException("Interrupted during FE retry")
                }
                response = chain.proceed(request)
            }
            val proceedMs = System.currentTimeMillis() - proceedStartMs
            val requestUrl = request.url.toString()
            val cdnHost = request.url.host

            // CHẨN ĐOÁN (log tổng quát): trước đây interceptor chỉ log khi request khớp
            // cdnFixRegex (domain "nonprofit.asia"), nên nếu segment video thật sự nằm
            // trên MỘT DOMAIN KHÁC (vd. chính pl.vlogphim.net khi resolve URL tương đối
            // "/m3u8/<hash>/<token>" từ master playlist), request đó lọt qua hoàn toàn
            // không để lại log nào — trông như "im lặng" dù player vẫn đang gọi mạng thật.
            // Log 1 dòng ngắn cho MỌI request đi qua interceptor này (không lọc domain)
            // để luôn thấy được domain/host thật ExoPlayer đang gọi khi phát, tách biệt
            // khỏi khối xử lý "fix" bên dưới (vẫn chỉ chạy cho nonprofit.asia như cũ).
            logD(TAG) { "getVideoInterceptor: request qua đây -> host=${request.url.host} path=${request.url.encodedPath} HTTP code=${response.code} Content-Type=${response.header("Content-Type")}" }

            // Index any non-cached playlist (.m3u8) passing through (redirect-safe) so master
            // playlists and adaptive bitrate switches get full lookahead prefetch & cancel-on-seek.
            val contentType = response.header("Content-Type") ?: ""
            if (response.isSuccessful &&
                (contentType.contains("mpegurl", ignoreCase = true) || requestUrl.contains("/m3u8/"))
            ) {
                runCatching {
                    response.body.source().peek().use { peekedSource ->
                        if (!peekedSource.request(512L * 1024L + 1L)) {
                            val playlistText = peekedSource.readUtf8()
                            if (playlistText.trimStart().startsWith("#EXTM3U")) {
                                val finalUrl = response.request.url.toString()
                                val reqHdrs = LinkedHashMap<String, String>(8)
                                for (i in 0 until request.headers.size) {
                                    reqHdrs[request.headers.name(i)] = request.headers.value(i)
                                }
                                FeHlsEngine.warmUpFromPlaylist(
                                    playlistUrl = requestUrl,
                                    playlistText = playlistText,
                                    playlistHeaders = reqHdrs,
                                    warmSegments = true,
                                    finalUrl = finalUrl
                                )
                            }
                        }
                    }
                }.onFailure { e ->
                    logW(TAG) { "getVideoInterceptor: url=$requestUrl không index được playlist: ${e.message}" }
                }
            }

            if (!isNonprofit || !response.isSuccessful) {
                return@Interceptor response
            }

            logD(TAG) { "getVideoInterceptor: nonprofit.asia CDN pass-through, cdnHost=$cdnHost url=$requestUrl HTTP code=${response.code} Content-Type=${response.header("Content-Type")} Content-Length=${response.header("Content-Length")} thời gian proceed=${proceedMs}ms" }
            StreamHealthStats.recordCdnProceed(cdnHost, proceedMs)

            val body = response.body
            val originalLength = body.contentLength()

            try {
                // ZERO-COPY O(1) FAST-PATH:
                // Instead of blocking for 64 KiB + copying a ByteArray + scanning 22,610 bytes on
                // every segment, check unwrapped TS (offset 0, 377B) or the last known PNG-wrapper
                // offset for this CDN host (typically 22,610 -> waits only 22.4 KiB, 0B allocated,
                // 3 byte checks). Falls back to the full 64 KiB scan only on mismatch.
                val source = body.source()
                val learnedOffset = lastGoodOffsetByHost[cdnHost]
                val expectedOffset = learnedOffset ?: EXPECTED_TS_OFFSET
                var offset = -1
                var peekedBytesArray: ByteArray? = null
                var peekedBytes = 0L

                val peeked = source.peek()
                try {
                    // Check raw unwrapped MPEG-TS (needs only 377 bytes)
                    val hasMinSync = peeked.request(TS_PACKET_SIZE * 2L + 1L)
                    val pBuf = peeked.buffer
                    if (hasMinSync &&
                        pBuf[0L] == 0x47.toByte() &&
                        pBuf[TS_PACKET_SIZE.toLong()] == 0x47.toByte() &&
                        pBuf[TS_PACKET_SIZE * 2L] == 0x47.toByte()
                    ) {
                        offset = 0
                        peekedBytes = pBuf.size
                        StreamHealthStats.fastPathHits.incrementAndGet()
                    } else if (expectedOffset > 0 && hasPngMagicBuffer(pBuf)) {
                        val needed = expectedOffset.toLong() + TS_PACKET_SIZE * 2L + 1L
                        if (peeked.request(needed) &&
                            pBuf[expectedOffset.toLong()] == 0x47.toByte() &&
                            pBuf[expectedOffset.toLong() + TS_PACKET_SIZE] == 0x47.toByte() &&
                            pBuf[expectedOffset.toLong() + TS_PACKET_SIZE * 2L] == 0x47.toByte()
                        ) {
                            offset = expectedOffset
                            peekedBytes = needed
                            StreamHealthStats.fastPathHits.incrementAndGet()
                        } else if (originalLength > expectedOffset.toLong() &&
                            originalLength < needed &&
                            peeked.request(originalLength) &&
                            FeHlsPure.hasValidShortPngWrappedTsBuffer(
                                pBuf, expectedOffset, originalLength, isKnownHostOffset = (learnedOffset != null)
                            )
                        ) {
                            offset = expectedOffset
                            peekedBytes = originalLength
                            StreamHealthStats.fastPathHits.incrementAndGet()
                        }
                    }

                    // Slow path: expand peek to full 64 KiB and run complete scan.
                    if (offset < 0) {
                        StreamHealthStats.fullScanHits.incrementAndGet()
                        peeked.request(TS_SYNC_PEEK_BYTES)
                        val availToCopy = minOf(pBuf.size, TS_SYNC_PEEK_BYTES)
                        val arr = pBuf.readByteArray(availToCopy)
                        peekedBytesArray = arr
                        peekedBytes = arr.size.toLong()

                        if (peekedBytes < TS_SYNC_PEEK_BYTES) {
                            StreamHealthStats.peekShort.incrementAndGet()
                            logW(TAG) { "getVideoInterceptor: PEEK_SHORT cdnHost=$cdnHost url=$requestUrl chỉ peek được $peekedBytes/$TS_SYNC_PEEK_BYTES byte" }
                        }
                        val hasPngMagic = arr.size >= PNG_MAGIC.size &&
                            PNG_MAGIC.indices.all { arr[it] == PNG_MAGIC[it] }
                        if (!hasPngMagic && peekedBytes > 0) {
                            StreamHealthStats.badMagic.incrementAndGet()
                            logW(TAG) { "getVideoInterceptor: PEEK_BAD_MAGIC cdnHost=$cdnHost url=$requestUrl 8 byte đầu=[${(0 until minOf(8, arr.size)).joinToString(" ") { "%02x".format(arr[it]) }}]" }
                        }
                        offset = findMpegTsOffset(arr)
                        val effectiveTotal = if (originalLength > 0L) originalLength else arr.size.toLong()
                        if (offset < 0 && effectiveTotal in 200L until TS_SYNC_PEEK_BYTES) {
                            offset = FeHlsPure.detectShortTrailingTsOffset(
                                arr, arr.size, expectedOffset, effectiveTotal, isKnownHostOffset = (learnedOffset != null)
                            )
                        }
                        if (offset > 0) {
                            lastGoodOffsetByHost[cdnHost] = offset
                        }
                    }
                } finally {
                    peeked.close()
                }

                logD(TAG) {
                    val sampleHex = peekedBytesArray?.let { arr ->
                        (0 until minOf(16, arr.size)).joinToString(" ") { "%02x".format(arr[it]) }
                    } ?: "fast-path"
                    "getVideoInterceptor: nonprofit.asia cdnHost=$cdnHost url=$requestUrl peeked=$peekedBytes hex=[$sampleHex] offset=$offset"
                }
                StreamHealthStats.nonprofitSegments.incrementAndGet()
                if (offset > 0) {
                    StreamHealthStats.offsetFoundFirstPeek.incrementAndGet()
                    StreamHealthStats.recordOffset(offset)
                    if (offset != EXPECTED_TS_OFFSET) {
                        logW(TAG) { "getVideoInterceptor: OFFSET_MISMATCH cdnHost=$cdnHost url=$requestUrl offset=$offset KHÁC $EXPECTED_TS_OFFSET" }
                    }
                } else if (offset == 0) {
                    StreamHealthStats.offsetZero.incrementAndGet()
                }
                if (offset < 0) {
                    val arr = peekedBytesArray ?: ByteArray(0)
                    val asIso = String(arr, Charsets.ISO_8859_1)
                    val looksLikeCloudflareBlock = CLOUDFLARE_BLOCK_MARKERS.any {
                        asIso.contains(it, ignoreCase = true)
                    }
                    if (looksLikeCloudflareBlock) {
                        StreamHealthStats.cloudflareBlockSuspected.incrementAndGet()
                        Log.e(TAG, "getVideoInterceptor: nonprofit.asia url=$requestUrl NGHI VẤN đây là TRANG CHẶN CLOUDFLARE giả dạng Content-Type image/png (tìm thấy chuỗi 'cloudflare'/'blocked'/'<html' trong $peekedBytes byte đầu) -> KHÔNG PHẢI segment video thật, cần xử lý challenge Cloudflare thay vì tìm sync-byte")
                    } else {
                        logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl KHÔNG tìm thấy byte đồng bộ MPEG-TS (0x47) trong $peekedBytes byte đầu, cũng KHÔNG có dấu hiệu trang chặn Cloudflare -> thử fallback OkHttp thuần" }
                    }

                    if (!looksLikeCloudflareBlock) {
                        StreamHealthStats.fallbackTriggered.incrementAndGet()
                        val fallbackResult = runCatching {
                            val fallbackClient = fallbackOkHttpClient
                            val fallbackReqBuilder = Request.Builder()
                                .url(requestUrl)
                                .header("Referer", request.header("Referer") ?: "")
                                .header("Accept-Encoding", "identity")
                                .header("Sec-Fetch-Dest", "video")
                                .header("Sec-Fetch-Mode", "no-cors")
                                .header("Sec-Fetch-Site", "cross-site")
                            // Preserve Cookie and User-Agent so CDN hotlink/session checks pass on fallback.
                            request.header("Cookie")?.let { fallbackReqBuilder.header("Cookie", it) }
                            request.header("User-Agent")?.let { fallbackReqBuilder.header("User-Agent", it) }
                            fallbackClient.newCall(fallbackReqBuilder.build()).execute().use { resp ->
                                if (resp.isSuccessful) resp.body.bytes() else null
                            }
                        }
                        val fallbackBytes = fallbackResult.getOrNull()
                        if (fallbackBytes != null && fallbackBytes.isNotEmpty()) {
                            var fallbackOffset = findMpegTsOffset(fallbackBytes)
                            if (fallbackOffset < 0) {
                                fallbackOffset = FeHlsPure.detectShortTrailingTsOffset(
                                    fallbackBytes, fallbackBytes.size, expectedOffset,
                                    fallbackBytes.size.toLong(), isKnownHostOffset = (learnedOffset != null)
                                )
                            }
                            logD(TAG) {
                                val fallbackHex = (0 until minOf(16, fallbackBytes.size)).joinToString(" ") { "%02x".format(fallbackBytes[it]) }
                                "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback trả về ${fallbackBytes.size} byte, hex=[$fallbackHex], offset=$fallbackOffset"
                            }
                            if (fallbackOffset >= 0) {
                                if (fallbackOffset > 0) {
                                    lastGoodOffsetByHost[cdnHost] = fallbackOffset
                                }
                                StreamHealthStats.fallbackSucceeded.incrementAndGet()
                                logD(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback THÀNH CÔNG, tìm thấy segment TS thật" }
                                val trimmed = if (fallbackOffset > 0) {
                                    fallbackBytes.copyOfRange(fallbackOffset, fallbackBytes.size)
                                } else {
                                    fallbackBytes
                                }
                                val fallbackBody = trimmed.toResponseBody(body.contentType())
                                // Close the original response body before replacing it so its OkHttp socket is not leaked.
                                body.close()
                                StreamHealthStats.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                                StreamHealthStats.maybeLogSummary(TAG)
                                return@Interceptor response.newBuilder()
                                    .header("Content-Length", trimmed.size.toString())
                                    .body(fallbackBody)
                                    .build()
                            } else {
                                StreamHealthStats.fallbackFailed.incrementAndGet()
                                logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback CŨNG không tìm được sync-byte -> giữ nguyên response gốc" }
                            }
                        } else {
                            StreamHealthStats.fallbackFailed.incrementAndGet()
                            logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback thất bại hoặc rỗng (${fallbackResult.exceptionOrNull()?.message}), giữ nguyên response gốc" }
                        }
                    }
                } else if (offset > 0) {
                    source.skip(offset.toLong())

                    // Zero-allocation 1-byte sync verification directly from Okio's already-buffered source.
                    val verifyByte: Byte? = if (source.buffer.size >= 1L) {
                        source.buffer[0L]
                    } else {
                        runCatching {
                            if (source.request(1L)) source.buffer[0L] else null
                        }.getOrNull()
                    }
                    if (verifyByte != null && verifyByte != 0x47.toByte()) {
                        StreamHealthStats.offsetVerifyFailed.incrementAndGet()
                        lastGoodOffsetByHost.remove(cdnHost)
                        Log.e(TAG, "getVideoInterceptor: OFFSET_VERIFY_FAILED cdnHost=$cdnHost url=$requestUrl sau khi skip($offset) byte đầu tiên = 0x${"%02x".format(verifyByte.toInt() and 0xFF)} (mong đợi 0x47)")
                    } else if (verifyByte == null) {
                        logW(TAG) { "getVideoInterceptor: OFFSET_VERIFY_EOF cdnHost=$cdnHost url=$requestUrl sau khi skip($offset) không còn byte nào để verify" }
                    } else {
                        StreamHealthStats.offsetVerifyOk.incrementAndGet()
                    }
                }

                val fixedLength = if (offset > 0 && originalLength > offset) {
                    originalLength - offset
                } else if (offset > 0 && originalLength >= 0) {
                    -1L
                } else {
                    originalLength
                }

                val fixedBody = object : ResponseBody() {
                    override fun contentType() = body.contentType()
                    override fun contentLength() = fixedLength
                    override fun source() = source
                }

                val responseBuilder = response.newBuilder().body(fixedBody)
                // Đồng bộ header Content-Length với body thật sự trả về — tránh lệch giữa
                // header (vẫn phản ánh kích thước gốc từ server) và dữ liệu thật (đã bị cắt
                // bớt `offset` byte), có thể khiến client HTTP nghiêm ngặt xử lý sai/cắt cụt.
                if (offset > 0) {
                    if (fixedLength >= 0) {
                        responseBuilder.header("Content-Length", fixedLength.toString())
                    } else {
                        responseBuilder.removeHeader("Content-Length")
                    }
                }
                StreamHealthStats.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                StreamHealthStats.maybeLogSummary(TAG)
                val totalMs = System.currentTimeMillis() - interceptorStartMs
                logD(TAG) { "getVideoInterceptor: THROUGHPUT cdnHost=$cdnHost offset=$offset contentLength=$fixedLength thời gian proceed=${proceedMs}ms tổng xử lý interceptor=${totalMs}ms" }
                responseBuilder.build()
            } catch (e: IOException) {
                // Đọc/skip source thất bại giữa chừng (mạng gián đoạn): trả lỗi gốc cho
                // player xử lý (retry/next server) thay vì làm crash luồng phát video.
                StreamHealthStats.ioExceptions.incrementAndGet()
                StreamHealthStats.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                StreamHealthStats.maybeLogSummary(TAG)
                Log.e(TAG, "getVideoInterceptor: nonprofit.asia cdnHost=$cdnHost url=$requestUrl IOException khi đọc/skip source: ${e.message}", e)
                response
            }
        }

    // SỬA LỖI (build): Kotlin chỉ cho phép 1 companion object mỗi class — trước đây có
    // 2 khai báo "companion object" tách biệt (1 ẩn danh cho cdnFixRegex, 1 tên
    // "Session" cho sharedCachedToken) trong cùng file, đây là lỗi biên dịch. Gộp lại
    // thành 1 companion object "Session" duy nhất chứa cả hai.
    companion object Session {
        // Ngân sách thời gian tối đa cho toàn bộ 1 episode (watch-info + mọi server song
        // song). Đủ rộng cho trường hợp xấu nhất: watch-info (WATCH_INFO_TIMEOUT_MS) rồi
        // TUẦN TỰ 2 lần gọi embed Hydrax (mỗi lần tối đa HydraxExtractor.HY_EMBED_TIMEOUT_MS,
        // xem ghi chú tại loadLinks()) cộng dư ~2s cho các bước xử lý CPU (decrypt/parse).
        // 15s + 8s + 8s + 2s dư = 33s -> làm tròn lên 35s để không cắt oan các trường hợp
        // hợp lệ nhưng chậm, trong khi vẫn đủ chặt để không treo vô hạn khi 1 server thật
        // sự bị treo.
        const val EPISODE_TIMEOUT_MS = 35_000L

        // Biên dịch 1 lần duy nhất cho toàn bộ vòng đời class thay vì mỗi lần gọi.
        private val apiJsPathRegex = Regex("/assets/[A-Za-z0-9._-]*[Aa]pi[A-Za-z0-9._-]*\\.js")
        private val apiUrlRegex = Regex("https://[a-zA-Z0-9.-]+/api")

        @Volatile private var fallbackClientInitialized = false

        // Lazy fallback client: only allocated if fast-path + 64 KiB peek both fail to find TS sync.
        private val fallbackOkHttpClient: OkHttpClient by lazy {
            fallbackClientInitialized = true
            OkHttpClient.Builder()
                .connectionPool(okhttp3.ConnectionPool(4, 3, java.util.concurrent.TimeUnit.MINUTES))
                .dispatcher(okhttp3.Dispatcher().apply { maxRequests = 12; maxRequestsPerHost = 6 })
                .protocols(listOf(okhttp3.Protocol.HTTP_2, okhttp3.Protocol.HTTP_1_1))
                .retryOnConnectionFailure(true)
                .connectTimeout(6, java.util.concurrent.TimeUnit.SECONDS)
                .readTimeout(12, java.util.concurrent.TimeUnit.SECONDS)
                .writeTimeout(10, java.util.concurrent.TimeUnit.SECONDS)
                .build()
        }

        fun evictIdleConnectionsIfInitialized() {
            if (fallbackClientInitialized) runCatching { fallbackOkHttpClient.connectionPool.evictAll() }
        }

        // SỬA LỖI (root cause thật sự: cửa sổ peek quá nhỏ, không phải TLS
        // fingerprinting): log thực tế cho thấy offset đồng bộ MPEG-TS thật của mọi
        // segment CDN nonprofit.asia LUÔN LÀ 22610 byte — cố định tuyệt đối bất kể kích
        // thước file (594KB tới 8.9MB), tức đây là kích thước MỘT LỚP "VỎ BỌC" PNG giả
        // cố định mà CDN dùng để che giấu segment TS thật, không phải ảnh PNG ngẫu
        // nhiên hay trang chặn Cloudflare. Cửa sổ peek cũ (6016 byte = 188*32, kích
        // thước 1 segment TS "sạch" điển hình) quá nhỏ so với 22610 byte của vỏ bọc
        // này -> luôn tìm KHÔNG THẤY sync-byte ở lần peek đầu, phải trông cậy vào
        // fallback (tải lại toàn bộ segment lần 2, tốn gấp đôi băng thông mỗi segment)
        // mới tìm được. Tăng ngưỡng lên 64KB — đủ dư so với 22610 byte đã quan sát, có
        // biên độ an toàn nếu CDN đổi kích thước vỏ theo thời gian — để lần peek ĐẦU
        // TIÊN đã xử lý được ngay, không cần phụ thuộc fallback cho trường hợp phổ biến
        // này nữa (fallback vẫn được GIỮ NGUYÊN làm phương án dự phòng cuối cho các case
        // hiếm mà vỏ bọc còn dài hơn cả ngưỡng mới).
        private const val TS_SYNC_PEEK_BYTES = 65536L

        private val PNG_MAGIC = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)
        private val CLOUDFLARE_BLOCK_MARKERS = listOf("cloudflare", "sorry, you have been blocked", "blocked", "<html")
        private val STREAMING_DNS_HOSTS = listOf(
            "pl.vlogphim.net",
            "abysscdn.com",
            "cdn2.nonprofitimgs.asia",
            "cdn4.nonprofitimgs.asia",
            "cdn6.nonprofitimgs.asia",
            "cdn7.nonprofitimgs.asia"
        )

        private fun hasPngMagicBuffer(buf: okio.Buffer): Boolean {
            if (buf.size < PNG_MAGIC.size.toLong()) return false
            for (i in PNG_MAGIC.indices) {
                if (buf[i.toLong()] != PNG_MAGIC[i]) return false
            }
            return true
        }

        // HIỆU NĂNG: biên dịch 1 lần duy nhất thay vì mỗi lần gọi load() (tức mỗi lần
        // người dùng mở 1 trang chi tiết phim).
        private val animeIdRegex = Regex("(\\d+)(?:\\.html|/)?$")

        private const val PROACTIVE_REFRESH_COOLDOWN_MS = 15_000L

        // Dùng chung cho mọi instance (Cloudstream chỉ tạo 1 instance provider trong
        // thực tế), cho phép Settings vô hiệu hoá token + cache ngay lập tức khi đổi/xoá tài khoản.
        val sharedCachedToken = java.util.concurrent.atomic.AtomicReference<String?>(null)
        internal val sharedRefreshToken = java.util.concurrent.atomic.AtomicReference<String?>(null)
        internal val sharedTokenExpiresAtMs = AtomicLong(0L)
        internal val proactiveRefreshInFlight = AtomicBoolean(false)
        internal val lastProactiveRefreshAttemptMs = AtomicLong(0L)
        internal val sharedCheckinDone = AtomicBoolean(false)
        internal val checkinInFlight = AtomicBoolean(false)
        internal val lastStreamingDnsWarmMs = AtomicLong(0L)
        internal val apiCache = java.util.concurrent.ConcurrentHashMap<String, Pair<Long, String>>()
        internal val apiInflightLocks = java.util.concurrent.ConcurrentHashMap<String, RefMutex>()
        internal val watchInflightLocks = java.util.concurrent.ConcurrentHashMap<Int, RefMutex>()
        internal val feCookieCache = java.util.concurrent.ConcurrentHashMap<String, Pair<Long, String>>()
        internal val feCookieByHost = java.util.concurrent.ConcurrentHashMap<String, Pair<Long, String>>()
        internal val watchPreloadCache = java.util.concurrent.ConcurrentHashMap<Int, Pair<Long, ApiWatchResponse>>()
        internal val nextEpisodeMap = object : LinkedHashMap<Int, List<Int>>(64, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Int, List<Int>>?): Boolean = size > 128
        }
        internal val prewarmedNextEpisodes = object : LinkedHashMap<Int, Pair<Int, Long>>(32, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Int, Pair<Int, Long>>?): Boolean = size > 64
        }
        // Learned PNG-wrapper offset per CDN host (backed by decoupled FeStreamHealth).
        internal val lastGoodOffsetByHost get() = FeStreamHealth.lastGoodOffsetByHost

        /** Trims provider API/watch caches on OS `ComponentCallbacks2` signals while keeping auth tokens intact. */
        fun trimMemory(retainRatio: Double) {
            if (retainRatio <= 0.25) {
                apiCache.clear()
                watchPreloadCache.clear()
            }
            if (retainRatio <= 0.0) {
                feCookieCache.clear()
                synchronized(nextEpisodeMap) { nextEpisodeMap.clear() }
                synchronized(prewarmedNextEpisodes) { prewarmedNextEpisodes.clear() }
            }
        }

        /** Gọi khi người dùng đổi hoặc xoá thông tin đăng nhập từ màn hình cài đặt. */
        fun invalidateCachedSession() {
            sharedCachedToken.set(null)
            sharedRefreshToken.set(null)
            sharedTokenExpiresAtMs.set(0L)
            proactiveRefreshInFlight.set(false)
            lastProactiveRefreshAttemptMs.set(0L)
            sharedCheckinDone.set(false)
            checkinInFlight.set(false)
            apiCache.clear()
            feCookieCache.clear()
            feCookieByHost.clear()
            watchPreloadCache.clear()
            synchronized(prewarmedNextEpisodes) { prewarmedNextEpisodes.clear() }
            FeHlsEngine.clearAll()
            HydraxInterceptor.clearCacheIfNonEmpty()
        }

        // Shared telemetry counters backed by top-level FeStreamHealth so FeHlsEngine has zero MainAPI dependency.
        internal val StreamHealthStats get() = FeStreamHealth

        // Offset "vỏ bọc" PNG giả cố định đã quan sát thực tế (xem ghi chú tại TS_SYNC_PEEK_BYTES).
        internal const val EXPECTED_TS_OFFSET = FeStreamHealth.EXPECTED_TS_OFFSET
    }
    // ===================== Data classes (API models) =====================

    data class LoginRequest(
        val login: String,
        val password: String
    )

    data class RefreshTokenRequest(
        val refresh_token: String
    )

    data class LoginResponse(
        val access_token: String?,
        val refresh_token: String?,
        val expires_in: Long? = null
    )

    data class GenreInfo(
        val name: String?
    )

    data class CharacterInfo(
        val name: String?,
        val role: String?,
        val image_url: String?
    )

    data class Post(
        val id: Int? = null,
        val title: String? = null,
        val slug: String? = null,
        val link: String? = null,
        val poster: String? = null,
        val image: String? = null,
        val posterUrl: String? = null,
        val episodes: String? = null,
        val current_episode: String? = null,
        val totalEpisodes: String? = null,
        val type: String? = null,
        val status: String? = null,
        val year: String? = null,
        val aired_from: String? = null
    )

    data class ApiPagination(
        val current_page: Int? = null,
        val last_page: Int? = null,
        val per_page: Int? = null,
        val total: Int? = null
    )

    data class ApiFilterData(
        val posts: List<Post>? = null,
        val pagination: ApiPagination? = null
    )

    data class ApiFilterResponse(
        val success: Boolean? = null,
        val message: String? = null,
        val data: ApiFilterData? = null
    )

    data class ApiHomeListResponse(
        val data: List<Post>? = null
    )

    data class ApiTopAnimeResponse(
        val day: List<Post>? = null,
        val week: List<Post>? = null,
        val month: List<Post>? = null,
        val year: List<Post>? = null,
        val all: List<Post>? = null
    )

    data class VideoItem(
        val url: String?
    )

    data class DetailPost(
        val id: Int? = null,
        val title: String? = null,
        val description: String? = null,
        val poster: String? = null,
        val cover: String? = null,
        val type: String? = null,
        val status: String? = null,
        val year: String? = null,
        val aired_from: String? = null,
        val genres: List<GenreInfo>? = null,
        val videos: List<VideoItem>? = null,
        val score: Double? = null,
        val characters: List<CharacterInfo>? = null
    )

    data class ApiDetailResponse(
        val data: DetailPost? = null
    )

    data class EpisodeListItem(
        val id: Int? = null,
        val number: Int? = null,
        val title: String? = null
    )

    data class EpisodeGroup(
        val name: String? = null,
        val episodes: List<EpisodeListItem>? = null
    )

    data class EpisodeTeam(
        val team_name: String? = null,
        val groups: List<EpisodeGroup>? = null
    )

    data class ApiEpisodeResponse(
        val teams: List<EpisodeTeam>? = null
    )

    data class SubtitleItem(
        val file: String? = null,
        val label: String? = null
    )

    data class Stream(
        val url: String? = null,
        val server_name: String? = null,
        val player_type: String? = null,
        val quality: String? = null,
        val is_default: Boolean? = null,
        val code: String? = null,
        val subtitles: List<SubtitleItem>? = null
    )

    data class WatchAnimeInfo(
        val id: Int? = null,
        val title: String? = null,
        val slug: String? = null,
        val thumbnail: String? = null
    )

    data class ApiWatchResponse(
        val id: Int? = null,
        val streams: List<Stream>? = null,
        val anime: WatchAnimeInfo? = null
    )

    data class RecommendationItem(
        val id: Int? = null,
        val title: String? = null,
        val link: String? = null,
        val poster: String? = null,
        val type: String? = null,
        val year: String? = null,
        val aired_from: String? = null,
        val episodes: String? = null,
        val current_episode: String? = null
    )

    data class ApiRecommendationResponse(
        val data: List<RecommendationItem>? = null
    )

    data class SearchItem(
        val id: Int? = null,
        val title: String? = null,
        val link: String? = null,
        val image: String? = null,
        val type: String? = null,
        val episodes: String? = null,
        val current_episode: String? = null
    )

    data class ApiSearchResponse(
        val results: List<SearchItem>? = null,
        val has_more: Boolean? = null
    )
}
