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
import kotlinx.coroutines.withContext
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

private val QUALITY_WH_REGEX = Regex("""(\d{3,4})\s*[xX×]\s*(\d{3,4})""")
private val QUALITY_P_REGEX = Regex("""(?<![0-9])(\d{3,4})\s*p(?![a-z0-9])""", RegexOption.IGNORE_CASE)
private val QUALITY_STD_NUM_REGEX = Regex("""(?<![0-9])(2160|1440|1080|720|540|480|360|240|144)(?![0-9])""")

/**
 * Pure helper: parses stream quality label (e.g. "1080p", "MP4 1080p", "x264 1080p", "1920x1080",
 * "Full HD", "FHD", "2K", "HD") to height int, or null if unknown.
 */
internal fun parseStreamQuality(quality: String?): Int? {
    if (quality.isNullOrBlank()) return null
    val lower = quality.trim().lowercase(Locale.ROOT)
    QUALITY_WH_REGEX.find(lower)?.let { m ->
        val w = m.groupValues[1].toIntOrNull() ?: 0
        val h = m.groupValues[2].toIntOrNull() ?: 0
        if (h >= 144) return FeHlsPure.normalizeResolutionHeight(w, h)
    }
    QUALITY_P_REGEX.find(lower)?.groupValues?.get(1)?.toIntOrNull()?.takeIf { it >= 144 }?.let { return it }
    QUALITY_STD_NUM_REGEX.find(lower)?.groupValues?.get(1)?.toIntOrNull()?.let { return it }
    when {
        lower.contains("4k") || lower.contains("uhd") -> return 2160
        lower.contains("2k") || lower.contains("qhd") -> return 1440
        lower.contains("fhd") || lower.contains("full hd") || lower.contains("fullhd") -> return 1080
        lower.contains("hd") -> return 720
        lower.contains("sd") -> return 480
    }
    return lower.toIntOrNull()?.takeIf { it >= 144 }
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

/**
 * Pure helper: parses raw episode number strings (e.g. `"12"`, `"12.5"`, `"OVA"`, `"Special 1"`)
 * into `(sortOrder, integerEpisodeOrNull)` so fractional or non-numeric episode numbers never
 * break JSON deserialization or episode ordering.
 */
internal fun parseEpisodeSortKey(rawNumber: String?): Pair<Double, Int?> {
    val trimmed = rawNumber?.trim().orEmpty()
    if (trimmed.isEmpty()) return Double.MAX_VALUE to null
    val asDouble = trimmed.toDoubleOrNull()
    if (asDouble != null && !asDouble.isNaN() && !asDouble.isInfinite()) {
        val intPart = asDouble.toInt()
        return asDouble to intPart
    }
    val fallbackInt = firstIntOrNull(trimmed)
    return Double.MAX_VALUE to fallbackInt
}

/**
 * Canonicalizes episode number strings for grouping across fansub teams so `"1"`, `"01"`, and `"1.0"`
 * merge into one episode entry (`"1"`), and `"12.50"` normalizes to `"12.5"`, while non-numeric
 * labels (`"OVA"`, `"Special 1"`) retain their trimmed text.
 */
internal fun normalizeEpisodeGroupKey(rawNumber: String?): String {
    val trimmed = rawNumber?.trim().orEmpty()
    if (trimmed.isEmpty()) return ""
    val asDouble = trimmed.toDoubleOrNull()
    if (asDouble != null && !asDouble.isNaN() && !asDouble.isInfinite()) {
        val asInt = asDouble.toInt()
        if (asDouble == asInt.toDouble()) return asInt.toString()
        // Strip leading/trailing redundant zeros from fractional numbers (e.g. "012.50" -> "12.5").
        val stripped = trimmed.trimStart('0').let { if (it.startsWith(".")) "0$it" else it }
            .trimEnd('0').trimEnd('.')
        return stripped.ifEmpty { "0" }
    }
    return trimmed
}

/** Formats raw episode number strings cleanly (e.g. `"12"` / `"012"` / `"12.0"` -> `"Tập 12"`, `"12.50"` -> `"Tập 12.5"`, `"OVA"` -> `"OVA"`). */
internal fun formatEpisodeLabel(rawNumber: String?): String {
    val canonical = normalizeEpisodeGroupKey(rawNumber)
    if (canonical.isEmpty()) return "Tập"
    val asDouble = canonical.toDoubleOrNull()
    if (asDouble != null && !asDouble.isNaN() && !asDouble.isInfinite()) {
        return "Tập $canonical"
    }
    return canonical
}

/**
 * Assigns deterministic server emission priority tiers so HY ALWAYS lands at the top of
 * CloudStream's stable-sorted link list:
 * - Tier 0: HY (Hydrax / Abyss)
 * - Tier 1: FE (and primary HLS servers)
 * - Tier 2: Backup / external embeds (Google Drive, YouTube, etc.)
 */
internal fun streamServerTier(url: String, serverName: String?): Int {
    if (HydraxPure.isHydraxHost(url)) return 0
    val lowerUrl = url.lowercase(Locale.ROOT)
    val isExternal = lowerUrl.contains("drive.google.com") ||
        lowerUrl.contains("youtube.com") ||
        lowerUrl.contains("youtu.be")
    if (isExternal) return 2
    val lowerName = serverName?.trim()?.lowercase(Locale.ROOT).orEmpty()
    if (lowerName.contains("backup") || lowerName == "dr" || lowerName.contains("drive")) return 2
    return 1
}

private val FE_PNG_MAGIC = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)
private val FE_CLOUDFLARE_BLOCK_MARKERS = listOf("cloudflare", "sorry, you have been blocked", "blocked", "<html")
private const val FE_TS_SYNC_PEEK_BYTES = 65536L
private const val FE_FALLBACK_MAX_BYTES = 16L * 1024L * 1024L

private fun hasFePngMagicBuffer(buf: okio.Buffer): Boolean {
    if (buf.size < FE_PNG_MAGIC.size.toLong()) return false
    for (i in FE_PNG_MAGIC.indices) {
        if (buf[i.toLong()] != FE_PNG_MAGIC[i]) return false
    }
    return true
}

/**
 * Decoupled FE/nonprofit.asia video interceptor implementation (kept top-level so unit &
 * fault-injection tests can exercise mid-skip `IOException` cleanup, transient retries, and
 * pass-through PNG stripping directly without loading `MainAPI`).
 */
internal fun executeFeVideoInterceptor(
    chain: Interceptor.Chain,
    tag: String,
    fallbackClientProvider: () -> OkHttpClient
): okhttp3.Response {
    var request = chain.request()

    val requestHost = request.url.host
    val authorityHeader = request.header("authority")
    val originHeader = request.header("Origin")
    val isNonprofit = FeHlsPure.isNonprofitCdnUrl(request.url.toString())
    val stripAuthority = authorityHeader != null && !authorityHeader.equals(requestHost, ignoreCase = true)
    val stripOrigin = isNonprofit && originHeader != null
    if (stripAuthority || stripOrigin) {
        logD(tag) { "getVideoInterceptor: dọn header authority/Origin lệch domain cho host=$requestHost" }
        val rb = request.newBuilder()
        if (stripAuthority) rb.removeHeader("authority")
        if (stripOrigin) rb.removeHeader("Origin")
        request = rb.build()
    }

    // 1. Zero-RTT RAM cache hit for preflighted/pre-warmed .m3u8 playlists.
    FeHlsEngine.getCachedPlaylistResponse(request)?.let { cachedPlaylistResp ->
        FeStreamHealth.segmentsSeen.incrementAndGet()
        return cachedPlaylistResp
    }

    // 2. Accelerated FE HLS segment path: RAM cache hit (instant seek), progressive in-flight
    // prefetch join, or urgent progressive streaming with parallel lookahead + cancel-on-seek.
    if (isNonprofit) {
        FeHlsEngine.serveSegmentOrNull(request)?.let { acceleratedResp ->
            FeStreamHealth.segmentsSeen.incrementAndGet()
            FeStreamHealth.maybeLogSummary(tag)
            return acceleratedResp
        }
    }

    val interceptorStartMs = System.currentTimeMillis()
    FeStreamHealth.segmentsSeen.incrementAndGet()

    val proceedStartMs = System.currentTimeMillis()
    var response = chain.proceed(request)
    // Fast single retry for transient CDN edge errors (429/502/503/504) on idempotent GETs.
    if (isTransientHttpCode(response.code) && request.method.equals("GET", ignoreCase = true)) {
        val failedCode = response.code
        response.close()
        FeStreamHealth.transientRetries.incrementAndGet()
        logW(tag) { "getVideoInterceptor: HTTP $failedCode từ host=${request.url.host}, retry nhanh 1 lần sau 120ms" }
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

    logD(tag) { "getVideoInterceptor: request qua đây -> host=${request.url.host} path=${request.url.encodedPath} HTTP code=${response.code} Content-Type=${response.header("Content-Type")}" }

    // Index any non-cached playlist (.m3u8 / /file/) passing through (redirect-safe) so master
    // playlists and variant switches get full lookahead prefetch & cancel-on-seek.
    val contentType = response.header("Content-Type") ?: ""
    val finalRespUrl = response.request.url.toString()
    val declaredPlaylistLen = response.body.contentLength()
    if (!isNonprofit && response.isSuccessful && declaredPlaylistLen <= 512L * 1024L &&
        (contentType.contains("mpegurl", ignoreCase = true) ||
            requestUrl.contains("/m3u8/") ||
            requestUrl.contains("/file/") ||
            finalRespUrl.contains("/m3u8/") ||
            requestUrl.substringBefore('?').endsWith(".m3u8", ignoreCase = true))
    ) {
        runCatching {
            response.body.source().peek().use { peekedSource ->
                if (!peekedSource.request(512L * 1024L + 1L)) {
                    val playlistText = peekedSource.readUtf8()
                    if (FeHlsPure.isM3u8Playlist(playlistText)) {
                        val reqHdrs = LinkedHashMap<String, String>(8)
                        for (i in 0 until request.headers.size) {
                            reqHdrs[request.headers.name(i)] = request.headers.value(i)
                        }
                        val setCookies = FeHlsPure.collectRedirectSetCookies(response)
                        if (setCookies.isNotEmpty()) {
                            val existingCookie = reqHdrs.entries
                                .firstOrNull { it.key.equals("Cookie", ignoreCase = true) }?.value
                            val merged = FeHlsPure.mergeCookieHeader(existingCookie, setCookies)
                            if (merged.isNotEmpty()) {
                                val oldKey = reqHdrs.keys.firstOrNull { it.equals("Cookie", ignoreCase = true) }
                                if (oldKey != null) reqHdrs.remove(oldKey)
                                reqHdrs["Cookie"] = merged
                            }
                        }
                        FeHlsEngine.warmUpFromPlaylist(
                            playlistUrl = requestUrl,
                            playlistText = playlistText,
                            playlistHeaders = reqHdrs,
                            warmSegments = true,
                            finalUrl = finalRespUrl,
                            fromPlayerRequest = true
                        )
                    }
                }
            }
        }.onFailure { e ->
            logW(tag) { "getVideoInterceptor: url=$requestUrl không index được playlist: ${e.message}" }
        }
    }

    if (!isNonprofit || !response.isSuccessful) {
        return response
    }

    logD(tag) { "getVideoInterceptor: nonprofit.asia CDN pass-through, cdnHost=$cdnHost url=$requestUrl HTTP code=${response.code} Content-Type=${response.header("Content-Type")} Content-Length=${response.header("Content-Length")} thời gian proceed=${proceedMs}ms" }
    FeStreamHealth.recordCdnProceed(cdnHost, proceedMs)

    val body = response.body
    val originalLength = body.contentLength()

    return try {
        val source = body.source()
        val learnedOffset = FeStreamHealth.lastGoodOffsetByHost[cdnHost]
        val expectedOffset = learnedOffset ?: FeStreamHealth.EXPECTED_TS_OFFSET
        var offset = -1
        var peekedBytesArray: ByteArray? = null
        var peekedBytes = 0L

        val peeked = source.peek()
        try {
            val hasMinSync = peeked.request(TS_PACKET_SIZE * 2L + 1L)
            val pBuf = peeked.buffer
            if (hasMinSync &&
                pBuf[0L] == 0x47.toByte() &&
                pBuf[TS_PACKET_SIZE.toLong()] == 0x47.toByte() &&
                pBuf[TS_PACKET_SIZE * 2L] == 0x47.toByte()
            ) {
                offset = 0
                peekedBytes = pBuf.size
                FeStreamHealth.fastPathHits.incrementAndGet()
            } else if (expectedOffset > 0 && hasFePngMagicBuffer(pBuf)) {
                val needed = expectedOffset.toLong() + TS_PACKET_SIZE * 2L + 1L
                if (peeked.request(needed) &&
                    pBuf[expectedOffset.toLong()] == 0x47.toByte() &&
                    pBuf[expectedOffset.toLong() + TS_PACKET_SIZE] == 0x47.toByte() &&
                    pBuf[expectedOffset.toLong() + TS_PACKET_SIZE * 2L] == 0x47.toByte()
                ) {
                    offset = expectedOffset
                    peekedBytes = needed
                    FeStreamHealth.fastPathHits.incrementAndGet()
                } else if (originalLength > expectedOffset.toLong() &&
                    originalLength < needed &&
                    peeked.request(originalLength) &&
                    FeHlsPure.hasValidShortPngWrappedTsBuffer(
                        pBuf, expectedOffset, originalLength, isKnownHostOffset = (learnedOffset != null)
                    )
                ) {
                    offset = expectedOffset
                    peekedBytes = originalLength
                    FeStreamHealth.fastPathHits.incrementAndGet()
                }
            }

            if (offset < 0) {
                FeStreamHealth.fullScanHits.incrementAndGet()
                peeked.request(FE_TS_SYNC_PEEK_BYTES)
                val availToCopy = minOf(pBuf.size, FE_TS_SYNC_PEEK_BYTES)
                val arr = pBuf.readByteArray(availToCopy)
                peekedBytesArray = arr
                peekedBytes = arr.size.toLong()

                if (peekedBytes < FE_TS_SYNC_PEEK_BYTES) {
                    FeStreamHealth.peekShort.incrementAndGet()
                    logW(tag) { "getVideoInterceptor: PEEK_SHORT cdnHost=$cdnHost url=$requestUrl chỉ peek được $peekedBytes/$FE_TS_SYNC_PEEK_BYTES byte" }
                }
                val hasPngMagic = arr.size >= FE_PNG_MAGIC.size &&
                    FE_PNG_MAGIC.indices.all { arr[it] == FE_PNG_MAGIC[it] }
                if (!hasPngMagic && peekedBytes > 0) {
                    FeStreamHealth.badMagic.incrementAndGet()
                    logW(tag) { "getVideoInterceptor: PEEK_BAD_MAGIC cdnHost=$cdnHost url=$requestUrl 8 byte đầu=[${(0 until minOf(8, arr.size)).joinToString(" ") { "%02x".format(arr[it]) }}]" }
                }
                offset = findMpegTsOffset(arr)
                val effectiveTotal = if (originalLength > 0L) originalLength else arr.size.toLong()
                if (offset < 0 && effectiveTotal in 200L until FE_TS_SYNC_PEEK_BYTES) {
                    offset = FeHlsPure.detectShortTrailingTsOffset(
                        arr, arr.size, expectedOffset, effectiveTotal, isKnownHostOffset = (learnedOffset != null)
                    )
                }
                if (offset > 0) {
                    FeStreamHealth.lastGoodOffsetByHost[cdnHost] = offset
                }
            }
        } finally {
            peeked.close()
        }

        logD(tag) {
            val sampleHex = peekedBytesArray?.let { arr ->
                (0 until minOf(16, arr.size)).joinToString(" ") { "%02x".format(arr[it]) }
            } ?: "fast-path"
            "getVideoInterceptor: nonprofit.asia cdnHost=$cdnHost url=$requestUrl peeked=$peekedBytes hex=[$sampleHex] offset=$offset"
        }
        FeStreamHealth.nonprofitSegments.incrementAndGet()
        if (offset > 0) {
            FeStreamHealth.offsetFoundFirstPeek.incrementAndGet()
            FeStreamHealth.recordOffset(offset)
            if (offset != FeStreamHealth.EXPECTED_TS_OFFSET) {
                logW(tag) { "getVideoInterceptor: OFFSET_MISMATCH cdnHost=$cdnHost url=$requestUrl offset=$offset KHÁC ${FeStreamHealth.EXPECTED_TS_OFFSET}" }
            }
        } else if (offset == 0) {
            FeStreamHealth.offsetZero.incrementAndGet()
        }
        if (offset < 0) {
            val arr = peekedBytesArray ?: ByteArray(0)
            val asIso = String(arr, Charsets.ISO_8859_1)
            val looksLikeCloudflareBlock = FE_CLOUDFLARE_BLOCK_MARKERS.any {
                asIso.contains(it, ignoreCase = true)
            }
            if (looksLikeCloudflareBlock) {
                FeStreamHealth.cloudflareBlockSuspected.incrementAndGet()
                Log.e(tag, "getVideoInterceptor: nonprofit.asia url=$requestUrl NGHI VẤN trang chặn Cloudflare ($peekedBytes byte đầu)")
            } else {
                logW(tag) { "getVideoInterceptor: nonprofit.asia url=$requestUrl KHÔNG tìm thấy byte đồng bộ MPEG-TS (0x47) trong $peekedBytes byte đầu -> thử fallback OkHttp thuần" }
            }

            if (!looksLikeCloudflareBlock && request.method.equals("GET", ignoreCase = true)) {
                FeStreamHealth.fallbackTriggered.incrementAndGet()
                val fallbackResult = runCatching {
                    val fallbackClient = fallbackClientProvider()
                    val fallbackReqBuilder = Request.Builder()
                        .url(requestUrl)
                        .header("Referer", request.header("Referer") ?: "")
                        .header("Accept-Encoding", "identity")
                        .header("Sec-Fetch-Dest", "video")
                        .header("Sec-Fetch-Mode", "no-cors")
                        .header("Sec-Fetch-Site", "cross-site")
                    request.header("Cookie")?.let { fallbackReqBuilder.header("Cookie", it) }
                    request.header("User-Agent")?.let { fallbackReqBuilder.header("User-Agent", it) }
                    fallbackClient.newCall(fallbackReqBuilder.build()).execute().use { resp ->
                        if (!resp.isSuccessful) return@use null
                        val fbBody = resp.body
                        val declared = fbBody.contentLength()
                        if (declared > FE_FALLBACK_MAX_BYTES) return@use null
                        val fbSource = fbBody.source()
                        if (fbSource.request(FE_FALLBACK_MAX_BYTES + 1L)) return@use null
                        fbSource.readByteArray()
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
                    if (fallbackOffset >= 0) {
                        if (fallbackOffset > 0) {
                            FeStreamHealth.lastGoodOffsetByHost[cdnHost] = fallbackOffset
                        }
                        FeStreamHealth.fallbackSucceeded.incrementAndGet()
                        val trimmed = if (fallbackOffset > 0) {
                            fallbackBytes.copyOfRange(fallbackOffset, fallbackBytes.size)
                        } else {
                            fallbackBytes
                        }
                        val rangeHeader = request.header("Range")
                        body.close()
                        FeStreamHealth.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                        FeStreamHealth.maybeLogSummary(tag)
                        val fbRespBuilder = response.newBuilder()
                            .removeHeader("Content-Encoding")
                            .removeHeader("Transfer-Encoding")
                            .removeHeader("Content-Range")
                        if (rangeHeader != null) {
                            val totalLen = trimmed.size.toLong()
                            val (rStart, rEnd) = HydraxPure.parseRange(rangeHeader, totalLen)
                            if (rStart > rEnd || rStart < 0L || rEnd >= totalLen) {
                                return fbRespBuilder
                                    .code(416)
                                    .message("Range Not Satisfiable")
                                    .header("Content-Range", "bytes */$totalLen")
                                    .header("Content-Length", "0")
                                    .body("".toResponseBody(null))
                                    .build()
                            }
                            val slice = trimmed.copyOfRange(rStart.toInt(), rEnd.toInt() + 1)
                            return fbRespBuilder
                                .code(206)
                                .message("Partial Content")
                                .header("Content-Range", "bytes $rStart-$rEnd/$totalLen")
                                .header("Content-Length", slice.size.toString())
                                .body(slice.toResponseBody(body.contentType()))
                                .build()
                        }
                        return fbRespBuilder
                            .code(200)
                            .message("OK")
                            .header("Content-Length", trimmed.size.toString())
                            .body(trimmed.toResponseBody(body.contentType()))
                            .build()
                    } else {
                        FeStreamHealth.fallbackFailed.incrementAndGet()
                        logW(tag) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback CŨNG không tìm được sync-byte -> giữ nguyên response gốc" }
                    }
                } else {
                    FeStreamHealth.fallbackFailed.incrementAndGet()
                    logW(tag) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback thất bại hoặc rỗng (${fallbackResult.exceptionOrNull()?.message})" }
                }
            }
        } else if (offset > 0) {
            source.skip(offset.toLong())

            val verifyByte: Byte? = if (source.buffer.size >= 1L) {
                source.buffer[0L]
            } else if (source.request(1L)) {
                source.buffer[0L]
            } else {
                null
            }
            if (verifyByte != null && verifyByte != 0x47.toByte()) {
                FeStreamHealth.offsetVerifyFailed.incrementAndGet()
                FeStreamHealth.lastGoodOffsetByHost.remove(cdnHost)
                Log.e(tag, "getVideoInterceptor: OFFSET_VERIFY_FAILED cdnHost=$cdnHost url=$requestUrl sau khi skip($offset) byte đầu tiên = 0x${"%02x".format(verifyByte.toInt() and 0xFF)} (mong đợi 0x47)")
            } else if (verifyByte == null) {
                logW(tag) { "getVideoInterceptor: OFFSET_VERIFY_EOF cdnHost=$cdnHost url=$requestUrl sau khi skip($offset) không còn byte nào để verify" }
            } else {
                FeStreamHealth.offsetVerifyOk.incrementAndGet()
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
        if (offset > 0) {
            if (fixedLength >= 0) {
                responseBuilder.header("Content-Length", fixedLength.toString())
                if (response.code == 206 && fixedLength > 0L) {
                    responseBuilder.header("Content-Range", "bytes 0-${fixedLength - 1}/$fixedLength")
                }
            } else {
                responseBuilder.removeHeader("Content-Length")
                if (response.code == 206) {
                    responseBuilder.removeHeader("Content-Range")
                }
            }
        }
        FeStreamHealth.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
        FeStreamHealth.maybeLogSummary(tag)
        val totalMs = System.currentTimeMillis() - interceptorStartMs
        logD(tag) { "getVideoInterceptor: THROUGHPUT cdnHost=$cdnHost offset=$offset contentLength=$fixedLength thời gian proceed=${proceedMs}ms tổng xử lý interceptor=${totalMs}ms" }
        responseBuilder.build()
    } catch (e: IOException) {
        // CRITICAL: Never return a half-consumed/corrupted HTTP 200 response after a mid-peek or
        // mid-skip IOException — close the broken socket/body and rethrow so OkHttp does not
        // poison the connection pool and ExoPlayer cleanly retries the segment!
        runCatching { response.close() }
        FeStreamHealth.ioExceptions.incrementAndGet()
        FeStreamHealth.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
        FeStreamHealth.maybeLogSummary(tag)
        Log.e(tag, "getVideoInterceptor: nonprofit.asia cdnHost=$cdnHost url=$requestUrl IOException khi đọc/skip source: ${e.message}", e)
        throw e
    }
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
    @Volatile private var lastSiteFallbackAttemptMs: Long = 0L

    /**
     * Zero-RTT cold start: uses `apiBaseUrl` immediately without wasting a blocking 45 KB probe
     * round-trip on startup; falls back to auto-detecting the API domain from site JS lazily only
     * if a real API request hits an I/O failure (re-attempts after 5 min cooldown if offline at boot).
     */
    private fun apiBase(): String = resolvedApiBase ?: apiBaseUrl

    private suspend fun recoverApiBaseFromSite(failedBase: String): String? {
        val now = System.currentTimeMillis()
        if (now - lastSiteFallbackAttemptMs < SITE_FALLBACK_COOLDOWN_MS) return null
        return apiBaseMutex.withLock {
            val current = resolvedApiBase
            if (current != null && current != failedBase) return@withLock current
            val lockedNow = System.currentTimeMillis()
            if (lockedNow - lastSiteFallbackAttemptMs < SITE_FALLBACK_COOLDOWN_MS) return@withLock null
            lastSiteFallbackAttemptMs = lockedNow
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
                if (effectiveStale != null) {
                    Session.sharedCachedToken.compareAndSet(effectiveStale, null)
                }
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
                try {
                    logD(TAG) { "ensureToken: /auth/login trả về HTTP code=${response.code} successful=${response.isSuccessful}" }

                    val responseText = response.text
                    if (!response.isSuccessful) {
                        if ((response.code == 401 || response.code == 403) && effectiveStale != null) {
                            Session.sharedCachedToken.compareAndSet(effectiveStale, null)
                        }
                        Log.e(TAG, "ensureToken: THẤT BẠI - /auth/login HTTP ${response.code}. 300 ký tự đầu: ${responseText.take(300)}")
                        return@withLock null
                    }
                    val loginResponse: LoginResponse = mapper.readValue(
                        responseText,
                        LoginResponse::class.java
                    )
                    val newToken = loginResponse.access_token
                    if (!newToken.isNullOrBlank()) {
                        applyNewTokensLocked(newToken, loginResponse.refresh_token, loginResponse.expires_in)
                        logD(TAG) { "ensureToken: login THÀNH CÔNG, đã cập nhật cachedToken (độ dài=${newToken.length}, expires_in=${loginResponse.expires_in})" }
                    } else {
                        if (forceRefresh && effectiveStale != null) {
                            Session.sharedCachedToken.compareAndSet(effectiveStale, null)
                        }
                        Log.e(TAG, "ensureToken: THẤT BẠI - /auth/login trả về access_token rỗng/null. Response 300 ký tự đầu: ${responseText.take(300)}")
                    }
                    newToken
                } finally {
                    runCatching { response.okhttpResponse.close() }
                }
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
            text.contains("unauthenticated", ignoreCase = true) ||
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
        var finalCode: Int
        var finalSuccessful: Boolean
        var text = try {
            finalCode = firstResponse.code
            finalSuccessful = firstResponse.isSuccessful
            logD(TAG) { "fetchApi: url=$url trả về HTTP code=$finalCode successful=$finalSuccessful" }
            firstResponse.text
        } finally {
            runCatching { firstResponse.okhttpResponse.close() }
        }

        // Token cũ không còn hợp lệ (hết hạn hoặc bị thu hồi) hoặc request trả về mã
        // 401: xoá cache, ép đăng nhập lại một lần rồi thử lại request thay vì bắt
        // người dùng tự vào cài đặt đăng nhập lại.
        val looksStale = looksExpiredOrUnauthorized(text) || finalCode == 401
        if (looksStale) {
            logW(TAG) { "fetchApi: url=$url phát hiện token hết hạn/không hợp lệ (code=$finalCode), thử đăng nhập lại rồi retry 1 lần" }
            val staleToken = headers["Authorization"]?.removePrefix("Bearer ")
            val retryHeaders = getAuthHeaders(forceRefresh = true, staleToken = staleToken)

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
                    finalCode = retryResponse.code
                    finalSuccessful = retryResponse.isSuccessful
                    logD(TAG) { "fetchApi: retry url=$activeUrl trả về HTTP code=$finalCode successful=$finalSuccessful" }
                    retryResponse.text
                } finally {
                    runCatching { retryResponse.okhttpResponse.close() }
                }
            } else {
                logW(TAG) { "fetchApi: url=$url không retry được vì không lấy được token mới (chưa đăng nhập hoặc login lại thất bại)" }
            }
        }

        if (finalCode == 401 || looksExpiredOrUnauthorized(text)) {
            Log.e(TAG, "fetchApi: DỪNG - url=$url vẫn báo cần đăng nhập sau khi retry (code=$finalCode). 300 ký tự đầu response: ${text.take(300)}")
            throw ErrorLoadingException("Trang web yêu cầu đăng nhập. Vui lòng mở cài đặt tiện ích để cấu hình tài khoản.")
        }

        // Never deserialize/cache non-2xx JSON error payloads (e.g. HTTP 500/429 {"message":...})
        // as empty valid responses for 90s!
        if (!finalSuccessful) {
            Log.e(TAG, "fetchApi: THẤT BẠI - url=$activeUrl HTTP $finalCode. 300 ký tự đầu: ${text.take(300)}")
            throw IOException("Anime47 API HTTP $finalCode cho $activeUrl")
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
            val score = detail.score?.trim()?.toDoubleOrNull()?.let { Score.from10(it.toString()) }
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
                .filter { it.id != null && !it.number.isNullOrBlank() }

            val sortedEpisodeGroups = episodeItems
                .groupBy { normalizeEpisodeGroupKey(it.number) }
                .entries
                .filter { it.key.isNotEmpty() }
                .sortedWith(
                    compareBy<Map.Entry<String, List<EpisodeListItem>>> { parseEpisodeSortKey(it.key).first }
                        .thenBy { parseEpisodeSortKey(it.key).second ?: Int.MAX_VALUE }
                        .thenBy { it.key }
                )
                .map { (rawNum, items) ->
                    val ids = items.mapNotNull { it.id }.distinct()
                    val data = ids.joinToString(prefix = "[", postfix = "]")
                    val (_, epInt) = parseEpisodeSortKey(rawNum)
                    val epLabel = formatEpisodeLabel(rawNum)
                    ids to newEpisode(data) {
                        this.name = epLabel
                        this.episode = epInt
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
                val recTitle = item.title?.takeIf { it.isNotBlank() } ?: return@mapNotNull null
                createSearchResponse(
                    recTitle,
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
        // Deterministic server priority ordering: HY links emit live immediately (so HY ALWAYS
        // lands first in CloudStream's stable-sorted VideoState.links and auto-plays #1), while
        // FE and Backup/external links resolve fully in parallel and flush strictly AFTER HY!
        val emitLock = Any()
        val bufferedFeLinks = ArrayList<ExtractorLink>(8)
        val bufferedOtherLinks = ArrayList<ExtractorLink>(4)

        coroutineScope {
            episodeIds.map { id ->
                async {
                    withTimeoutOrNull(EPISODE_TIMEOUT_MS) {
                        loadEpisodeStreams(
                            episodeId = id,
                            referer = referer,
                            loaded = loaded,
                            subtitleCallback = subtitleCallback,
                            hyCallback = callback,
                            feLinkCollector = { link ->
                                synchronized(emitLock) { bufferedFeLinks.add(link) }
                            },
                            otherLinkCollector = { link ->
                                synchronized(emitLock) { bufferedOtherLinks.add(link) }
                            }
                        )
                    }
                }
            }.awaitAll()
        }

        // Flush buffered FE links (highest quality first) AFTER all HY links, then Backup/other links.
        val feToEmit = synchronized(emitLock) { bufferedFeLinks.sortedByDescending { it.quality } }
        val otherToEmit = synchronized(emitLock) { bufferedOtherLinks.sortedByDescending { it.quality } }
        for (link in feToEmit) {
            callback(link)
        }
        for (link in otherToEmit) {
            callback(link)
        }

        logD(TAG) { "loadLinks: KẾT THÚC - loaded=${loaded.get()} (fe=${feToEmit.size}, other=${otherToEmit.size}) cho episodeIds=$episodeIds" }
        return loaded.get()
    }

    private data class StreamLoadOutcome(
        val loaded: Boolean,
        val isHydrax: Boolean,
        val feWarmUrl: String? = null,
        val feWarmHeaders: Map<String, String>? = null
    )

    /** Tải toàn bộ server (FE/HY/...) của một episode, chạy song song với nhau. */
    private suspend fun loadEpisodeStreams(
        episodeId: Int,
        referer: String,
        loaded: AtomicBoolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        hyCallback: (ExtractorLink) -> Unit,
        feLinkCollector: (ExtractorLink) -> Unit,
        otherLinkCollector: (ExtractorLink) -> Unit
    ) {
        catchNonCancellation({
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId gọi watch-info API" }
            val watchResponse: ApiWatchResponse? = fetchWatchResponseSingleFlight(episodeId)
            val streams = watchResponse?.streams
            if (streams == null) {
                Log.e(TAG, "loadEpisodeStreams: episodeId=$episodeId DỪNG - watch-info trả về null hoặc không có 'streams' (watchResponse=$watchResponse)")
                return@catchNonCancellation
            }
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId nhận được ${streams.size} stream(s): ${streams.map { it.server_name to it.player_type }}" }

            val hasHydraxInEpisode = streams.any { !it.url.isNullOrBlank() && HydraxExtractor.isHydraxUrl(it.url) }
            val feActivelyPreferred = FeHlsEngine.lastActiveAtMs > 0L &&
                FeHlsEngine.lastActiveAtMs > HydraxInterceptor.lastActiveAtMs
            // When HY is present and preferred (#1), skip multi-MB FE .ts warm-up so HY startup
            // keeps 100% Wi-Fi bandwidth; still warm tiny FE .m3u8 playlists + DNS for instant switch!
            val shouldWarmFeSegments = !hasHydraxInEpisode || feActivelyPreferred

            val seenSubtitles = java.util.Collections.newSetFromMap(
                java.util.concurrent.ConcurrentHashMap<String, Boolean>()
            )
            val outcomes = coroutineScope {
                streams.map { stream ->
                    async {
                        loadSingleStream(
                            stream = stream,
                            referer = referer,
                            loaded = loaded,
                            seenSubtitles = seenSubtitles,
                            shouldWarmFeSegments = shouldWarmFeSegments,
                            subtitleCallback = subtitleCallback,
                            hyCallback = hyCallback,
                            feLinkCollector = feLinkCollector,
                            otherLinkCollector = otherLinkCollector
                        )
                    }
                }.awaitAll()
            }
            val episodeLoaded = outcomes.any { it.loaded }
            val hyLoaded = outcomes.any { it.isHydrax && it.loaded }
            // If HY was expected but failed, immediately trigger seg0 warm-up for the top FE link!
            if (hasHydraxInEpisode && !hyLoaded && !shouldWarmFeSegments) {
                val topFe = outcomes.firstOrNull { !it.isHydrax && it.feWarmUrl != null && it.feWarmHeaders != null }
                if (topFe?.feWarmUrl != null && topFe.feWarmHeaders != null) {
                    FeHlsEngine.warmUpUrlAsync(topFe.feWarmUrl, topFe.feWarmHeaders, warmSegments = true)
                }
            }
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId hoàn tất, episodeLoaded=$episodeLoaded, hyLoaded=$hyLoaded" }

            if (episodeLoaded) {
                backgroundScope.launch { markEpisodeWatched(episodeId) }
            }
        }, onError = { e ->
            // bỏ qua lỗi từng episode riêng lẻ, không chặn các episode khác
            Log.e(TAG, "loadEpisodeStreams: episodeId=$episodeId LỖI: ${e.message}", e)
        })
    }

    /** Tải một server/stream đơn lẻ (HY, FE tách chất lượng, hoặc Backup/External) và thu gom link theo tier. */
    private suspend fun loadSingleStream(
        stream: Stream,
        referer: String,
        loaded: AtomicBoolean,
        seenSubtitles: MutableSet<String>,
        shouldWarmFeSegments: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        hyCallback: (ExtractorLink) -> Unit,
        feLinkCollector: (ExtractorLink) -> Unit,
        otherLinkCollector: (ExtractorLink) -> Unit
    ): StreamLoadOutcome {
        val url = stream.url
        logD(TAG) { "loadSingleStream: server=${stream.server_name} player_type=${stream.player_type} url=$url" }
        if (url == null || url.isBlank()) {
            logW(TAG) { "loadSingleStream: bỏ qua server=${stream.server_name} vì url rỗng/null" }
            return StreamLoadOutcome(loaded = false, isHydrax = false)
        }

        suspend fun forwardSubtitles() {
            stream.subtitles?.forEach { subtitle ->
                val file = subtitle.file
                if (!file.isNullOrBlank() && seenSubtitles.add(file)) {
                    subtitleCallback(newSubtitleFile(mapSubtitleLabel(subtitle.label ?: "Vietnamese"), file))
                }
            }
        }

        // Tier 0: Server "HY" (Hydrax/Abyss.to) — emitted live immediately so HY always tops the list.
        if (HydraxExtractor.isHydraxUrl(url)) {
            logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện là HY (Hydrax), gọi HydraxExtractor.getLinks" }
            val hyLoaded = catchNonCancellation({
                val hydraxLinks = HydraxExtractor.getLinks(
                    streamUrl = url,
                    providerName = name,
                    serverName = stream.server_name,
                    referer = referer
                )
                hydraxLinks.forEach { hyCallback(it) }
                logD(TAG) { "loadSingleStream: server=${stream.server_name} HY trả về ${hydraxLinks.size} link" }
                hydraxLinks.isNotEmpty()
            }, onError = { e ->
                Log.e(TAG, "loadSingleStream: server=${stream.server_name} HY LỖI: ${e.message}", e)
                false
            })
            if (hyLoaded) loaded.set(true)
            forwardSubtitles()
            return StreamLoadOutcome(loaded = hyLoaded, isHydrax = true)
        }

        // External iframe embeds (Google Drive, YouTube, etc.) delegate to CloudStream's extractors
        // and collect into Tier 2 so they never appear above HY or FE.
        val isExternalEmbed = url.contains("drive.google.com", ignoreCase = true) ||
            url.contains("youtube.com", ignoreCase = true) ||
            url.contains("youtu.be", ignoreCase = true)
        if (isExternalEmbed) {
            val extracted = catchNonCancellation({
                withTimeoutOrNull(EXTERNAL_EXTRACTOR_TIMEOUT_MS) {
                    loadExtractor(url, referer, subtitleCallback) { extLink ->
                        otherLinkCollector(extLink)
                    }
                } ?: false
            }, onError = { e ->
                logW(TAG) { "loadSingleStream: server=${stream.server_name} external extractor lỗi: ${e.message}" }
                false
            })
            if (extracted) loaded.set(true)
            forwardSubtitles()
            return StreamLoadOutcome(loaded = extracted, isHydrax = false)
        }

        val isDirectMp4 = url.substringBefore('?').endsWith(".mp4", ignoreCase = true)
        val parsedQuality = parseStreamQuality(stream.quality) ?: Qualities.Unknown.value
        val tier = streamServerTier(url, stream.server_name)
        val collector = if (tier <= 1) feLinkCollector else otherLinkCollector
        val serverDisplayName = stream.server_name?.takeIf { it.isNotBlank() } ?: name

        logD(TAG) { "loadSingleStream: server=$serverDisplayName nhận diện là FE/HLS (mp4=$isDirectMp4 quality=$parsedQuality tier=$tier)" }

        val headers = buildFeHeaders(url, referer)
        var cookieHeader: String? = feCookieGet(url) ?: feHostCookieGet(url)
        if (!cookieHeader.isNullOrEmpty()) {
            headers["Cookie"] = cookieHeader
        }
        var preflightOk = false
        var preflightPlaylistText: String? = null
        var preflightFinalUrl: String = url

        if (!isDirectMp4) {
            // 1. 0ms RAM cache hit (from 85% next-ep preload, replay, or earlier warm-up).
            val cachedEntry = FeHlsEngine.getCachedPlaylistEntry(url)
            if (cachedEntry != null) {
                preflightPlaylistText = cachedEntry.text
                preflightFinalUrl = cachedEntry.finalUrl
                if (!cachedEntry.mergedCookies.isNullOrEmpty()) {
                    cookieHeader = cachedEntry.mergedCookies
                    headers["Cookie"] = cachedEntry.mergedCookies
                }
            } else if (cookieHeader != null) {
                // 2. Warm host cookie (Ep 2+): fast single-flight HTTP/2 fetch via FeHlsEngine pool
                // so we always get the master playlist to split FE into individual qualities (1080p/720p/480p/360p).
                val fastEntry = catchNonCancellation({
                    withContext(Dispatchers.IO) {
                        FeHlsEngine.fetchPlaylistSync(url, HashMap(headers))
                    }
                }, onError = { null })
                if (fastEntry != null) {
                    preflightPlaylistText = fastEntry.text
                    preflightFinalUrl = fastEntry.finalUrl
                    if (!fastEntry.mergedCookies.isNullOrEmpty()) {
                        cookieHeader = fastEntry.mergedCookies
                        headers["Cookie"] = fastEntry.mergedCookies
                        preflightOk = true
                    }
                }
            }

            // 3. Cold session (no host cookie yet) OR fast fetch failed (e.g. expired CF cookie):
            // run single preflight through CloudflareKiller to solve CF + capture Set-Cookie + master m3u8.
            if (preflightPlaylistText == null) {
                catchNonCancellation({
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
                            logD(TAG) { "loadSingleStream: server=$serverDisplayName nhận ${setCookies.size} Set-Cookie" }
                        }
                        if (okResp.isSuccessful) {
                            val declaredLen = okResp.body.contentLength()
                            if (declaredLen <= 512L * 1024L) {
                                val candidate = runCatching {
                                    val src = okResp.body.source()
                                    if (src.request(512L * 1024L + 1L)) null else src.readUtf8()
                                }.getOrNull()
                                if (candidate != null && FeHlsPure.isM3u8Playlist(candidate)) {
                                    preflightPlaylistText = candidate
                                } else if (Log.isLoggable(TAG, Log.DEBUG) && candidate != null) {
                                    logW(TAG) { "loadSingleStream: server=$serverDisplayName PREFLIGHT không bắt đầu bằng '#EXTM3U' (ct=$contentType)" }
                                }
                            }
                            preflightOk = true
                        } else if (setCookies.isNotEmpty()) {
                            preflightOk = true
                        }
                    }
                }, onError = { e ->
                    logW(TAG) { "loadSingleStream: server=$serverDisplayName PREFLIGHT LỖI khi kiểm tra url=$url: ${e.message}" }
                })
            }
        }

        if (preflightOk) {
            val cookieVal = cookieHeader ?: ""
            feCookiePut(url, cookieVal)
            feHostCookiePut(url, cookieVal)
        }
        val resolvedCookie = cookieHeader
        if (!resolvedCookie.isNullOrEmpty()) {
            headers["Cookie"] = resolvedCookie
        }

        val resolvedPlaylistText = preflightPlaylistText
        // Kick off background variant media playlist caching (+ seg0/seg1 warm-up when FE is primary/active).
        if (!isDirectMp4) {
            if (resolvedPlaylistText != null) {
                FeHlsEngine.warmUpFromPlaylist(
                    playlistUrl = url,
                    playlistText = resolvedPlaylistText,
                    playlistHeaders = HashMap(headers),
                    warmSegments = shouldWarmFeSegments,
                    finalUrl = preflightFinalUrl
                )
            } else {
                FeHlsEngine.warmUpUrlAsync(url, HashMap(headers), warmSegments = shouldWarmFeSegments)
            }
        }

        // Split FE HLS master playlists into separate quality ExtractorLinks (1080p/720p/480p/360p)
        // matching HY, unless RFC 8216 external audio groups require keeping the master playlist intact.
        val splitVariants = if (!isDirectMp4 && resolvedPlaylistText != null) {
            val parsed = FeHlsPure.parseMasterPlaylistVariantInfos(resolvedPlaylistText, preflightFinalUrl)
            if (parsed.isNotEmpty() && parsed.none { it.hasSeparateAudio }) parsed else emptyList()
        } else {
            emptyList()
        }

        val feLoaded = catchNonCancellation({
            if (splitVariants.isNotEmpty()) {
                for (variant in splitVariants) {
                    val variantHeaders = buildFeHeaders(variant.url, referer, resolvedCookie)
                    // Only inherit top-level stream.quality for single-variant master playlists;
                    // multi-variant playlists must never mislabel an unknown lower tier as 1080p!
                    val variantQuality = variant.height ?: if (splitVariants.size == 1) parsedQuality else Qualities.Unknown.value
                    val link = newExtractorLink(name, serverDisplayName, variant.url, ExtractorLinkType.M3U8) {
                        this.referer = referer
                        this.headers = variantHeaders
                        this.quality = variantQuality
                    }
                    collector(link)
                }
                logD(TAG) { "loadSingleStream: server=$serverDisplayName tách thành ${splitVariants.size} chất lượng FE: ${splitVariants.map { it.height }}" }
                true
            } else {
                val effectiveQuality = if (parsedQuality != Qualities.Unknown.value) {
                    parsedQuality
                } else {
                    resolvedPlaylistText?.let { FeHlsPure.parseMasterMaxHeight(it) } ?: Qualities.Unknown.value
                }
                val linkType = if (isDirectMp4) ExtractorLinkType.VIDEO else ExtractorLinkType.M3U8
                val link = newExtractorLink(name, serverDisplayName, url, linkType) {
                    this.referer = referer
                    this.headers = headers
                    this.quality = effectiveQuality
                }
                logD(TAG) { "loadSingleStream: server=$serverDisplayName link $linkType (quality=$effectiveQuality)" }
                collector(link)
                true
            }
        }, onError = { e ->
            Log.e(TAG, "loadSingleStream: server=$serverDisplayName FE LỖI: ${e.message}", e)
            false
        })

        if (feLoaded) loaded.set(true)
        forwardSubtitles()
        return StreamLoadOutcome(
            loaded = feLoaded,
            isHydrax = false,
            feWarmUrl = if (!isDirectMp4 && feLoaded) url else null,
            feWarmHeaders = if (!isDirectMp4 && feLoaded) HashMap(headers) else null
        )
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

    // Reusable interceptor instance for FE/nonprofit.asia streams (delegates to decoupled helper).
    private val feVideoInterceptor = Interceptor { chain ->
        executeFeVideoInterceptor(chain, TAG) { fallbackOkHttpClient }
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
        private const val EXTERNAL_EXTRACTOR_TIMEOUT_MS = 6_000L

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

        private val STREAMING_DNS_HOSTS = listOf(
            "pl.vlogphim.net",
            "abysscdn.com",
            "cdn2.nonprofitimgs.asia",
            "cdn4.nonprofitimgs.asia",
            "cdn6.nonprofitimgs.asia",
            "cdn7.nonprofitimgs.asia"
        )

        private const val SITE_FALLBACK_COOLDOWN_MS = 300_000L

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
        val score: String? = null,
        val characters: List<CharacterInfo>? = null
    )

    data class ApiDetailResponse(
        val data: DetailPost? = null
    )

    data class EpisodeListItem(
        val id: Int? = null,
        val number: String? = null,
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
