package recloudstream

import android.util.Log
import okhttp3.Call
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import okio.Source
import okio.Timeout
import okio.buffer
import java.io.IOException
import java.io.InterruptedIOException
import java.net.InetAddress
import java.net.URI
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.PriorityBlockingQueue
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

private inline fun feLogD(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.DEBUG)) Log.d(tag, message())
}

private inline fun feLogW(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.WARN)) Log.w(tag, message())
}

/**
 * Decoupled FE/nonprofit.asia CDN telemetry & learned PNG-wrapper offset table.
 * Kept top-level (independent of [Anime47Provider] / `MainAPI`) so [FeHlsEngine] never forces
 * host `MainAPI` classloading and runs cleanly in pure JVM fault-injection tests.
 */
internal object FeStreamHealth {
    internal const val EXPECTED_TS_OFFSET = 22610
    private const val MAX_DISTINCT_OFFSETS = 20
    private const val LOG_EVERY_N_SEGMENTS = 25L

    val lastGoodOffsetByHost = ConcurrentHashMap<String, Int>()
    val segmentsSeen = AtomicLong(0)
    val nonprofitSegments = AtomicLong(0)
    val offsetFoundFirstPeek = AtomicLong(0)
    val offsetZero = AtomicLong(0)
    val fastPathHits = AtomicLong(0)
    val fullScanHits = AtomicLong(0)
    val transientRetries = AtomicLong(0)
    val distinctOffsets = ConcurrentHashMap<Int, AtomicLong>()
    val cloudflareBlockSuspected = AtomicLong(0)
    val fallbackTriggered = AtomicLong(0)
    val fallbackSucceeded = AtomicLong(0)
    val fallbackFailed = AtomicLong(0)
    val ioExceptions = AtomicLong(0)
    val peekShort = AtomicLong(0)
    val badMagic = AtomicLong(0)
    val offsetVerifyOk = AtomicLong(0)
    val offsetVerifyFailed = AtomicLong(0)
    val totalProcessingMs = AtomicLong(0)
    val perCdnProceedMs = ConcurrentHashMap<String, AtomicLong>()
    val perCdnCount = ConcurrentHashMap<String, AtomicLong>()

    fun recordOffset(offset: Int) {
        if (offset != EXPECTED_TS_OFFSET && distinctOffsets.size < MAX_DISTINCT_OFFSETS) {
            distinctOffsets.getOrPut(offset) { AtomicLong(0) }.incrementAndGet()
        }
    }

    fun recordCdnProceed(cdnHost: String, proceedMs: Long) {
        perCdnProceedMs.getOrPut(cdnHost) { AtomicLong(0) }.addAndGet(proceedMs)
        perCdnCount.getOrPut(cdnHost) { AtomicLong(0) }.incrementAndGet()
    }

    fun maybeLogSummary(tag: String) {
        if (!Log.isLoggable(tag, Log.DEBUG)) return
        val n = nonprofitSegments.get()
        if (n > 0 && n % LOG_EVERY_N_SEGMENTS == 0L) {
            val avgMs = if (n > 0) totalProcessingMs.get() / n else 0
            val perCdnSummary = perCdnCount.entries.joinToString { (host, count) ->
                val c = count.get()
                val avg = if (c > 0) (perCdnProceedMs[host]?.get() ?: 0) / c else 0
                "$host(n=$c,tb=${avg}ms)"
            }
            Log.d(
                tag,
                "StreamHealthStats: tổng hợp sau $n segment nonprofit.asia " +
                    "(tổng ${segmentsSeen.get()} request qua interceptor) -> " +
                    "offsetFoundFirstPeek=${offsetFoundFirstPeek.get()}, offsetZero=${offsetZero.get()}, " +
                    "fastPathHits=${fastPathHits.get()}, fullScanHits=${fullScanHits.get()}, transientRetries=${transientRetries.get()}, " +
                    "distinctOffsetsLạKhácThường=${distinctOffsets.entries.joinToString { (k, v) -> "$k×${v.get()}" }}, " +
                    "peekShort=${peekShort.get()}, badMagic=${badMagic.get()}, " +
                    "offsetVerify=${offsetVerifyOk.get()} OK / ${offsetVerifyFailed.get()} SAI, " +
                    "cloudflareBlockSuspected=${cloudflareBlockSuspected.get()}, " +
                    "fallbackTriggered=${fallbackTriggered.get()} (thành công=${fallbackSucceeded.get()}, thất bại=${fallbackFailed.get()}), " +
                    "ioExceptions=${ioExceptions.get()}, thời gian xử lý TB=${avgMs}ms/segment, " +
                    "throughput theo CDN=[$perCdnSummary]"
            )
        }
    }
}

/**
 * Pure-Kotlin HLS playlist parsing, URL resolution, and heap-scaled memory profile helpers
 * for FE (`pl.vlogphim.net` + `cdn*.nonprofitimgs.asia`) streams.
 * Kept Android-free so every edge case is verified via pure JVM unit tests.
 */
internal object FeHlsPure {

    private val NONPROFIT_CDN_REGEX = Regex(
        """nonprofit(?:imgs)?\.asia|cdn\d+\.nonprofit""",
        RegexOption.IGNORE_CASE
    )
    private val BANDWIDTH_REGEX = Regex("""(?<![A-Za-z-])BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
    private val RESOLUTION_REGEX = Regex("""(?<![A-Za-z-])RESOLUTION=\d+x(\d+)""", RegexOption.IGNORE_CASE)
    private val RESOLUTION_WH_REGEX = Regex("""(?<![A-Za-z-])RESOLUTION=(\d+)x(\d+)""", RegexOption.IGNORE_CASE)
    private val NAME_ATTR_REGEX = Regex("""(?<![A-Za-z-])NAME="([^"]+)"""", RegexOption.IGNORE_CASE)
    private val URL_QUALITY_P_REGEX = Regex("""(?<![0-9])(2160|1440|1080|720|480|360|240|144)p(?![a-z0-9])""", RegexOption.IGNORE_CASE)
    private val URI_ATTR_REGEX = Regex("""URI="([^"]+)"""")
    // Standard 8-byte PNG IEND trailer: 'I','E','N','D' + CRC32 (AE 42 60 82)
    private val PNG_IEND_TRAILER = byteArrayOf(
        0x49, 0x45, 0x4E, 0x44,
        0xAE.toByte(), 0x42, 0x60, 0x82.toByte()
    )
    private val PNG_MAGIC_BYTES = byteArrayOf(
        0x89.toByte(), 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A
    )

    /** Collects `Set-Cookie` headers across an OkHttp redirect chain (oldest hop -> final response). */
    fun collectRedirectSetCookies(resp: Response): List<String> {
        val chain = ArrayList<Response>(2)
        var cur: Response? = resp
        while (cur != null) {
            chain.add(cur)
            cur = cur.priorResponse
        }
        val out = ArrayList<String>(4)
        for (i in chain.lastIndex downTo 0) {
            val values = runCatching { chain[i].headers.values("Set-Cookie") }.getOrDefault(emptyList())
            out.addAll(values)
        }
        return out
    }

    /**
     * Merges an existing `Cookie` header string with fresh `Set-Cookie` header values,
     * updating duplicate cookie names in-place so latest values win without sending stale duplicates.
     */
    fun mergeCookieHeader(existingCookie: String?, setCookies: List<String>): String {
        if (setCookies.isEmpty()) return existingCookie.orEmpty()
        val ordered = LinkedHashMap<String, String>(8)
        if (!existingCookie.isNullOrBlank()) {
            for (part in existingCookie.split(';')) {
                val trimmed = part.trim()
                if (trimmed.isEmpty()) continue
                val eq = trimmed.indexOf('=')
                if (eq > 0) {
                    ordered[trimmed.substring(0, eq).trim()] = trimmed.substring(eq + 1).trim()
                }
            }
        }
        for (raw in setCookies) {
            val pair = raw.substringBefore(';').trim()
            val eq = pair.indexOf('=')
            if (eq > 0) {
                ordered[pair.substring(0, eq).trim()] = pair.substring(eq + 1).trim()
            }
        }
        return ordered.entries.joinToString("; ") { (k, v) -> "$k=$v" }
    }

    /**
     * Safely detects 1- or 2-packet trailing MPEG-TS segments (188B or 376B, < 3-packet standard
     * sync threshold) wrapped inside a PNG header. Requires PNG magic, exact 188B-multiple tail
     * length, every packet boundary starting with `0x47`, AND either a previously verified host
     * offset or the exact 8-byte PNG `IEND`+CRC trailer immediately preceding [expectedOffset].
     */
    fun detectShortTrailingTsOffset(
        data: ByteArray,
        validLen: Int,
        expectedOffset: Int,
        totalLen: Long,
        isKnownHostOffset: Boolean
    ): Int {
        if (totalLen <= 12L || totalLen > Int.MAX_VALUE.toLong()) return -1
        val end = totalLen.toInt()
        if (validLen < end || data.size < end) return -1
        for (i in PNG_MAGIC_BYTES.indices) {
            if (data[i] != PNG_MAGIC_BYTES[i]) return -1
        }

        fun checkCandidate(off: Int, requireIend: Boolean): Boolean {
            if (off < 12 || off >= end) return false
            val rem = end - off
            if (rem < 188 || rem >= 188 * 3 || rem % 188 != 0) return false
            if (requireIend) {
                for (i in PNG_IEND_TRAILER.indices) {
                    if (data[off - PNG_IEND_TRAILER.size + i] != PNG_IEND_TRAILER[i]) return false
                }
            }
            var p = off
            while (p < end) {
                if (data[p] != 0x47.toByte()) return false
                p += 188
            }
            return true
        }

        // Fast check at expectedOffset first (allows non-standard PNG without IEND if host offset was already learned).
        if (checkCandidate(expectedOffset, requireIend = !isKnownHostOffset)) {
            return expectedOffset
        }
        // Fallback: if wrapper size changed on this CDN shard, check the exact 1- or 2-packet tail
        // positions (end - 188 and end - 376) with mandatory PNG IEND+CRC32 verification.
        if (checkCandidate(end - 376, requireIend = true)) return end - 376
        if (checkCandidate(end - 188, requireIend = true)) return end - 188
        return -1
    }

    /** Zero-allocation Okio [Buffer] counterpart of [detectShortTrailingTsOffset]. */
    fun hasValidShortPngWrappedTsBuffer(
        buf: Buffer,
        expectedOffset: Int,
        totalLen: Long,
        isKnownHostOffset: Boolean
    ): Boolean {
        if (expectedOffset < 12 || totalLen <= expectedOffset.toLong()) return false
        val remaining = totalLen - expectedOffset.toLong()
        if (remaining < 188L || remaining >= 188L * 3L || remaining % 188L != 0L) return false
        if (buf.size < totalLen) return false
        for (i in PNG_MAGIC_BYTES.indices) {
            if (buf[i.toLong()] != PNG_MAGIC_BYTES[i]) return false
        }
        if (!isKnownHostOffset) {
            for (i in PNG_IEND_TRAILER.indices) {
                if (buf[(expectedOffset - PNG_IEND_TRAILER.size + i).toLong()] != PNG_IEND_TRAILER[i]) return false
            }
        }
        var p = expectedOffset.toLong()
        while (p < totalLen) {
            if (buf[p] != 0x47.toByte()) return false
            p += 188L
        }
        return true
    }

    internal data class FeMemoryProfile(
        val cacheMaxBytes: Long,
        val maxCacheableSegBytes: Int,
        val prefetchMin: Int,
        val prefetchDefault: Int,
        val prefetchMax: Int,
        val prefetchThreads: Int,
        val urgentMaxThreads: Int,
        val okHttpMaxIdleConns: Int,
        val okHttpMaxRequests: Int,
        val okHttpMaxRequestsPerHost: Int
    )

    /**
     * Scales FE HLS cache, per-segment cache cap, prefetch depth, and thread pools to JVM heap
     * & CPU cores. Paired with [MemoryPressureGuard] for aggressive smoothness + OOM immunity.
     */
    internal fun computeFeMemoryProfile(
        heapMb: Long,
        cpuCores: Int,
        totalSystemRamMb: Long = 0L
    ): FeMemoryProfile {
        val effectiveHeapMb = HydraxPure.effectiveHeapMbForSystemRam(heapMb, totalSystemRamMb)
        val safeCores = maxOf(1, cpuCores)
        val midThreads = minOf(3, maxOf(2, safeCores / 2))
        val highThreads = minOf(4, maxOf(3, safeCores / 2))
        return when {
            effectiveHeapMb <= 192L -> FeMemoryProfile(
                cacheMaxBytes = 14L * 1024 * 1024,
                maxCacheableSegBytes = 5 * 1024 * 1024,
                prefetchMin = 1,
                prefetchDefault = 2,
                prefetchMax = 3,
                prefetchThreads = 2,
                urgentMaxThreads = 4,
                okHttpMaxIdleConns = 8,
                okHttpMaxRequests = 16,
                okHttpMaxRequestsPerHost = 6
            )
            effectiveHeapMb <= 288L -> FeMemoryProfile(
                cacheMaxBytes = 24L * 1024 * 1024,
                maxCacheableSegBytes = 6 * 1024 * 1024,
                prefetchMin = 2,
                prefetchDefault = 2,
                prefetchMax = 4,
                prefetchThreads = 3,
                urgentMaxThreads = 4,
                okHttpMaxIdleConns = 12,
                okHttpMaxRequests = 24,
                okHttpMaxRequestsPerHost = 8
            )
            effectiveHeapMb <= 512L -> FeMemoryProfile(
                cacheMaxBytes = 36L * 1024 * 1024,
                maxCacheableSegBytes = 8 * 1024 * 1024,
                prefetchMin = 2,
                prefetchDefault = 3,
                prefetchMax = 5,
                prefetchThreads = midThreads,
                urgentMaxThreads = 6,
                okHttpMaxIdleConns = 14,
                okHttpMaxRequests = 28,
                okHttpMaxRequestsPerHost = 10
            )
            else -> FeMemoryProfile(
                cacheMaxBytes = 56L * 1024 * 1024,
                maxCacheableSegBytes = 10 * 1024 * 1024,
                prefetchMin = 3,
                prefetchDefault = 4,
                prefetchMax = 6,
                prefetchThreads = highThreads,
                urgentMaxThreads = 6,
                okHttpMaxIdleConns = 16,
                okHttpMaxRequests = 36,
                okHttpMaxRequestsPerHost = 12
            )
        }
    }

    fun isNonprofitCdnUrl(url: String): Boolean = NONPROFIT_CDN_REGEX.containsMatchIn(url)

    /** Returns true if [text] is an HLS playlist (`#EXTM3U`), safely tolerating a leading UTF-8 BOM (`\uFEFF`). */
    fun isM3u8Playlist(text: String): Boolean =
        text.trimStart('\uFEFF', ' ', '\t', '\r', '\n').startsWith("#EXTM3U")

    fun resolveUrl(baseUrl: String, ref: String): String {
        val trimmed = ref.trim()
        if (trimmed.isEmpty()) return trimmed
        if (trimmed.startsWith("http://", ignoreCase = true) ||
            trimmed.startsWith("https://", ignoreCase = true)
        ) {
            return trimmed
        }
        if (trimmed.startsWith("//")) {
            val scheme = if (baseUrl.startsWith("http://", ignoreCase = true)) "http:" else "https:"
            return "$scheme$trimmed"
        }
        return try {
            URI(baseUrl).resolve(trimmed).toString()
        } catch (_: Exception) {
            trimmed
        }
    }

    /**
     * Extracts ordered segment URLs from an HLS media playlist (`#EXTM3U` containing `#EXTINF`).
     * Returns an empty list for master playlists or non-HLS payloads.
     */
    fun parseMediaPlaylistSegments(playlistText: String, baseUrl: String): List<String> {
        val trimmed = playlistText.trimStart('\uFEFF', ' ', '\t', '\r', '\n')
        if (!trimmed.startsWith("#EXTM3U")) return emptyList()
        if (!trimmed.contains("#EXTINF")) return emptyList()

        val segments = ArrayList<String>(64)
        var expectSegmentUri = false
        for (rawLine in trimmed.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXTINF")) {
                    expectSegmentUri = true
                }
                continue
            }
            if (expectSegmentUri) {
                val resolved = resolveUrl(baseUrl, line)
                if (resolved.isNotEmpty()) segments.add(resolved)
                expectSegmentUri = false
            }
        }
        return segments
    }

    internal data class HlsVariant(
        val url: String,
        val bandwidth: Int,
        val height: Int?,
        val hasSeparateAudio: Boolean = false
    )

    internal fun normalizeResolutionHeight(width: Int, height: Int): Int {
        if (height < 144) return height
        // Only lift ultrawide/cinema letterboxed heights UP to their standard width tier;
        // never downgrade taller 4:3 resolutions (e.g. 1440x1080 -> 1080, 960x720 -> 720, 640x480 -> 480).
        val widthTier = when {
            width >= 3800 && height >= 1400 -> 2160
            width >= 2500 && height >= 1000 -> 1440
            width >= 1900 && height >= 720 -> 1080
            width >= 1260 && height >= 500 -> 720
            width >= 800 && height >= 340 -> 480
            width >= 600 && height >= 240 -> 360
            else -> height
        }
        return maxOf(height, widthTier)
    }

    private fun inferHeightFromBandwidth(bandwidth: Int): Int? = when {
        bandwidth >= 2_400_000 -> 1080
        bandwidth >= 1_100_000 -> 720
        bandwidth >= 550_000 -> 480
        bandwidth >= 250_000 -> 360
        bandwidth > 0 -> 240
        else -> null
    }

    /**
     * Parses an HLS master playlist into rich [HlsVariant] entries for exposing separate FE
     * quality choices (1080p, 720p, 480p, 360p...) just like HY.
     * - Detects RFC 8216 external audio groups (`#EXT-X-MEDIA:TYPE=AUDIO,...,URI="..."`) so
     *   video-only variants are never split apart from separate audio tracks.
     * - Normalizes cinema aspect ratios (e.g. `1920x800` -> 1080p), falls back to `NAME="..."`,
     *   URL resolution tokens, or multi-variant bandwidth hints when `RESOLUTION=` is absent.
     * - Deduplicates by URL and by non-null height (keeping highest bandwidth per resolution),
     *   ordered highest quality / bandwidth first.
     */
    fun parseMasterPlaylistVariantInfos(playlistText: String, baseUrl: String): List<HlsVariant> {
        val trimmed = playlistText.trimStart('\uFEFF', ' ', '\t', '\r', '\n')
        if (!trimmed.startsWith("#EXTM3U")) return emptyList()
        if (!trimmed.contains("#EXT-X-STREAM-INF")) return emptyList()

        // RFC 8216 §4.3.4.1: external audio only exists when EXT-X-MEDIA TYPE=AUDIO specifies a non-blank URI.
        var hasExternalAudioGroup = false
        for (rawLine in trimmed.lineSequence()) {
            val line = rawLine.trim()
            if (line.startsWith("#EXT-X-MEDIA:") &&
                line.contains("TYPE=AUDIO", ignoreCase = true) &&
                URI_ATTR_REGEX.find(line)?.groupValues?.get(1)?.isNotBlank() == true
            ) {
                hasExternalAudioGroup = true
                break
            }
        }

        data class RawVariant(val url: String, val bandwidth: Int, val height: Int?, val separateAudio: Boolean)
        val raw = ArrayList<RawVariant>(6)
        var pendingInfLine: String? = null

        for (rawLine in trimmed.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-STREAM-INF")) {
                    pendingInfLine = line
                }
                continue
            }
            val inf = pendingInfLine
            if (inf != null) {
                val resolved = resolveUrl(baseUrl, line)
                if (resolved.isNotEmpty()) {
                    val bw = BANDWIDTH_REGEX.find(inf)?.groupValues?.get(1)?.toIntOrNull() ?: 0
                    val resMatch = RESOLUTION_WH_REGEX.find(inf)
                    val explicitHeight = if (resMatch != null) {
                        val w = resMatch.groupValues[1].toIntOrNull() ?: 0
                        val h = resMatch.groupValues[2].toIntOrNull() ?: 0
                        if (h >= 144) normalizeResolutionHeight(w, h) else null
                    } else {
                        null
                    }
                    val nameHeight = explicitHeight ?: NAME_ATTR_REGEX.find(inf)?.groupValues?.get(1)
                        ?.let { parseStreamQuality(it) }
                    val urlHeight = nameHeight ?: URL_QUALITY_P_REGEX.find(resolved)?.groupValues?.get(1)
                        ?.toIntOrNull()
                    val separateAudio = hasExternalAudioGroup && inf.contains("AUDIO=\"", ignoreCase = true)
                    raw.add(RawVariant(resolved, bw, urlHeight, separateAudio))
                }
                pendingInfLine = null
            }
        }
        if (raw.isEmpty()) return emptyList()

        // Deduplicate identical URLs (keep highest bandwidth / non-null height).
        val byUrl = LinkedHashMap<String, RawVariant>(raw.size)
        for (v in raw) {
            val prev = byUrl[v.url]
            if (prev == null || v.bandwidth > prev.bandwidth || (prev.height == null && v.height != null)) {
                byUrl[v.url] = v
            }
        }
        val uniqueByUrl = byUrl.values.toList()
        val explicitHeights = uniqueByUrl.mapNotNullTo(HashSet(uniqueByUrl.size)) { it.height }

        val enriched = uniqueByUrl.map { v ->
            // On multi-variant playlists, infer missing heights from BANDWIDTH without colliding
            // with any variant that declared an explicit height.
            val inferred = if (v.height == null && uniqueByUrl.size >= 2) {
                inferHeightFromBandwidth(v.bandwidth)?.takeIf { it !in explicitHeights }
            } else {
                null
            }
            HlsVariant(
                url = v.url,
                bandwidth = v.bandwidth,
                height = v.height ?: inferred,
                hasSeparateAudio = v.separateAudio
            )
        }.sortedWith(
            compareByDescending<HlsVariant> { it.height ?: 0 }
                .thenByDescending { it.bandwidth }
        )

        // Deduplicate multiple streams claiming the exact same non-null height (keep highest bandwidth).
        val seenHeights = HashSet<Int>(enriched.size)
        val out = ArrayList<HlsVariant>(enriched.size)
        for (v in enriched) {
            val h = v.height
            if (h == null || seenHeights.add(h)) {
                out.add(v)
            }
        }
        return out
    }

    /**
     * Extracts variant playlist `(bandwidth, resolvedUrl)` entries from an HLS master playlist
     * (`#EXT-X-STREAM-INF`), ordered highest bandwidth first.
     */
    fun parseMasterPlaylistVariants(playlistText: String, baseUrl: String): List<Pair<Int, String>> {
        val trimmed = playlistText.trimStart('\uFEFF', ' ', '\t', '\r', '\n')
        if (!trimmed.startsWith("#EXTM3U")) return emptyList()
        if (!trimmed.contains("#EXT-X-STREAM-INF")) return emptyList()

        val variants = ArrayList<Pair<Int, String>>(4)
        var pendingBandwidth: Int? = null
        for (rawLine in trimmed.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-STREAM-INF")) {
                    pendingBandwidth = BANDWIDTH_REGEX.find(line)?.groupValues?.get(1)?.toIntOrNull() ?: 0
                }
                continue
            }
            val bw = pendingBandwidth
            if (bw != null) {
                val resolved = resolveUrl(baseUrl, line)
                if (resolved.isNotEmpty()) variants.add(bw to resolved)
                pendingBandwidth = null
            }
        }
        return variants.sortedByDescending { it.first }
    }

    /** Extracts the maximum declared vertical video height from `#EXT-X-STREAM-INF` `RESOLUTION=WxH`. */
    fun parseMasterMaxHeight(playlistText: String): Int? {
        if (!playlistText.contains("#EXT-X-STREAM-INF")) return null
        var maxH: Int? = null
        for (rawLine in playlistText.lineSequence()) {
            val line = rawLine.trim()
            if (!line.startsWith("#EXT-X-STREAM-INF")) continue
            val m = RESOLUTION_WH_REGEX.find(line)
            val h = if (m != null) {
                val w = m.groupValues[1].toIntOrNull() ?: 0
                val rawH = m.groupValues[2].toIntOrNull() ?: 0
                if (rawH >= 144) normalizeResolutionHeight(w, rawH) else null
            } else {
                RESOLUTION_REGEX.find(line)?.groupValues?.get(1)?.toIntOrNull()?.takeIf { it >= 144 }
            }
            if (h != null) {
                maxH = if (maxH == null) h else maxOf(maxH, h)
            }
        }
        return maxH
    }

    /**
     * Rewrites relative segment/variant URIs and `URI="..."` tag attributes inside an HLS playlist
     * to absolute URLs against [baseUrl]. Used when an HTTP redirect changed the playlist directory
     * so serving a cached 200 response for the original URL resolves every child URI accurately.
     * Fast zero-copy no-op when all URIs are already absolute.
     */
    fun rewritePlaylistRelativeUris(playlistText: String, baseUrl: String): String {
        if (playlistText.isEmpty() || baseUrl.isBlank()) return playlistText
        val lines = playlistText.split('\n')
        var changed = false
        val out = ArrayList<String>(lines.size)
        for (rawLine in lines) {
            val hasCr = rawLine.endsWith('\r')
            val core = if (hasCr) rawLine.substring(0, rawLine.length - 1) else rawLine
            val trimmed = core.trim()
            val rewritten = when {
                trimmed.isEmpty() -> core
                trimmed.startsWith("#") -> {
                    if (core.contains("URI=\"")) {
                        URI_ATTR_REGEX.replace(core) { m ->
                            val ref = m.groupValues[1]
                            if (ref.startsWith("http://", ignoreCase = true) ||
                                ref.startsWith("https://", ignoreCase = true)
                            ) {
                                m.value
                            } else {
                                changed = true
                                "URI=\"${resolveUrl(baseUrl, ref)}\""
                            }
                        }
                    } else {
                        core
                    }
                }
                trimmed.startsWith("http://", ignoreCase = true) ||
                    trimmed.startsWith("https://", ignoreCase = true) -> core
                else -> {
                    changed = true
                    resolveUrl(baseUrl, trimmed)
                }
            }
            out.add(if (hasCr) "$rewritten\r" else rewritten)
        }
        return if (changed) out.joinToString("\n") else playlistText
    }
}

/**
 * Bucketed variable-size byte-array pool for FE HLS MPEG-TS segments (0.25–6 MiB).
 * Eliminates ART Large Object Space (LOS) `mmap`/`munmap`/page-fault churn during continuous
 * playback and rapid seeking while strictly bounding total spare RAM for 32-bit Android TVs.
 */
internal class FeSegmentBufferPool(
    private val maxTotalSpareBytes: Long,
    private val maxPerBucket: Int = 2
) : BufferRecycler {

    companion object {
        internal val BUCKET_SIZES: IntArray = intArrayOf(
            256 * 1024,
            512 * 1024,
            768 * 1024,
            1024 * 1024,
            1536 * 1024,
            2 * 1024 * 1024,
            2560 * 1024,
            3 * 1024 * 1024,
            4 * 1024 * 1024,
            5 * 1024 * 1024,
            6 * 1024 * 1024
        )

        internal fun selectBucketSize(requestedSize: Int): Int? {
            if (requestedSize <= 0) return null
            for (b in BUCKET_SIZES) {
                if (requestedSize <= b) return b
            }
            return null
        }

        private fun bucketIndexForExact(size: Int): Int {
            for (i in BUCKET_SIZES.indices) {
                if (BUCKET_SIZES[i] == size) return i
            }
            return -1
        }
    }

    private val buckets: Array<ArrayDeque<ByteArray>> = Array(BUCKET_SIZES.size) { ArrayDeque(maxPerBucket) }
    private var totalSpareBytes: Long = 0L

    fun acquire(requestedSize: Int): RefCountedBuffer {
        if (maxTotalSpareBytes <= 0L || maxPerBucket <= 0) {
            return RefCountedBuffer(ByteArray(requestedSize), pool = null)
        }
        val bucketSize = selectBucketSize(requestedSize)
        if (bucketSize == null || bucketSize.toLong() > maxTotalSpareBytes) {
            // Never round up to a bucket larger than maxTotalSpareBytes (unrecyclable slack).
            return RefCountedBuffer(ByteArray(requestedSize), pool = null)
        }
        val idx = bucketIndexForExact(bucketSize)
        val reused = synchronized(this) {
            val q = buckets[idx]
            if (q.isEmpty()) {
                null
            } else {
                val arr = q.removeLast()
                totalSpareBytes -= arr.size
                arr
            }
        }
        return RefCountedBuffer(reused ?: ByteArray(bucketSize), pool = this)
    }

    override fun recycle(bytes: ByteArray) {
        val len = bytes.size.toLong()
        if (maxTotalSpareBytes <= 0L || maxPerBucket <= 0 || len > maxTotalSpareBytes) return
        val idx = bucketIndexForExact(bytes.size)
        if (idx < 0) return
        synchronized(this) {
            val q = buckets[idx]
            if (q.size >= maxPerBucket) return
            // Verify upfront that evicting other buckets can actually create enough room.
            // Prevents wiping warm smaller buckets when same-bucket spares already prevent fit.
            val sameBucketBytes = q.size.toLong() * len
            if (sameBucketBytes + len > maxTotalSpareBytes) return
            while (totalSpareBytes + len > maxTotalSpareBytes) {
                var evicted = false
                for (i in buckets.indices) {
                    if (i != idx && buckets[i].isNotEmpty()) {
                        val drop = buckets[i].removeFirst()
                        totalSpareBytes -= drop.size
                        evicted = true
                        break
                    }
                }
                if (!evicted) return
            }
            q.addLast(bytes)
            totalSpareBytes += len
        }
    }

    fun clear() {
        synchronized(this) {
            for (q in buckets) q.clear()
            totalSpareBytes = 0L
        }
    }

    fun spareBytes(): Long = synchronized(this) { totalSpareBytes }

    fun spareCount(): Int = synchronized(this) {
        var c = 0
        for (q in buckets) c += q.size
        c
    }
}

/** Valid slice `[0, length)` inside a pooled/ref-counted [RefCountedBuffer]. */
internal class FePooledSlice(
    val buffer: RefCountedBuffer,
    val length: Int
) {
    val capacityBytes: Int get() = buffer.bytes.size
    fun retain(): FePooledSlice? = if (buffer.retain()) this else null
    fun release() = buffer.release()
}

/**
 * Ref-counted LRU cache for variable-size FE HLS segments backed by [FeSegmentBufferPool].
 * Accounts actual allocated backing capacity (`buffer.bytes.size`) so TV heap limits are exact.
 */
internal class FePooledSliceLruCache(private val maxBytes: Long) {
    private val map = LinkedHashMap<String, FePooledSlice>(32, 0.75f, true)
    private var bytes = 0L

    @Synchronized
    fun getRetained(key: String): FePooledSlice? {
        val hit = map[key] ?: return null
        return hit.retain()
    }

    @Synchronized fun contains(key: String): Boolean = map.containsKey(key)
    @Synchronized fun currentBytes(): Long = bytes

    @Synchronized
    fun evictNotMatchingPrefix(prefix: String): Int {
        var removed = 0
        val iter = map.entries.iterator()
        while (iter.hasNext()) {
            val e = iter.next()
            if (!e.key.startsWith(prefix)) {
                bytes -= e.value.capacityBytes
                e.value.release()
                iter.remove()
                removed++
            }
        }
        return removed
    }

    @Synchronized
    fun clear() {
        for (slice in map.values) {
            slice.release()
        }
        map.clear()
        bytes = 0L
    }

    /** Stores an ALREADY-RETAINED [FePooledSlice] (caller transfers 1 ref to cache). */
    @Synchronized
    fun putRetained(key: String, value: FePooledSlice) {
        map.put(key, value)?.let { old ->
            bytes -= old.capacityBytes
            old.release()
        }
        bytes += value.capacityBytes
        trimToMaxBytesLocked(maxBytes, keepKey = key)
    }

    @Synchronized
    fun trimToMaxBytes(targetBytes: Long) {
        trimToMaxBytesLocked(maxOf(0L, targetBytes), keepKey = null)
    }

    private fun trimToMaxBytesLocked(limit: Long, keepKey: String?) {
        val iter = map.entries.iterator()
        while (bytes > limit && iter.hasNext()) {
            val e = iter.next()
            if (e.key == keepKey && map.size == 1) break
            if (e.key == keepKey) continue
            bytes -= e.value.capacityBytes
            e.value.release()
            iter.remove()
        }
    }
}

/**
 * Progressive, variable-size HLS segment buffer with lazy pooled allocation, ref-counting,
 * and exact-goal Dekker reader wakeups.
 * - Backing `ByteArray` is acquired from [FeSegmentBufferPool] only after HTTP 200 + PNG-wrapper
 *   offset + size validation pass.
 * - Readers stream bytes progressively (8 KiB initial chunks) while the download is still in flight.
 * - `activeReaders` enables immediate cancellation of abandoned urgent segments on rapid seeking.
 */
internal class FeProgressiveSegment private constructor(
    initialBuffer: RefCountedBuffer?,
    initialExpectedLen: Int,
    initialPublished: Int,
    initialComplete: Boolean,
    initialContentType: MediaType?,
    @Volatile internal var isPrefetch: Boolean = false,
    private val bufferPool: FeSegmentBufferPool? = null,
    initialOwners: Int = 1,
    initialReaders: Int = 0
) {
    internal enum class HeaderState { READY, PASS_THROUGH, FAILED, TIMEOUT }

    internal class PromotedRescueState(
        val claimLock: AtomicBoolean,
        val armed: AtomicBoolean = AtomicBoolean(false),
        val fired: AtomicBoolean = AtomicBoolean(false),
        val done: CountDownLatch = CountDownLatch(1),
        val outcome: AtomicReference<Any?> = AtomicReference(null),
        val elapsedMs: AtomicLong = AtomicLong(0L),
        val ttfbMs: AtomicLong = AtomicLong(-1L),
        @Volatile var timerFuture: ScheduledFuture<*>? = null
    )

    @Suppress("PLATFORM_CLASS_MAPPED_TO_KOTLIN")
    private val lock = Object()

    @Volatile private var _buffer: RefCountedBuffer? = initialBuffer
    @Volatile private var released: Boolean = false
    private var liveOwners: Int = initialOwners
    private var loaderFinished: Boolean = false

    @Volatile private var _expectedLen: Int = initialExpectedLen
    @Volatile private var _contentType: MediaType? = initialContentType
    @Volatile private var publishedLen: Int = initialPublished
    @Volatile private var headerReady: Boolean = initialExpectedLen > 0
    @Volatile private var passThrough: Boolean = false
    @Volatile private var complete: Boolean = initialComplete
    @Volatile private var failed: Boolean = false

    @Volatile internal var isUrgent: Boolean = !isPrefetch
    @Volatile internal var isWarmUpPrefetch: Boolean = false
    @Volatile internal var cancelled: Boolean = false
    @Volatile internal var activeCall: Call? = null
    @Volatile internal var secondaryCall: Call? = null
    @Volatile internal var promotedAtMs: Long = 0L
    @Volatile internal var activeRescue: PromotedRescueState? = null
    @Volatile internal var queuedAction: (() -> Unit)? = null
    private val started = AtomicBoolean(false)
    private val promotedOnce = AtomicBoolean(false)
    private val readers = AtomicInteger(initialReaders)
    @Volatile private var minWaiterGoal: Int = Int.MAX_VALUE

    fun tryClaimStart(): Boolean = started.compareAndSet(false, true)
    val isStarted: Boolean get() = started.get()

    /** Lock-free, use-after-free-proof copy of `[srcPos, srcPos + length)` into [sink]. */
    fun copyToSink(srcPos: Int, length: Int, sink: Buffer): Boolean {
        val buf = _buffer ?: return false
        if (!buf.retain()) return false
        return try {
            sink.write(buf.bytes, srcPos, length)
            true
        } finally {
            buf.release()
        }
    }

    constructor(isPrefetch: Boolean = false, bufferPool: FeSegmentBufferPool? = null) :
        this(null, -1, 0, false, null, isPrefetch, bufferPool, initialOwners = 1, initialReaders = 0)

    companion object {
        fun completed(bytes: ByteArray, contentType: MediaType? = null): FeProgressiveSegment =
            FeProgressiveSegment(
                initialBuffer = RefCountedBuffer(bytes, null),
                initialExpectedLen = bytes.size,
                initialPublished = bytes.size,
                initialComplete = true,
                initialContentType = contentType,
                isPrefetch = false,
                initialOwners = 1,
                initialReaders = 0
            )

        /** Adopts an already-retained [FePooledSlice] for a single reader (released on [detachReader]). */
        fun completedRetained(slice: FePooledSlice, contentType: MediaType? = null): FeProgressiveSegment =
            FeProgressiveSegment(
                initialBuffer = slice.buffer,
                initialExpectedLen = slice.length,
                initialPublished = slice.length,
                initialComplete = true,
                initialContentType = contentType,
                isPrefetch = false,
                initialOwners = 1,
                initialReaders = 1
            )
    }

    val expectedLen: Int get() = _expectedLen
    val contentType: MediaType? get() = _contentType
    val availableBytes: Int get() = publishedLen
    val isComplete: Boolean get() = complete
    val isFailed: Boolean get() = failed
    val isPassThrough: Boolean get() = passThrough
    val isBufferAllocated: Boolean get() = _buffer != null
    val activeReaderCount: Int get() = readers.get()

    internal val data: ByteArray
        get() = _buffer?.bytes ?: throw IllegalStateException("FeProgressiveSegment buffer accessed before initHeader")

    fun attachReader(): Boolean {
        synchronized(lock) {
            if (released || failed) return false
            liveOwners++
            readers.incrementAndGet()
            return true
        }
    }

    fun detachReader() {
        readers.decrementAndGet()
        synchronized(lock) {
            releaseOwnerLocked()
        }
    }

    fun finishLoader() {
        queuedAction = null
        synchronized(lock) {
            if (loaderFinished) return
            loaderFinished = true
            releaseOwnerLocked()
        }
    }

    private fun releaseOwnerLocked() {
        if (liveOwners > 0 && --liveOwners == 0) {
            released = true
            val buf = _buffer
            _buffer = null
            buf?.release()
        }
    }

    fun retainSliceForCache(): FePooledSlice? {
        synchronized(lock) {
            val buf = _buffer ?: return null
            val len = _expectedLen
            if (len <= 0) return null
            return if (buf.retain()) FePooledSlice(buf, len) else null
        }
    }

    fun promoteToUrgent(): Boolean {
        synchronized(lock) {
            if (failed) return false
            cancelled = false
            isUrgent = true
            isWarmUpPrefetch = false
            val wasPrefetch = isPrefetch
            isPrefetch = false
            if (wasPrefetch && promotedOnce.compareAndSet(false, true)) {
                promotedAtMs = System.currentTimeMillis()
                return true
            }
            return false
        }
    }

    /** Atomically cancels and marks failed ONLY if no reader is attached and not yet complete. */
    fun cancelIfUnused(): Boolean {
        val call1: Call?
        val call2: Call?
        val rescueFuture: ScheduledFuture<*>?
        synchronized(lock) {
            if (readers.get() > 0 || complete) return false
            if (cancelled && failed) return true
            cancelled = true
            failed = true
            queuedAction = null
            call1 = activeCall
            call2 = secondaryCall
            activeCall = null
            secondaryCall = null
            rescueFuture = activeRescue?.timerFuture
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
        }
        call1?.cancel()
        call2?.cancel()
        rescueFuture?.cancel(false)
        return true
    }

    /** Marks this segment cancelled and aborts any active primary/hedged HTTP calls (race-free). */
    fun cancel() {
        cancelled = true
        activeCall?.cancel()
        secondaryCall?.cancel()
        activeRescue?.timerFuture?.cancel(false)
    }

    /** Acquires a pooled/exact stripped MPEG-TS buffer and wakes any reader awaiting response headers. */
    fun initHeader(cleanLen: Int, mediaType: MediaType?): ByteArray? {
        if (cleanLen <= 0) return null
        synchronized(lock) {
            if (failed || passThrough || released) return null
            val existing = _buffer
            if (existing != null) return existing.bytes
            val allocated = bufferPool?.acquire(cleanLen) ?: RefCountedBuffer(ByteArray(cleanLen), null)
            _buffer = allocated
            _expectedLen = cleanLen
            _contentType = mediaType
            headerReady = true
            lock.notifyAll()
            return allocated.bytes
        }
    }

    /** Zero-copy handoff when an immutable stripped buffer is already present. */
    fun publishCompleted(existingBytes: ByteArray, mediaType: MediaType? = null): Boolean {
        if (existingBytes.isEmpty()) return false
        return publishCompletedSlice(FePooledSlice(RefCountedBuffer(existingBytes, null), existingBytes.size), mediaType)
    }

    /** Zero-copy handoff adopting an already-retained [FePooledSlice]. */
    fun publishCompletedSlice(slice: FePooledSlice, mediaType: MediaType? = null): Boolean {
        if (slice.length <= 0) {
            slice.release()
            return false
        }
        synchronized(lock) {
            if (failed || passThrough || released) {
                slice.release()
                return false
            }
            if (complete) {
                slice.release()
                return true
            }
            val old = _buffer
            _buffer = slice.buffer
            old?.release()
            _expectedLen = slice.length
            _contentType = mediaType
            publishedLen = slice.length
            headerReady = true
            complete = true
            activeCall = null
            secondaryCall = null
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
            return true
        }
    }

    fun advancePublished(newEnd: Int) {
        val exp = _expectedLen
        if (exp <= 0) return
        val clamped = minOf(newEnd, exp)
        if (clamped <= publishedLen || complete || failed) return
        publishedLen = clamped
        if (clamped >= minWaiterGoal) {
            synchronized(lock) {
                minWaiterGoal = Int.MAX_VALUE
                lock.notifyAll()
            }
        }
    }

    fun markComplete(): Boolean {
        synchronized(lock) {
            if (failed || passThrough || _expectedLen <= 0 || publishedLen != _expectedLen) return false
            complete = true
            activeCall = null
            secondaryCall = null
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
            return true
        }
    }

    fun markPassThrough() {
        synchronized(lock) {
            if (complete) return
            passThrough = true
            failed = true
            activeCall = null
            secondaryCall = null
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
        }
    }

    fun markFailed() {
        synchronized(lock) {
            if (complete) return
            failed = true
            activeCall = null
            secondaryCall = null
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
        }
    }

    fun awaitHeader(timeoutMs: Long): HeaderState {
        if (headerReady) return HeaderState.READY
        if (passThrough) return HeaderState.PASS_THROUGH
        if (failed) return HeaderState.FAILED
        val deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxOf(0L, timeoutMs))
        synchronized(lock) {
            while (!headerReady && !passThrough && !failed) {
                val remainingNs = deadlineNs - System.nanoTime()
                if (remainingNs <= 0L) return HeaderState.TIMEOUT
                val waitMs = (remainingNs + 999_999L) / 1_000_000L
                try {
                    lock.wait(waitMs)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    throw InterruptedIOException("FE segment header wait interrupted")
                }
            }
            return when {
                headerReady -> HeaderState.READY
                passThrough -> HeaderState.PASS_THROUGH
                else -> HeaderState.FAILED
            }
        }
    }

    fun awaitMoreThan(pos: Int, timeoutMs: Long): Int {
        val exp = _expectedLen
        if (exp > 0 && pos >= exp) return exp
        val goal = if (exp > 0) minOf(pos + 1, exp) else pos + 1
        if (publishedLen >= goal || complete || failed) return publishedLen
        val deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxOf(0L, timeoutMs))
        synchronized(lock) {
            while (publishedLen < goal && !complete && !failed) {
                if (goal < minWaiterGoal) {
                    minWaiterGoal = goal
                }
                // Dekker barrier: re-check volatile publishedLen AFTER volatile store to minWaiterGoal.
                if (publishedLen >= goal || complete || failed) break
                val remainingNs = deadlineNs - System.nanoTime()
                if (remainingNs <= 0L) break
                val waitMs = (remainingNs + 999_999L) / 1_000_000L
                try {
                    lock.wait(waitMs)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    throw InterruptedIOException("FE segment read wait interrupted")
                }
            }
            return publishedLen
        }
    }
}

/**
 * Playlist-aware HLS acceleration engine for Anime47 FE streams (`pl.vlogphim.net` +
 * `cdn*.nonprofitimgs.asia`):
 * - Short-TTL `.m3u8` playlist cache so ExoPlayer avoids duplicate startup RTTs after preflight.
 * - Background pre-warming of the variant playlist & first segment(s) during `loadLinks`.
 * - Parallel lookahead prefetch across CDN shards (`cdn2/4/6/7.nonprofitimgs.asia`) with
 *   already-stripped MPEG-TS buffers cached in a heap-scaled LRU for instant backward/short seeks.
 * - Immediate cancel-on-seek (for both stale prefetches and abandoned zero-reader urgent downloads)
 *   + progressive streaming (8 KiB initial chunks) for minimal seek stutter.
 */
internal object FeHlsEngine {

    private const val TAG = "FeHlsEngine"
    private const val VOD_PLAYLIST_TTL_MS = 240_000L
    private const val LIVE_PLAYLIST_TTL_MS = 30_000L
    private const val MAX_PLAYLIST_CACHE = 24
    private const val MAX_PLAYLIST_INDEX = 32
    private const val MAX_PLAYLIST_BYTES = 512 * 1024
    private const val TS_PACKET_SIZE = 188
    private const val TS_SYNC_PEEK_BYTES = 65536L
    private const val INITIAL_URGENT_CHUNK_BYTES = 8 * 1024
    private const val INITIAL_URGENT_THRESHOLD = 64 * 1024
    private const val STREAM_READ_BUF_BYTES = 64 * 1024
    private const val HEADER_WAIT_TIMEOUT_MS = 18_000L
    private const val SEGMENT_WAIT_TIMEOUT_MS = 35_000L

    private val MEDIA_TYPE_M3U8 = "application/vnd.apple.mpegurl".toMediaTypeOrNull()
    private val MEDIA_TYPE_TS = "video/mp2t".toMediaTypeOrNull()
    private val PNG_MAGIC = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)

    private fun hasPngMagic(buf: Buffer): Boolean {
        if (buf.size < PNG_MAGIC.size.toLong()) return false
        for (i in PNG_MAGIC.indices) {
            if (buf[i.toLong()] != PNG_MAGIC[i]) return false
        }
        return true
    }

    private val profile: FeHlsPure.FeMemoryProfile = FeHlsPure.computeFeMemoryProfile(
        heapMb = Runtime.getRuntime().maxMemory() / (1024L * 1024L),
        cpuCores = Runtime.getRuntime().availableProcessors(),
        totalSystemRamMb = MemoryPressureGuard.totalSystemRamMb()
    )

    @Volatile private var httpClientInitialized = false
    @Volatile private var hedgeHttpClientInitialized = false

    private val httpClient: OkHttpClient by lazy {
        httpClientInitialized = true
        OkHttpClient.Builder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .readTimeout(8, TimeUnit.SECONDS)
            .writeTimeout(10, TimeUnit.SECONDS)
            .connectionPool(ConnectionPool(profile.okHttpMaxIdleConns, 5, TimeUnit.MINUTES))
            .dispatcher(Dispatcher().apply {
                maxRequests = profile.okHttpMaxRequests
                maxRequestsPerHost = profile.okHttpMaxRequestsPerHost
            })
            .protocols(listOf(Protocol.HTTP_2, Protocol.HTTP_1_1))
            .retryOnConnectionFailure(true)
            .build()
    }

    // Separate lazy client with an independent ConnectionPool so hedged retries on stalled urgent
    // segments open a fresh TCP/TLS socket instead of multiplexing onto a head-of-line stalled H2 socket.
    private val hedgeHttpClient: OkHttpClient by lazy {
        hedgeHttpClientInitialized = true
        OkHttpClient.Builder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .readTimeout(8, TimeUnit.SECONDS)
            .writeTimeout(10, TimeUnit.SECONDS)
            .connectionPool(ConnectionPool(4, 2, TimeUnit.MINUTES))
            .protocols(listOf(Protocol.HTTP_2, Protocol.HTTP_1_1))
            .retryOnConnectionFailure(true)
            .build()
    }

    private val hedgeScheduler: ScheduledExecutorService by lazy {
        ScheduledThreadPoolExecutor(
            1,
            ThreadFactory { r -> Thread(r, "fe-hls-hedge").apply { isDaemon = true } }
        ).apply {
            removeOnCancelPolicy = true
            setKeepAliveTime(30, TimeUnit.SECONDS)
            allowCoreThreadTimeOut(true)
        }
    }

    /** Evicts idle sockets only on already-initialized pools (safe for plugin unload). */
    fun evictIdleConnectionsIfInitialized() {
        if (httpClientInitialized) runCatching { httpClient.connectionPool.evictAll() }
        if (hedgeHttpClientInitialized) runCatching { hedgeHttpClient.connectionPool.evictAll() }
    }

    private val cdnHostHealth = HostHealthTracker()

    private val adaptivePrefetch = AdaptivePrefetchController(
        minAhead = profile.prefetchMin,
        defaultAhead = profile.prefetchDefault,
        maxAhead = profile.prefetchMax
    )

    private val poolMaxSpareBytes: Long = minOf(6L * 1024 * 1024, profile.cacheMaxBytes / 4L)
    private val effectiveCacheBytes: Long = maxOf(8L * 1024 * 1024, profile.cacheMaxBytes - poolMaxSpareBytes)
    private val feBufferPool = FeSegmentBufferPool(maxTotalSpareBytes = poolMaxSpareBytes, maxPerBucket = 2)
    private val segmentCache = FePooledSliceLruCache(effectiveCacheBytes)
    private val inflight = ConcurrentHashMap<String, FeProgressiveSegment>()

    // Short-TTL playlist cache + API-21-safe single-flight deduplication so ExoPlayer and
    // loadSingleStream join any background warm-up fetch instead of issuing duplicate .m3u8 requests.
    internal data class CachedPlaylist(
        val atMs: Long,
        val text: String,
        val contentType: String?,
        val finalUrl: String,
        val mergedCookies: String? = null
    )
    private class InflightPlaylist(
        val latch: CountDownLatch = CountDownLatch(1),
        val warmSegments: AtomicBoolean = AtomicBoolean(false),
        @Volatile var result: CachedPlaylist? = null
    )
    private val playlistCache = object : LinkedHashMap<String, CachedPlaylist>(16, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CachedPlaylist>?): Boolean =
            size > MAX_PLAYLIST_CACHE
    }
    private val playlistInflight = ConcurrentHashMap<String, InflightPlaylist>()

    // Indexed media playlists (ordered segment URLs for lookahead prefetch & seek cancellation).
    private class PlaylistIndex(
        val key: String,
        val segments: List<String>,
        val urlToIndex: HashMap<String, Int>,
        val headers: Map<String, String>,
        val height: Int? = null
    )
    private val playlistIndices = object : LinkedHashMap<String, PlaylistIndex>(8, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, PlaylistIndex>?): Boolean =
            size > MAX_PLAYLIST_INDEX
    }

    @Volatile var lastActiveAtMs: Long = 0L
    @Volatile private var hasActiveState: Boolean = false
    @Volatile private var activePlaylistKey: String? = null
    @Volatile private var activeSegIndex: Int = -1
    @Volatile private var lastActiveVariantHeight: Int? = null
    private val taskSeq = AtomicLong(0L)

    private class PrioritizedTask(
        val priority: Int,
        val seq: Long,
        private val action: () -> Unit
    ) : Runnable, Comparable<PrioritizedTask> {
        override fun run() = action()
        override fun compareTo(other: PrioritizedTask): Int {
            val cmp = priority.compareTo(other.priority)
            return if (cmp != 0) cmp else seq.compareTo(other.seq)
        }
    }

    // Dedicated tiny pool exclusively for 1-5 KiB .m3u8 playlist warm-ups so ExoPlayer joining
    // single-flight playlist fetches NEVER stalls behind 2-4 MiB .ts segment downloads!
    private val playlistExecutor: ThreadPoolExecutor by lazy {
        ThreadPoolExecutor(
            2, 2, 15, TimeUnit.SECONDS,
            LinkedBlockingQueue<Runnable>(),
            ThreadFactory { r -> Thread(r, "fe-hls-playlist").apply { isDaemon = true } }
        ).apply { allowCoreThreadTimeOut(true) }
    }

    private val urgentExecutor: ThreadPoolExecutor by lazy {
        ThreadPoolExecutor(
            2, profile.urgentMaxThreads, 30, TimeUnit.SECONDS,
            SynchronousQueue<Runnable>(),
            ThreadFactory { r -> Thread(r, "fe-hls-urgent").apply { isDaemon = true } },
            ThreadPoolExecutor.CallerRunsPolicy()
        ).apply { allowCoreThreadTimeOut(true) }
    }

    private val prefetchExecutor: ThreadPoolExecutor by lazy {
        ThreadPoolExecutor(
            profile.prefetchThreads, profile.prefetchThreads, 30, TimeUnit.SECONDS,
            PriorityBlockingQueue<Runnable>(),
            ThreadFactory { r -> Thread(r, "fe-hls-prefetch").apply { isDaemon = true } }
        ).apply { allowCoreThreadTimeOut(true) }
    }

    fun isActivelyStreaming(nowMs: Long = System.currentTimeMillis()): Boolean =
        lastActiveAtMs > 0L && (nowMs - lastActiveAtMs) < 25_000L

    fun hasActiveReaders(): Boolean {
        for (seg in inflight.values) {
            if (seg.activeReaderCount > 0) return true
        }
        return false
    }

    /** Zero-lock fast check before mutual RAM eviction when HY is active. */
    fun clearCacheIfNonEmpty() {
        if (hasActiveState || segmentCache.currentBytes() > 0L) clearCache()
    }

    /** Responds to Android OS `ComponentCallbacks2.onTrimMemory` / `onLowMemory` signals. */
    fun trimMemory(retainRatio: Double) {
        if (!hasActiveState && segmentCache.currentBytes() <= 0L && feBufferPool.spareBytes() <= 0L && inflight.isEmpty()) {
            return
        }
        feBufferPool.clear()
        if (retainRatio <= 0.0) {
            clearCache()
        } else {
            val targetBytes = (effectiveCacheBytes.toDouble() * retainRatio.coerceIn(0.0, 1.0)).toLong()
            segmentCache.trimToMaxBytes(targetBytes)
        }
    }

    /** Clears cached FE segments & spare pool (e.g. when switching to HY playback) to stay TV-RAM safe. */
    fun clearCache() {
        cancelAllPrefetches()
        segmentCache.clear()
        feBufferPool.clear()
        hasActiveState = false
    }

    /** Clears playlists, indices, and cached segments (e.g. on account logout/switch). */
    fun clearAll() {
        clearCache()
        synchronized(playlistCache) { playlistCache.clear() }
        synchronized(playlistIndices) { playlistIndices.clear() }
        activePlaylistKey = null
        activeSegIndex = -1
        lastActiveVariantHeight = null
    }

    private fun cancelAllPrefetches() {
        for ((k, seg) in inflight) {
            if (seg.activeReaderCount <= 0 && (seg.isPrefetch || !seg.isUrgent)) {
                if (seg.cancelIfUnused()) {
                    inflight.remove(k, seg)
                }
            }
        }
    }

    // ===================== Playlist Cache & Pre-Warm =====================

    fun cachePlaylist(
        url: String,
        text: String,
        contentType: String?,
        finalUrl: String = url,
        mergedCookies: String? = null
    ) {
        if (text.length > MAX_PLAYLIST_BYTES) return
        synchronized(playlistCache) {
            playlistCache[url] = CachedPlaylist(System.currentTimeMillis(), text, contentType, finalUrl, mergedCookies)
        }
    }

    private fun playlistTtlFor(text: String): Long =
        if (text.contains("#EXT-X-ENDLIST") || text.contains("#EXT-X-STREAM-INF")) VOD_PLAYLIST_TTL_MS
        else LIVE_PLAYLIST_TTL_MS

    private fun getFreshCachedPlaylist(url: String, now: Long = System.currentTimeMillis()): CachedPlaylist? =
        synchronized(playlistCache) {
            val hit = playlistCache[url]
            if (hit != null && now - hit.atMs >= playlistTtlFor(hit.text)) {
                playlistCache.remove(url)
                null
            } else {
                hit
            }
        }

    /** Returns fresh cached `.m3u8` text in 0ms (or `null` on miss/expiry), e.g. for quality badge resolution. */
    fun getCachedPlaylistText(url: String): String? = getFreshCachedPlaylist(url)?.text

    /** Returns fresh cached playlist entry (including redirect-resolved [CachedPlaylist.finalUrl]) in 0ms. */
    fun getCachedPlaylistEntry(url: String): CachedPlaylist? = getFreshCachedPlaylist(url)

    /**
     * Synchronously resolves an FE `.m3u8` playlist via RAM cache -> single-flight inflight join ->
     * warm HTTP/2 pool fetch. Used by `loadSingleStream` on warm host cookies to split FE master
     * playlists into separate quality links with minimal RTT and zero duplicate fetches.
     */
    fun fetchPlaylistSync(
        playlistUrl: String,
        playlistHeaders: Map<String, String>,
        joinTimeoutMs: Long = 5_000L
    ): CachedPlaylist? {
        getFreshCachedPlaylist(playlistUrl)?.let { return it }
        val existing = playlistInflight[playlistUrl]
        if (existing != null) {
            try {
                existing.latch.await(joinTimeoutMs, TimeUnit.MILLISECONDS)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return null
            }
            return existing.result ?: getFreshCachedPlaylist(playlistUrl)
        }

        val holder = InflightPlaylist()
        val prev = playlistInflight.putIfAbsent(playlistUrl, holder)
        if (prev != null) {
            try {
                prev.latch.await(joinTimeoutMs, TimeUnit.MILLISECONDS)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return null
            }
            return prev.result ?: getFreshCachedPlaylist(playlistUrl)
        }
        return try {
            val fetched = fetchPlaylistSingleFlightBody(playlistUrl, HashMap(playlistHeaders))
            if (fetched != null) {
                holder.result = fetched.entry
            }
            fetched?.entry
        } finally {
            holder.latch.countDown()
            playlistInflight.remove(playlistUrl, holder)
        }
    }

    fun getCachedPlaylistResponse(request: Request): Response? {
        if (!request.method.equals("GET", ignoreCase = true)) return null
        val url = request.url.toString()
        val now = System.currentTimeMillis()
        var entry = getFreshCachedPlaylist(url, now)
        // Single-flight join: if a background warm-up is already fetching this exact .m3u8, join it!
        if (entry == null) {
            val inflightFetch = playlistInflight[url]
            if (inflightFetch != null) {
                try {
                    inflightFetch.latch.await(6L, TimeUnit.SECONDS)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    return null
                }
                entry = inflightFetch.result ?: getFreshCachedPlaylist(url)
            }
        }
        val resolved = entry ?: return null
        // ExoPlayer is actively loading this FE playlist right now: mark FE active so immediate
        // seg0 warm-up is never suppressed by stale HY activity from <25s ago, and guarantee the
        // playlist stays indexed (plus seg0 warmed when previously skipped behind HY startup).
        lastActiveAtMs = now
        if (resolved.text.contains("#EXTINF")) {
            val idxKey = resolved.finalUrl.ifBlank { url }
            val existingIdx = synchronized(playlistIndices) { playlistIndices[idxKey] }
            val reqHeaders = extractCleanedCdnHeaders(request)
            if (existingIdx == null) {
                registerMediaPlaylist(idxKey, resolved.text, reqHeaders, warmFirstSegment = true)
            } else {
                val seg0Url = existingIdx.segments.firstOrNull()
                if (seg0Url != null && FeHlsPure.isNonprofitCdnUrl(seg0Url) &&
                    MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.CRITICAL
                ) {
                    val seg0Key = segCacheKey(existingIdx.key, seg0Url)
                    if (!segmentCache.contains(seg0Key) && !inflight.containsKey(seg0Key)) {
                        startSegmentDownloadIfAbsent(
                            playlistKey = existingIdx.key,
                            segUrl = seg0Url,
                            segIndex = 0,
                            cacheKey = seg0Key,
                            headers = reqHeaders.ifEmpty { existingIdx.headers },
                            priority = 12,
                            isPrefetch = true,
                            isWarmUpPrefetch = true
                        )
                    }
                }
            }
        }
        val mediaType = resolved.contentType?.toMediaTypeOrNull() ?: MEDIA_TYPE_M3U8
        val bytes = resolved.text.toByteArray(Charsets.UTF_8)
        feLogD(TAG) { "playlistCache HIT (${bytes.size}B) url=$url" }
        return Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .code(200)
            .message("OK")
            .header("Content-Type", mediaType.toString())
            .header("Content-Length", bytes.size.toString())
            .body(bytes.toResponseBody(mediaType))
            .build()
    }

    /**
     * Asynchronously fetches, caches, and pre-warms an FE `.m3u8` URL in the background using
     * single-flight deduplication — lets `loadLinks()` return in 0ms once host cookies are warm.
     */
    fun warmUpUrlAsync(
        playlistUrl: String,
        playlistHeaders: Map<String, String>,
        warmSegments: Boolean = true
    ) {
        val cached = getFreshCachedPlaylist(playlistUrl)
        if (cached != null) {
            // Playlist already fresh in RAM; if warmSegments is requested, ensure seg0 is still cached
            // (handles 94% next-episode refresh if seg0 was evicted from LRU during a long ending).
            if (warmSegments) {
                warmUpFromPlaylist(
                    playlistUrl = playlistUrl,
                    playlistText = cached.text,
                    playlistHeaders = playlistHeaders,
                    warmSegments = true,
                    finalUrl = cached.finalUrl
                )
            }
            return
        }
        val existingInflight = playlistInflight[playlistUrl]
        if (existingInflight != null) {
            if (warmSegments) existingInflight.warmSegments.set(true)
            return
        }

        val holder = InflightPlaylist(warmSegments = AtomicBoolean(warmSegments))
        val prev = playlistInflight.putIfAbsent(playlistUrl, holder)
        if (prev != null) {
            if (warmSegments) prev.warmSegments.set(true)
            return
        }
        val headersSnapshot = HashMap(playlistHeaders)
        try {
            playlistExecutor.execute {
                try {
                    val fetched = fetchPlaylistSingleFlightBody(playlistUrl, headersSnapshot)
                    if (fetched != null) {
                        holder.result = fetched.entry
                        // Wake any ExoPlayer thread waiting on single-flight BEFORE async segment warm-up scheduling.
                        holder.latch.countDown()
                        warmUpFromPlaylist(
                            playlistUrl = playlistUrl,
                            playlistText = fetched.entry.text,
                            playlistHeaders = fetched.headers,
                            warmSegments = holder.warmSegments.get(),
                            finalUrl = fetched.finalUrl
                        )
                    }
                } finally {
                    holder.latch.countDown()
                    playlistInflight.remove(playlistUrl, holder)
                }
            }
        } catch (_: Exception) {
            holder.latch.countDown()
            playlistInflight.remove(playlistUrl, holder)
        }
    }

    private class FetchedPlaylist(
        val entry: CachedPlaylist,
        val headers: Map<String, String>,
        val finalUrl: String
    )

    private fun fetchPlaylistSingleFlightBody(
        url: String,
        playlistHeaders: Map<String, String>
    ): FetchedPlaylist? {
        return runCatching {
            val reqBuilder = Request.Builder().url(url)
            val isVlogphim = url.contains("vlogphim.net", ignoreCase = true)
            playlistHeaders.forEach { (k, v) ->
                if (!k.equals("authority", ignoreCase = true) &&
                    !k.equals("Host", ignoreCase = true) &&
                    !k.equals("Range", ignoreCase = true) &&
                    !k.equals("Accept-Encoding", ignoreCase = true) &&
                    !k.equals("If-None-Match", ignoreCase = true) &&
                    !k.equals("If-Modified-Since", ignoreCase = true) &&
                    !k.equals("If-Range", ignoreCase = true) &&
                    (isVlogphim || !k.equals("Origin", ignoreCase = true))
                ) {
                    reqBuilder.header(k, v)
                }
            }
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val ct = resp.header("Content-Type")
                val declared = resp.body.contentLength()
                if (declared > MAX_PLAYLIST_BYTES) return@use null
                val setCookies = FeHlsPure.collectRedirectSetCookies(resp)
                // Strictly bound streamed bytes even when Transfer-Encoding: chunked (declared == -1L).
                val src = resp.body.source()
                if (src.request(MAX_PLAYLIST_BYTES.toLong() + 1L)) return@use null
                val rawBodyText = src.readUtf8()
                if (rawBodyText.length <= MAX_PLAYLIST_BYTES && FeHlsPure.isM3u8Playlist(rawBodyText)) {
                    val finalUrl = resp.request.url.toString()
                    // If HTTP redirect changed the directory, rewrite relative URIs to absolute so
                    // serving cached 200 for the original URL resolves every child URI accurately.
                    val normalizedText = if (finalUrl != url) {
                        FeHlsPure.rewritePlaylistRelativeUris(rawBodyText, finalUrl)
                    } else {
                        rawBodyText
                    }
                    val mergedCookies = if (setCookies.isNotEmpty()) {
                        val existingCookie = playlistHeaders.entries
                            .firstOrNull { it.key.equals("Cookie", ignoreCase = true) }?.value
                        FeHlsPure.mergeCookieHeader(existingCookie, setCookies).takeIf { it.isNotEmpty() }
                    } else {
                        null
                    }
                    val entry = CachedPlaylist(System.currentTimeMillis(), normalizedText, ct, finalUrl, mergedCookies)
                    cachePlaylist(url, normalizedText, ct, finalUrl, mergedCookies)
                    if (finalUrl != url) {
                        cachePlaylist(finalUrl, normalizedText, ct, finalUrl, mergedCookies)
                    }
                    val effectiveHeaders = if (mergedCookies != null) {
                        HashMap(playlistHeaders).apply {
                            val existingKey = keys.firstOrNull { it.equals("Cookie", ignoreCase = true) }
                            if (existingKey != null) remove(existingKey)
                            this["Cookie"] = mergedCookies
                        }
                    } else {
                        playlistHeaders
                    }
                    FetchedPlaylist(entry, effectiveHeaders, finalUrl)
                } else {
                    null
                }
            }
        }.getOrNull()
    }

    private fun preResolveCdnHosts(segments: List<String>) {
        val uniqueHosts = LinkedHashSet<String>(4)
        for (i in 0 until minOf(segments.size, 12)) {
            val host = extractHostFast(segments[i])
            if (!host.isNullOrBlank()) uniqueHosts.add(host)
        }
        if (uniqueHosts.isEmpty()) return
        try {
            prefetchExecutor.execute(PrioritizedTask(priority = 55, seq = taskSeq.incrementAndGet()) {
                for (h in uniqueHosts) {
                    runCatching { InetAddress.getAllByName(h) }
                }
            })
        } catch (_: Exception) {
            // Best effort
        }
    }

    /**
     * Registers a parsed media playlist so subsequent segment requests know exact segment order
     * for lookahead prefetching and cancel-on-seek. Pre-resolves CDN shard DNS and optionally
     * pre-fetches initial segments immediately.
     */
    fun registerMediaPlaylist(
        playlistUrl: String,
        playlistText: String,
        requestHeaders: Map<String, String>,
        warmFirstSegment: Boolean = true,
        variantHeight: Int? = null
    ): Int {
        val segments = FeHlsPure.parseMediaPlaylistSegments(playlistText, playlistUrl)
        if (segments.isEmpty()) return 0

        val cdnHeaders = sanitizeHeadersForCdn(requestHeaders)
        val urlToIdx = HashMap<String, Int>(segments.size * 2)
        for (i in segments.indices) {
            urlToIdx[segments[i]] = i
        }
        val index = PlaylistIndex(playlistUrl, segments, urlToIdx, cdnHeaders, variantHeight)
        synchronized(playlistIndices) {
            playlistIndices[playlistUrl] = index
        }
        feLogD(TAG) { "registerMediaPlaylist: indexed ${segments.size} segments for $playlistUrl" }
        preResolveCdnHosts(segments)

        if (warmFirstSegment && MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.CRITICAL) {
            // If another episode is actively streaming (e.g. 80%/85% next-episode preload), politely
            // warm only seg0 at lower priority so the playing episode keeps full lookahead priority.
            val otherEpisodeActive = activePlaylistKey != null && activePlaylistKey != playlistUrl &&
                (isActivelyStreaming() || hasActiveReaders())
            val warmCount = if (otherEpisodeActive) {
                minOf(segments.size, 1)
            } else {
                minOf(segments.size, minOf(2, profile.prefetchDefault))
            }
            val basePriority = if (otherEpisodeActive) 35 else 15
            for (i in 0 until warmCount) {
                val segUrl = segments[i]
                if (!FeHlsPure.isNonprofitCdnUrl(segUrl)) continue
                val cKey = segCacheKey(playlistUrl, segUrl)
                if (!segmentCache.contains(cKey) && !inflight.containsKey(cKey)) {
                    startSegmentDownloadIfAbsent(
                        playlistKey = playlistUrl,
                        segUrl = segUrl,
                        segIndex = i,
                        cacheKey = cKey,
                        headers = cdnHeaders,
                        priority = basePriority + i,
                        isPrefetch = true,
                        isWarmUpPrefetch = true
                    )
                }
            }
        }
        return segments.size
    }

    /**
     * Pre-warms a playlist asynchronously right after `loadSingleStream()` preflight:
     * - Media playlist -> indexes segments and starts prefetching initial segments.
     * - Master playlist -> fetches & caches ALL variant media playlists on dedicated [playlistExecutor]
     *   (0ms quality switch, never starved behind segment downloads!), and warms initial segments
     *   of the highest-bandwidth variant when HY is not actively streaming.
     */
    fun warmUpFromPlaylist(
        playlistUrl: String,
        playlistText: String,
        playlistHeaders: Map<String, String>,
        warmSegments: Boolean = true,
        finalUrl: String = playlistUrl,
        fromPlayerRequest: Boolean = false
    ) {
        val headersSnapshot = HashMap(playlistHeaders)
        val effectiveBase = finalUrl.ifBlank { playlistUrl }
        val normalizedText = if (effectiveBase != playlistUrl) {
            FeHlsPure.rewritePlaylistRelativeUris(playlistText, effectiveBase)
        } else {
            playlistText
        }
        val now = System.currentTimeMillis()
        val headerCookie = playlistHeaders.entries
            .firstOrNull { it.key.equals("Cookie", ignoreCase = true) }?.value
            ?.takeIf { it.isNotBlank() }

        // Preserve existing fresh CachedPlaylist's atMs (never artificially extend signed-URL TTL)
        // and mergedCookies (never wipe cookies captured by fetchPlaylistSingleFlightBody).
        fun ensurePlaylistCached(keyUrl: String) {
            if (normalizedText.length > MAX_PLAYLIST_BYTES) return
            synchronized(playlistCache) {
                val existing = playlistCache[keyUrl]
                val isFresh = existing != null && (now - existing.atMs) < playlistTtlFor(existing.text)
                if (isFresh && existing.text == normalizedText) {
                    val preservedCookies = existing.mergedCookies ?: headerCookie
                    if (preservedCookies != existing.mergedCookies || existing.finalUrl != effectiveBase) {
                        playlistCache[keyUrl] = existing.copy(
                            finalUrl = effectiveBase,
                            mergedCookies = preservedCookies
                        )
                    }
                } else {
                    playlistCache[keyUrl] = CachedPlaylist(
                        atMs = now,
                        text = normalizedText,
                        contentType = existing?.contentType ?: "application/vnd.apple.mpegurl",
                        finalUrl = effectiveBase,
                        mergedCookies = headerCookie ?: existing?.mergedCookies
                    )
                }
            }
        }
        ensurePlaylistCached(playlistUrl)
        if (effectiveBase != playlistUrl) {
            ensurePlaylistCached(effectiveBase)
        }

        // Cross-engine politeness: if HY is actively streaming, still warm tiny .m3u8 + DNS
        // but skip downloading multi-MB .ts segments so HY keeps 100% Wi-Fi bandwidth & RAM.
        // Exception: when called directly from ExoPlayer's active FE request (fromPlayerRequest=true),
        // mark FE active immediately so switching HY -> FE warms seg0 with zero 25s lockout.
        if (fromPlayerRequest) {
            lastActiveAtMs = now
        }
        val hyDominant = !fromPlayerRequest &&
            HydraxInterceptor.isActivelyStreaming(now) &&
            HydraxInterceptor.lastActiveAtMs > lastActiveAtMs
        val effectiveWarmSegs = warmSegments && !hyDominant

        val directSegments = registerMediaPlaylist(
            effectiveBase, normalizedText, headersSnapshot, warmFirstSegment = effectiveWarmSegs
        )
        if (directSegments > 0) return

        val variants = FeHlsPure.parseMasterPlaylistVariantInfos(normalizedText, effectiveBase)
        if (variants.isEmpty()) return
        val preferredHeight = if (isActivelyStreaming(now)) lastActiveVariantHeight else null
        val warmTargetIdx = preferredHeight?.let { h ->
            variants.indexOfFirst { it.height == h }.takeIf { it >= 0 }
        } ?: 0
        variants.take(6).forEachIndexed { idx, variant ->
            val variantUrl = variant.url
            val isPrimaryVariant = (idx == warmTargetIdx)
            val wantWarm = effectiveWarmSegs && isPrimaryVariant
            // Skip duplicate HTTP fetch if variant media playlist is already fresh in RAM cache.
            val cachedVariant = getFreshCachedPlaylist(variantUrl, now)
            if (cachedVariant != null) {
                registerMediaPlaylist(
                    cachedVariant.finalUrl, cachedVariant.text, headersSnapshot,
                    warmFirstSegment = wantWarm,
                    variantHeight = variant.height
                )
                return@forEachIndexed
            }
            val holder = InflightPlaylist(warmSegments = AtomicBoolean(wantWarm))
            val prevInflight = playlistInflight.putIfAbsent(variantUrl, holder)
            if (prevInflight != null) {
                if (wantWarm) prevInflight.warmSegments.set(true)
                return@forEachIndexed
            }
            try {
                playlistExecutor.execute {
                    try {
                        val fetched = fetchPlaylistSingleFlightBody(variantUrl, headersSnapshot)
                        if (fetched != null) {
                            holder.result = fetched.entry
                            holder.latch.countDown()
                            registerMediaPlaylist(
                                fetched.finalUrl, fetched.entry.text, fetched.headers,
                                warmFirstSegment = holder.warmSegments.get(),
                                variantHeight = variant.height
                            )
                        }
                    } finally {
                        holder.latch.countDown()
                        playlistInflight.remove(variantUrl, holder)
                    }
                }
            } catch (_: Exception) {
                holder.latch.countDown()
                playlistInflight.remove(variantUrl, holder)
            }
        }
    }

    // ===================== Segment Serve & Lookahead Prefetch =====================

    /**
     * Attempts to serve a `nonprofit*.asia` HLS segment from RAM cache, an in-flight prefetch,
     * or a progressive urgent download with parallel lookahead prefetching.
     * Supports both full GETs (Android TV) and `Range` requests from `CacheDataSource` (phones)
     * in clean stripped MPEG-TS byte space so PNG-wrapper offsets never shift on partial reads.
     * Returns `null` to signal clean pass-through fallback (e.g. oversized >cap segment, chunked
     * unknown length, or non-TS/Cloudflare response).
     */
    fun serveSegmentOrNull(request: Request): Response? {
        if (!request.method.equals("GET", ignoreCase = true)) return null

        val segUrl = request.url.toString()
        if (!FeHlsPure.isNonprofitCdnUrl(segUrl)) return null
        val rangeHeader = request.header("Range")

        // Mutually evict Hydrax cache when FE playback is active (zero-lock fast path when already empty).
        lastActiveAtMs = System.currentTimeMillis()
        HydraxInterceptor.clearCacheIfNonEmpty()

        val match = findPlaylistMatch(segUrl)
        val playlistKey = match?.first?.key ?: "unindexed"
        val segIndex = match?.second ?: -1
        val playlist = match?.first
        val cacheKey = segCacheKey(playlistKey, segUrl)
        val ahead = adaptivePrefetch.currentAhead()
        var isSequentialStep = false

        if (playlist != null && segIndex >= 0) {
            if (playlist.height != null) {
                lastActiveVariantHeight = playlist.height
            }
            val prevPlaylist = activePlaylistKey
            val prevIdx = activeSegIndex
            activePlaylistKey = playlistKey
            activeSegIndex = segIndex
            isSequentialStep = (prevPlaylist == playlistKey && prevIdx >= 0 && (segIndex == prevIdx || segIndex == prevIdx + 1))
            if ((prevPlaylist == null && segIndex > 1) ||
                (prevPlaylist != null && (prevPlaylist != playlistKey || segIndex != prevIdx))
            ) {
                if (prevPlaylist == null || prevPlaylist != playlistKey || kotlin.math.abs(segIndex - prevIdx) > 1) {
                    cancelStaleDownloads(playlistKey, segIndex, ahead)
                    if (prevPlaylist != null && prevPlaylist != playlistKey) {
                        segmentCache.evictNotMatchingPrefix("$playlistKey|")
                    }
                } else {
                    cancelBehindPlayback(playlist, segIndex)
                }
            }
        }

        val cdnHeaders = extractCleanedCdnHeaders(request)

        // 1. Instant RAM cache hit (0ms seek / already-prefetched segment / CacheDataSource range slice).
        val cachedSlice = segmentCache.getRetained(cacheKey)
        if (cachedSlice != null) {
            FeStreamHealth.fastPathHits.incrementAndGet()
            FeStreamHealth.nonprofitSegments.incrementAndGet()
            FeStreamHealth.offsetVerifyOk.incrementAndGet()
            if (playlist != null && segIndex >= 0) {
                schedulePrefetch(playlist, segIndex, ahead, cdnHeaders)
            }
            feLogD(TAG) { "serveSegment: RAM CACHE HIT idx=$segIndex (${cachedSlice.length}B, range=$rangeHeader) url=$segUrl" }
            return buildCachedSliceResponse(request, cachedSlice, MEDIA_TYPE_TS, rangeHeader, playlist, segIndex, cdnHeaders)
        }

        // 2. Join in-flight prefetch or start urgent download (attaches reader atomically before dispatch).
        val seg = startSegmentDownloadIfAbsent(
            playlistKey = playlistKey,
            segUrl = segUrl,
            segIndex = segIndex,
            cacheKey = cacheKey,
            headers = cdnHeaders,
            priority = 0,
            isPrefetch = false,
            attachReader = true
        )

        // Seek-first exclusive bandwidth gating: on sequential playback launch lookahead immediately;
        // on an uncached seek jump, give the urgent seek segment 100% bandwidth until midpoint/completion!
        if (playlist != null && segIndex >= 0 && isSequentialStep) {
            schedulePrefetch(playlist, segIndex, ahead, cdnHeaders)
        }

        val headerState = try {
            seg.awaitHeader(HEADER_WAIT_TIMEOUT_MS)
        } catch (e: InterruptedIOException) {
            seg.detachReader()
            throw e
        }

        if (headerState != FeProgressiveSegment.HeaderState.READY) {
            seg.detachReader()
            feLogD(TAG) { "serveSegment: fallback to direct chain ($headerState) idx=$segIndex url=$segUrl" }
            return null
        }

        val cleanLen = seg.expectedLen
        val mediaType = seg.contentType ?: MEDIA_TYPE_TS
        val (start, endInclusive) = if (rangeHeader != null) {
            HydraxPure.parseRange(rangeHeader, cleanLen.toLong())
        } else {
            0L to (cleanLen - 1L)
        }
        if (start > endInclusive || start < 0L || endInclusive >= cleanLen.toLong()) {
            seg.detachReader()
            return rangeNotSatisfiableResponse(request, cleanLen.toLong())
        }

        val sliceLen = endInclusive - start + 1L
        val source = FeSegmentSource(
            seg = seg,
            startPos = start.toInt(),
            endInclusive = endInclusive.toInt(),
            onMidpoint = if (playlist != null && segIndex >= 0) {
                { unleashDeferredLookahead(playlist, segIndex, cdnHeaders) }
            } else null,
            onNearBoundary = if (playlist != null && segIndex >= 0) {
                { boostNextSegmentAtBoundary(playlist, segIndex, cdnHeaders) }
            } else null,
            onDetachUnused = {
                if (!seg.isComplete && !seg.isWarmUpPrefetch && seg.activeReaderCount == 0 &&
                    isStalePrefetch(playlistKey, segIndex)
                ) {
                    if (seg.cancelIfUnused()) {
                        inflight.remove(cacheKey, seg)
                    }
                }
            }
        )
        val buffered = source.buffer()
        val body = object : ResponseBody() {
            override fun contentType() = mediaType
            override fun contentLength() = sliceLen
            override fun source() = buffered
        }

        val builder = Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .header("Accept-Ranges", "bytes")
            .header("Content-Type", mediaType.toString())
            .header("Content-Length", sliceLen.toString())
            .body(body)
        return if (rangeHeader != null) {
            builder.code(206).message("Partial Content")
                .header("Content-Range", "bytes $start-$endInclusive/$cleanLen")
                .build()
        } else {
            builder.code(200).message("OK").build()
        }
    }

    private fun buildCachedSliceResponse(
        request: Request,
        slice: FePooledSlice,
        mediaType: MediaType?,
        rangeHeader: String?,
        playlist: PlaylistIndex?,
        segIndex: Int,
        cdnHeaders: Map<String, String>
    ): Response {
        val total = slice.length.toLong()
        val (start, endInclusive) = if (rangeHeader != null) {
            HydraxPure.parseRange(rangeHeader, total)
        } else {
            0L to (total - 1L)
        }
        if (start > endInclusive || start < 0L || endInclusive >= total) {
            slice.release()
            return rangeNotSatisfiableResponse(request, total)
        }
        val sliceLen = endInclusive - start + 1L
        val completed = FeProgressiveSegment.completedRetained(slice, mediaType)
        val source = FeSegmentSource(
            seg = completed,
            startPos = start.toInt(),
            endInclusive = endInclusive.toInt(),
            onNearBoundary = if (playlist != null && segIndex >= 0) {
                { boostNextSegmentAtBoundary(playlist, segIndex, cdnHeaders) }
            } else null
        )
        val buffered = source.buffer()
        val sliceBody = object : ResponseBody() {
            override fun contentType() = mediaType
            override fun contentLength() = sliceLen
            override fun source() = buffered
        }
        val builder = Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .header("Accept-Ranges", "bytes")
            .header("Content-Type", (mediaType ?: MEDIA_TYPE_TS).toString())
            .header("Content-Length", sliceLen.toString())
            .body(sliceBody)
        return if (rangeHeader != null) {
            builder.code(206).message("Partial Content")
                .header("Content-Range", "bytes $start-$endInclusive/$total")
                .build()
        } else {
            builder.code(200).message("OK").build()
        }
    }

    private fun rangeNotSatisfiableResponse(request: Request, totalLen: Long): Response =
        Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .code(416)
            .message("Range Not Satisfiable")
            .header("Content-Range", "bytes */$totalLen")
            .header("Content-Length", "0")
            .body("".toResponseBody(null))
            .build()

    private fun segCacheKey(playlistKey: String, segUrl: String): String = "$playlistKey|$segUrl"

    private fun findPlaylistMatch(segUrl: String): Pair<PlaylistIndex, Int>? {
        synchronized(playlistIndices) {
            val active = activePlaylistKey?.let { playlistIndices[it] }
            if (active != null) {
                active.urlToIndex[segUrl]?.let { return active to it }
            }
            // Iterate newest-used playlists first so recently loaded episodes/qualities take precedence.
            val snapshot = ArrayList(playlistIndices.values)
            for (i in snapshot.lastIndex downTo 0) {
                val idx = snapshot[i]
                if (idx === active) continue
                idx.urlToIndex[segUrl]?.let { return idx to it }
            }
            return null
        }
    }

    private fun cancelStaleDownloads(newPlaylistKey: String, newIdx: Int, ahead: Int) {
        val activePlaylist = synchronized(playlistIndices) { playlistIndices[newPlaylistKey] }
        val prefix = "$newPlaylistKey|"
        for ((k, seg) in inflight) {
            // Never cancel a segment actively being read by ExoPlayer.
            // Protect cross-episode next-ep warm-ups (!samePlaylist), but DO cancel stale
            // same-playlist seg0/seg1 warm-ups when the user resumes mid-episode or seeks away!
            if (seg.activeReaderCount > 0) continue
            val samePlaylist = k.startsWith(prefix)
            if (!samePlaylist && seg.isWarmUpPrefetch) continue
            val isStale = if (!samePlaylist || activePlaylist == null) {
                true
            } else {
                val url = k.substring(prefix.length)
                val segIdx = activePlaylist.urlToIndex[url]
                segIdx == null || segIdx < newIdx || segIdx > newIdx + ahead + 1
            }
            if (isStale && seg.cancelIfUnused()) {
                inflight.remove(k, seg)
            }
        }
    }

    /** Cancels 0-reader in-flight segments strictly behind playback that are not nearly finished (<70%). */
    private fun cancelBehindPlayback(playlist: PlaylistIndex, newIdx: Int) {
        val prefix = "${playlist.key}|"
        for ((k, seg) in inflight) {
            // Same-playlist warm-up segments MUST be cancellable once playback moves past them.
            if (seg.activeReaderCount > 0 || !k.startsWith(prefix)) continue
            val url = k.substring(prefix.length)
            val segIdx = playlist.urlToIndex[url] ?: continue
            if (segIdx < newIdx) {
                val nearlyDone = seg.expectedLen > 0 && seg.availableBytes >= (seg.expectedLen * 7) / 10
                if (!nearlyDone && seg.cancelIfUnused()) {
                    inflight.remove(k, seg)
                }
            }
        }
    }

    private fun unleashDeferredLookahead(playlist: PlaylistIndex, segIndex: Int, cdnHeaders: Map<String, String>) {
        if (activePlaylistKey != playlist.key || activeSegIndex != segIndex) return
        val ahead = adaptivePrefetch.currentAhead()
        if (ahead > 0) {
            schedulePrefetch(playlist, segIndex, ahead, cdnHeaders)
        }
    }

    private fun promoteAndDispatchOrRescue(
        playlistKey: String,
        segUrl: String,
        segIndex: Int,
        cacheKey: String,
        headers: Map<String, String>,
        seg: FeProgressiveSegment
    ) {
        if (!seg.isStarted && seg.tryClaimStart()) {
            val act = seg.queuedAction
            seg.queuedAction = null
            if (act != null) {
                try {
                    urgentExecutor.execute(act)
                } catch (_: Exception) {
                    inflight.remove(cacheKey, seg)
                    seg.markFailed()
                    seg.finishLoader()
                }
            } else {
                inflight.remove(cacheKey, seg)
                seg.markFailed()
                seg.finishLoader()
            }
            return
        }
        if (seg.availableBytes == 0 && !seg.isComplete && !seg.isFailed) {
            schedulePromotedRescueHedge(playlistKey, segUrl, segIndex, cacheKey, headers, seg)
        }
    }

    private fun boostNextSegmentAtBoundary(playlist: PlaylistIndex, segIndex: Int, cdnHeaders: Map<String, String>) {
        val nextIdx = segIndex + 1
        if (nextIdx >= playlist.segments.size) return
        val nextUrl = playlist.segments[nextIdx]
        if (!FeHlsPure.isNonprofitCdnUrl(nextUrl)) return
        val nextKey = segCacheKey(playlist.key, nextUrl)
        if (segmentCache.contains(nextKey)) return
        val existing = inflight[nextKey]
        if (existing != null && !existing.isFailed) {
            if (existing.promoteToUrgent()) {
                promoteAndDispatchOrRescue(playlist.key, nextUrl, nextIdx, nextKey, cdnHeaders.ifEmpty { playlist.headers }, existing)
            }
            return
        }
        startSegmentDownloadIfAbsent(
            playlistKey = playlist.key,
            segUrl = nextUrl,
            segIndex = nextIdx,
            cacheKey = nextKey,
            headers = cdnHeaders.ifEmpty { playlist.headers },
            priority = 3,
            isPrefetch = true,
            useUrgentPool = true
        )
    }

    private fun schedulePrefetch(
        playlist: PlaylistIndex,
        currentIdx: Int,
        ahead: Int,
        cdnHeaders: Map<String, String>
    ) {
        val effectiveAhead = when (MemoryPressureGuard.currentLevel()) {
            MemoryPressureGuard.PressureLevel.NORMAL -> ahead
            MemoryPressureGuard.PressureLevel.ELEVATED -> {
                feBufferPool.clear()
                minOf(ahead, profile.prefetchMin)
            }
            MemoryPressureGuard.PressureLevel.CRITICAL -> {
                feBufferPool.clear()
                val trimTarget = if (MemoryPressureGuard.isSevereNow()) {
                    effectiveCacheBytes / 4L
                } else {
                    effectiveCacheBytes / 2L
                }
                segmentCache.trimToMaxBytes(trimTarget)
                0
            }
        }
        if (effectiveAhead <= 0) return
        val total = playlist.segments.size
        for (offset in 1..effectiveAhead) {
            val targetIdx = currentIdx + offset
            if (targetIdx >= total) break
            val targetUrl = playlist.segments[targetIdx]
            if (!FeHlsPure.isNonprofitCdnUrl(targetUrl)) continue
            val k = segCacheKey(playlist.key, targetUrl)
            if (segmentCache.contains(k) || inflight.containsKey(k)) continue
            startSegmentDownloadIfAbsent(
                playlistKey = playlist.key,
                segUrl = targetUrl,
                segIndex = targetIdx,
                cacheKey = k,
                headers = cdnHeaders.ifEmpty { playlist.headers },
                priority = 10 + offset,
                isPrefetch = true
            )
        }
    }

    private fun isStalePrefetch(playlistKey: String, segIndex: Int): Boolean {
        val curPlaylist = activePlaylistKey ?: return false
        if (curPlaylist != playlistKey) return true
        val curIdx = activeSegIndex
        if (curIdx < 0 || segIndex < 0) return false
        return segIndex < curIdx || segIndex > curIdx + adaptivePrefetch.currentAhead() + 1
    }

    private fun startSegmentDownloadIfAbsent(
        playlistKey: String,
        segUrl: String,
        segIndex: Int,
        cacheKey: String,
        headers: Map<String, String>,
        priority: Int,
        isPrefetch: Boolean,
        attachReader: Boolean = false,
        useUrgentPool: Boolean = false,
        isWarmUpPrefetch: Boolean = false
    ): FeProgressiveSegment {
        hasActiveState = true
        while (true) {
            val existing = inflight[cacheKey]
            if (existing != null) {
                if (!existing.isFailed && (!attachReader || existing.attachReader())) {
                    if (!isPrefetch && existing.promoteToUrgent()) {
                        promoteAndDispatchOrRescue(playlistKey, segUrl, segIndex, cacheKey, headers, existing)
                    }
                    return existing
                }
                inflight.remove(cacheKey, existing)
                if (attachReader) {
                    segmentCache.getRetained(cacheKey)?.let {
                        return FeProgressiveSegment.completedRetained(it, MEDIA_TYPE_TS)
                    }
                }
            }
            val newSeg = FeProgressiveSegment(isPrefetch = isPrefetch, bufferPool = feBufferPool).apply {
                this.isWarmUpPrefetch = isWarmUpPrefetch
            }
            val runAction: () -> Unit = {
                try {
                    if (newSeg.isFailed || (newSeg.cancelled && newSeg.activeReaderCount <= 0)) {
                        newSeg.markFailed()
                    } else {
                        val cached = segmentCache.getRetained(cacheKey)
                        if (cached != null) {
                            newSeg.publishCompletedSlice(cached, MEDIA_TYPE_TS)
                        } else if (newSeg.activeReaderCount <= 0 && !newSeg.isWarmUpPrefetch &&
                            isPrefetch && !newSeg.isUrgent && isStalePrefetch(playlistKey, segIndex)
                        ) {
                            newSeg.markFailed()
                        } else {
                            downloadSegment(playlistKey, segUrl, segIndex, cacheKey, headers, newSeg)
                        }
                    }
                } finally {
                    if (!newSeg.isComplete && !newSeg.isPassThrough) {
                        newSeg.markFailed()
                    }
                    inflight.remove(cacheKey, newSeg)
                    newSeg.finishLoader()
                }
            }
            // Publish queuedAction BEFORE putIfAbsent so any concurrent urgent promotion can claim it immediately.
            newSeg.queuedAction = runAction
            if (attachReader) newSeg.attachReader()
            val prev = inflight.putIfAbsent(cacheKey, newSeg)
            if (prev != null) {
                newSeg.queuedAction = null
                if (attachReader) newSeg.detachReader()
                newSeg.finishLoader()
                if (!prev.isFailed && (!attachReader || prev.attachReader())) {
                    if (!isPrefetch && prev.promoteToUrgent()) {
                        promoteAndDispatchOrRescue(playlistKey, segUrl, segIndex, cacheKey, headers, prev)
                    }
                    return prev
                }
                inflight.remove(cacheKey, prev)
                continue
            }

            if (!isPrefetch || useUrgentPool) {
                if (newSeg.tryClaimStart()) {
                    newSeg.queuedAction = null
                    try {
                        urgentExecutor.execute(runAction)
                    } catch (_: Exception) {
                        inflight.remove(cacheKey, newSeg)
                        newSeg.markFailed()
                        newSeg.finishLoader()
                    }
                }
            } else {
                try {
                    prefetchExecutor.execute(PrioritizedTask(priority, taskSeq.incrementAndGet()) {
                        if (newSeg.tryClaimStart()) {
                            newSeg.queuedAction = null
                            runAction()
                        }
                    })
                } catch (_: Exception) {
                    if (newSeg.tryClaimStart()) {
                        newSeg.queuedAction = null
                        inflight.remove(cacheKey, newSeg)
                        newSeg.markFailed()
                        newSeg.finishLoader()
                    }
                }
            }
            return newSeg
        }
    }

    private enum class FeOutcome { OK, RETRYABLE, PASS_THROUGH, ABORTED_STALE, LOST_HEDGE }

    private fun triggerDeferredPrefetchForKey(playlistKey: String, segIndex: Int, headers: Map<String, String>) {
        if (segIndex < 0 || activePlaylistKey != playlistKey || activeSegIndex != segIndex) return
        val pl = synchronized(playlistIndices) { playlistIndices[playlistKey] } ?: return
        unleashDeferredLookahead(pl, segIndex, headers)
    }

    private fun downloadSegment(
        playlistKey: String,
        segUrl: String,
        segIndex: Int,
        cacheKey: String,
        headers: Map<String, String>,
        target: FeProgressiveSegment
    ) {
        val isAbandoned: () -> Boolean = {
            if (target.activeReaderCount > 0) {
                false
            } else {
                val curPlaylist = activePlaylistKey
                if (target.isWarmUpPrefetch && curPlaylist != null && curPlaylist != playlistKey) {
                    false // Protect next-episode warm-up while current episode plays.
                } else {
                    isStalePrefetch(playlistKey, segIndex)
                }
            }
        }
        val cdnHost = extractHostFast(segUrl).orEmpty()
        var startAttempt = 0
        // Urgent segments use speculative fresh-socket hedging to defeat zombie/stalled H2 sockets.
        if (!target.isPrefetch && target.availableBytes == 0) {
            when (tryFeUrgentHedged(playlistKey, segUrl, cdnHost, segIndex, cacheKey, headers, target, isAbandoned)) {
                FeHedgeResult.COMPLETED -> {
                    triggerDeferredPrefetchForKey(playlistKey, segIndex, headers)
                    return
                }
                FeHedgeResult.PASS_THROUGH -> {
                    target.markPassThrough()
                    return
                }
                FeHedgeResult.ABORTED -> {
                    target.markFailed()
                    return
                }
                FeHedgeResult.RETRYABLE -> {
                    // Advance to attempt 1 so we perform 1 clean fresh-socket retry on hedgeHttpClient
                    // without double-hedging or reusing the stalled primary httpClient pool.
                    startAttempt = 1
                    FeStreamHealth.transientRetries.incrementAndGet()
                }
            }
        }

        val maxAttempts = 2
        for (attempt in startAttempt until maxAttempts) {
            val staleNow = target.isFailed ||
                (target.cancelled && target.activeReaderCount <= 0) ||
                isAbandoned()
            if (staleNow) {
                target.markFailed()
                return
            }

            val rescue = if (attempt == 0 && target.availableBytes == 0) {
                FeProgressiveSegment.PromotedRescueState(AtomicBoolean(false)).also {
                    target.activeRescue = it
                }
            } else {
                null
            }
            if (rescue != null && !target.isPrefetch && target.availableBytes == 0) {
                schedulePromotedRescueHedge(playlistKey, segUrl, segIndex, cacheKey, headers, target)
            }

            // Use fresh-socket hedgeHttpClient on retry attempts so a throttled/zombie H2 socket is never reused.
            val activeClient = if (attempt > 0) hedgeHttpClient else httpClient
            val startNs = System.nanoTime()
            val ttfbRef = AtomicLong(-1L)
            val canRetry = (attempt + 1 < maxAttempts)
            val outcome = downloadOnce(
                client = activeClient,
                segUrl = segUrl,
                headers = headers,
                target = target,
                claimLock = rescue?.claimLock,
                isSecondary = false,
                cancelPeer = { target.secondaryCall?.cancel() },
                allowTrickleAbort = canRetry,
                ttfbOut = ttfbRef,
                onUrgentMidpoint = { triggerDeferredPrefetchForKey(playlistKey, segIndex, headers) },
                isAbandoned = isAbandoned
            )
            val elapsedMs = maxOf(1L, (System.nanoTime() - startNs) / 1_000_000L)
            rescue?.timerFuture?.cancel(false)
            if (rescue != null && target.activeRescue === rescue) {
                target.activeRescue = null
            }
            // Atomically close the rescue launch gate so a concurrent timer callback can NEVER
            // launch a rescue thread after we advance to attempt + 1 or exit finishLoader().
            val firedRescue = if (rescue != null && !rescue.fired.compareAndSet(false, true)) rescue else null

            if (outcome == FeOutcome.OK && target.markComplete()) {
                adaptivePrefetch.recordTransfer(target.expectedLen.toLong(), elapsedMs)
                if (cdnHost.isNotEmpty()) {
                    cdnHostHealth.recordSuccess(cdnHost, target.expectedLen.toLong(), elapsedMs, ttfbRef.get())
                }
                // Insert into pooled LRU cache BEFORE inflight.remove() to prevent duplicate fetches.
                target.retainSliceForCache()?.let {
                    segmentCache.putRetained(cacheKey, it)
                    hasActiveState = true
                }
                if (!target.isPrefetch) {
                    triggerDeferredPrefetchForKey(playlistKey, segIndex, headers)
                }
                return
            }

            // CRITICAL: Always await a launched rescue thread BEFORE marking PASS_THROUGH/FAILED or
            // returning to finishLoader(), otherwise primary returning 403/ABORTED kills the active
            // rescue writer and recycles the backing buffer while rescue is still writing into it!
            if (firedRescue != null) {
                try {
                    firedRescue.done.await()
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    target.markFailed()
                    return
                }
                val hOutcome = firedRescue.outcome.get() as? FeOutcome
                if (hOutcome == FeOutcome.OK && target.markComplete()) {
                    val hElapsed = firedRescue.elapsedMs.get().coerceAtLeast(1L)
                    adaptivePrefetch.recordTransfer(target.expectedLen.toLong(), hElapsed)
                    if (cdnHost.isNotEmpty()) {
                        cdnHostHealth.recordSuccess(cdnHost, target.expectedLen.toLong(), hElapsed, firedRescue.ttfbMs.get())
                    }
                    target.retainSliceForCache()?.let {
                        segmentCache.putRetained(cacheKey, it)
                        hasActiveState = true
                    }
                    triggerDeferredPrefetchForKey(playlistKey, segIndex, headers)
                    return
                }
                if (hOutcome == FeOutcome.PASS_THROUGH) {
                    target.markPassThrough()
                    return
                }
                if (hOutcome == FeOutcome.ABORTED_STALE) {
                    target.markFailed()
                    return
                }
            }

            when (outcome) {
                FeOutcome.OK -> {
                    // markComplete() returned false only because target was concurrently failed/cancelled; exit cleanly.
                    target.markFailed()
                    return
                }
                FeOutcome.PASS_THROUGH -> {
                    target.markPassThrough()
                    return
                }
                FeOutcome.ABORTED_STALE -> {
                    target.markFailed()
                    return
                }
                else -> {
                    if (target.isFailed) return
                    if (attempt < maxAttempts - 1) {
                        FeStreamHealth.transientRetries.incrementAndGet()
                        try {
                            Thread.sleep(100L)
                        } catch (_: InterruptedException) {
                            Thread.currentThread().interrupt()
                            target.markFailed()
                            return
                        }
                    }
                }
            }
        }
        target.markFailed()
    }

    /**
     * Schedules a fresh-socket rescue hedge for an in-flight FE prefetch promoted to urgent while
     * still at 0 bytes, sharing the primary attempt's `claimLock`.
     */
    private fun schedulePromotedRescueHedge(
        playlistKey: String,
        segUrl: String,
        segIndex: Int,
        cacheKey: String,
        headers: Map<String, String>,
        target: FeProgressiveSegment
    ) {
        val rescue = target.activeRescue ?: return
        if (rescue.fired.get() || rescue.claimLock.get() || target.availableBytes > 0 ||
            target.isComplete || target.isFailed || !rescue.armed.compareAndSet(false, true)
        ) {
            return
        }
        val cdnHost = extractHostFast(segUrl).orEmpty()
        val hedgeDelayMs = if (cdnHost.isNotEmpty()) cdnHostHealth.computeHedgeDelayMs(cdnHost) else 1_600L
        val isAbandoned: () -> Boolean = {
            if (target.activeReaderCount > 0) {
                false
            } else {
                val curPlaylist = activePlaylistKey
                if (target.isWarmUpPrefetch && curPlaylist != null && curPlaylist != playlistKey) {
                    false
                } else {
                    isStalePrefetch(playlistKey, segIndex)
                }
            }
        }

        val future = runCatching {
            hedgeScheduler.schedule({
                if (rescue.claimLock.get() || target.availableBytes > 0 || target.isFailed ||
                    target.isComplete || (target.cancelled && target.activeReaderCount <= 0) ||
                    target.activeRescue !== rescue
                ) {
                    return@schedule
                }
                if (!rescue.fired.compareAndSet(false, true)) return@schedule
                try {
                    urgentExecutor.execute {
                        val hStartNs = System.nanoTime()
                        val hTtfb = AtomicLong(-1L)
                        try {
                            val res = downloadOnce(
                                client = hedgeHttpClient,
                                segUrl = segUrl,
                                headers = headers,
                                target = target,
                                claimLock = rescue.claimLock,
                                isSecondary = true,
                                cancelPeer = { target.activeCall?.cancel() },
                                allowTrickleAbort = true,
                                ttfbOut = hTtfb,
                                onUrgentMidpoint = { triggerDeferredPrefetchForKey(playlistKey, segIndex, headers) },
                                isAbandoned = isAbandoned
                            )
                            rescue.elapsedMs.set(maxOf(1L, (System.nanoTime() - hStartNs) / 1_000_000L))
                            rescue.ttfbMs.set(hTtfb.get())
                            rescue.outcome.set(res)
                        } catch (_: Exception) {
                            rescue.outcome.set(FeOutcome.RETRYABLE)
                        } finally {
                            rescue.done.countDown()
                        }
                    }
                } catch (_: Exception) {
                    rescue.outcome.set(FeOutcome.RETRYABLE)
                    rescue.done.countDown()
                }
            }, hedgeDelayMs, TimeUnit.MILLISECONDS)
        }.getOrNull()
        rescue.timerFuture = future
    }

    private enum class FeHedgeResult { COMPLETED, PASS_THROUGH, ABORTED, RETRYABLE }

    private fun tryFeUrgentHedged(
        playlistKey: String,
        segUrl: String,
        cdnHost: String,
        segIndex: Int,
        cacheKey: String,
        headers: Map<String, String>,
        target: FeProgressiveSegment,
        isAbandoned: () -> Boolean
    ): FeHedgeResult {
        val hedgeDelayMs = if (cdnHost.isNotEmpty()) cdnHostHealth.computeHedgeDelayMs(cdnHost) else 1_600L
        val winnerClaimed = AtomicBoolean(false)
        val hedgeFired = AtomicBoolean(false)
        val hedgeDone = CountDownLatch(1)
        val hedgeOutcome = AtomicReference<FeOutcome?>(null)
        val hedgeElapsedRef = AtomicLong(0L)
        val hedgeTtfbRef = AtomicLong(-1L)

        val timerFuture = runCatching {
            hedgeScheduler.schedule({
                if (winnerClaimed.get() || target.availableBytes > 0 || target.isFailed ||
                    target.isComplete || (target.cancelled && target.activeReaderCount <= 0)
                ) {
                    return@schedule
                }
                if (!hedgeFired.compareAndSet(false, true)) return@schedule
                try {
                    urgentExecutor.execute {
                        val hStartNs = System.nanoTime()
                        val hTtfb = AtomicLong(-1L)
                        try {
                            val res = downloadOnce(
                                client = hedgeHttpClient,
                                segUrl = segUrl,
                                headers = headers,
                                target = target,
                                claimLock = winnerClaimed,
                                isSecondary = true,
                                cancelPeer = { target.activeCall?.cancel() },
                                allowTrickleAbort = true,
                                ttfbOut = hTtfb,
                                onUrgentMidpoint = { triggerDeferredPrefetchForKey(playlistKey, segIndex, headers) },
                                isAbandoned = isAbandoned
                            )
                            hedgeElapsedRef.set(maxOf(1L, (System.nanoTime() - hStartNs) / 1_000_000L))
                            hedgeTtfbRef.set(hTtfb.get())
                            hedgeOutcome.set(res)
                        } catch (_: Exception) {
                            hedgeOutcome.set(FeOutcome.RETRYABLE)
                        } finally {
                            hedgeDone.countDown()
                        }
                    }
                } catch (_: Exception) {
                    hedgeOutcome.set(FeOutcome.RETRYABLE)
                    hedgeDone.countDown()
                }
            }, hedgeDelayMs, TimeUnit.MILLISECONDS)
        }.getOrNull()

        val pStartNs = System.nanoTime()
        val pTtfbRef = AtomicLong(-1L)
        val pOutcome = downloadOnce(
            client = httpClient,
            segUrl = segUrl,
            headers = headers,
            target = target,
            claimLock = winnerClaimed,
            isSecondary = false,
            cancelPeer = { target.secondaryCall?.cancel() },
            allowTrickleAbort = true,
            ttfbOut = pTtfbRef,
            onUrgentMidpoint = { triggerDeferredPrefetchForKey(playlistKey, segIndex, headers) },
            isAbandoned = isAbandoned
        )
        val pElapsed = maxOf(1L, (System.nanoTime() - pStartNs) / 1_000_000L)
        timerFuture?.cancel(false)
        val hedgeWasFired = !hedgeFired.compareAndSet(false, true)

        if (pOutcome == FeOutcome.OK && target.markComplete()) {
            adaptivePrefetch.recordTransfer(target.expectedLen.toLong(), pElapsed)
            if (cdnHost.isNotEmpty()) {
                cdnHostHealth.recordSuccess(cdnHost, target.expectedLen.toLong(), pElapsed, pTtfbRef.get())
            }
            target.retainSliceForCache()?.let {
                segmentCache.putRetained(cacheKey, it)
                hasActiveState = true
            }
            return FeHedgeResult.COMPLETED
        }

        if (hedgeWasFired) {
            try {
                hedgeDone.await()
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return FeHedgeResult.ABORTED
            }
            val hOutcome = hedgeOutcome.get()
            if (hOutcome == FeOutcome.OK && target.markComplete()) {
                val hElapsed = hedgeElapsedRef.get().coerceAtLeast(1L)
                adaptivePrefetch.recordTransfer(target.expectedLen.toLong(), hElapsed)
                if (cdnHost.isNotEmpty()) {
                    cdnHostHealth.recordSuccess(cdnHost, target.expectedLen.toLong(), hElapsed, hedgeTtfbRef.get())
                }
                target.retainSliceForCache()?.let {
                    segmentCache.putRetained(cacheKey, it)
                    hasActiveState = true
                }
                return FeHedgeResult.COMPLETED
            }
            if (pOutcome == FeOutcome.PASS_THROUGH || hOutcome == FeOutcome.PASS_THROUGH) {
                return FeHedgeResult.PASS_THROUGH
            }
            if (pOutcome == FeOutcome.ABORTED_STALE || hOutcome == FeOutcome.ABORTED_STALE ||
                (target.cancelled && target.activeReaderCount <= 0)
            ) {
                return FeHedgeResult.ABORTED
            }
            return FeHedgeResult.RETRYABLE
        }

        return when (pOutcome) {
            FeOutcome.OK -> FeHedgeResult.ABORTED // markComplete() returned false only due to concurrent cancel/fail
            FeOutcome.PASS_THROUGH -> FeHedgeResult.PASS_THROUGH
            FeOutcome.ABORTED_STALE -> FeHedgeResult.ABORTED
            else -> FeHedgeResult.RETRYABLE
        }
    }

    private fun downloadOnce(
        client: OkHttpClient,
        segUrl: String,
        headers: Map<String, String>,
        target: FeProgressiveSegment,
        claimLock: AtomicBoolean? = null,
        isSecondary: Boolean = false,
        cancelPeer: (() -> Unit)? = null,
        allowTrickleAbort: Boolean = false,
        ttfbOut: AtomicLong? = null,
        onUrgentMidpoint: (() -> Unit)? = null,
        isAbandoned: (() -> Boolean)? = null
    ): FeOutcome {
        var wonClaim = (claimLock == null)
        return try {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("Accept-Encoding", "identity")
                .header("Sec-Fetch-Dest", "video")
                .header("Sec-Fetch-Mode", "no-cors")
                .header("Sec-Fetch-Site", "cross-site")
            headers.forEach { (k, v) ->
                if (!k.equals("authority", ignoreCase = true) &&
                    !k.equals("Origin", ignoreCase = true) &&
                    !k.equals("Accept-Encoding", ignoreCase = true)
                ) {
                    reqBuilder.header(k, v)
                }
            }
            val req = reqBuilder.build()
            val cdnHost = req.url.host
            val call = client.newCall(req)
            if (isSecondary) target.secondaryCall = call else target.activeCall = call
            if (target.isFailed || (target.cancelled && target.activeReaderCount <= 0) || isAbandoned?.invoke() == true) {
                return FeOutcome.ABORTED_STALE
            }
            if (claimLock != null && claimLock.get()) {
                return FeOutcome.LOST_HEDGE
            }
            try {
                val proceedStartNs = System.nanoTime()
                call.execute().use { resp ->
                    val proceedMs = maxOf(1L, (System.nanoTime() - proceedStartNs) / 1_000_000L)
                    if (!resp.isSuccessful) {
                        return if (isTransientHttpCode(resp.code)) FeOutcome.RETRYABLE else FeOutcome.PASS_THROUGH
                    }
                    ttfbOut?.compareAndSet(-1L, proceedMs)
                    FeStreamHealth.recordCdnProceed(cdnHost, proceedMs)
                    val body = resp.body
                    val originalLen = body.contentLength()
                    val source = body.source()

                    // Detect PNG-wrapper offset using O(1) zero-alloc fast path + 64 KiB scan fallback.
                    val learnedOffset = FeStreamHealth.lastGoodOffsetByHost[cdnHost]
                    val expectedOffset = learnedOffset ?: FeStreamHealth.EXPECTED_TS_OFFSET
                    var offset = -1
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
                            FeStreamHealth.fastPathHits.incrementAndGet()
                        } else if (expectedOffset > 0 && hasPngMagic(pBuf)) {
                            val needed = expectedOffset.toLong() + TS_PACKET_SIZE * 2L + 1L
                            if (peeked.request(needed) &&
                                pBuf[expectedOffset.toLong()] == 0x47.toByte() &&
                                pBuf[expectedOffset.toLong() + TS_PACKET_SIZE] == 0x47.toByte() &&
                                pBuf[expectedOffset.toLong() + TS_PACKET_SIZE * 2L] == 0x47.toByte()
                            ) {
                                offset = expectedOffset
                                FeStreamHealth.fastPathHits.incrementAndGet()
                            } else if (originalLen > expectedOffset.toLong() &&
                                originalLen < needed &&
                                peeked.request(originalLen) &&
                                FeHlsPure.hasValidShortPngWrappedTsBuffer(
                                    pBuf, expectedOffset, originalLen, isKnownHostOffset = (learnedOffset != null)
                                )
                            ) {
                                // Short trailing 1- or 2-packet TS segment at end of episode (< 564B payload).
                                offset = expectedOffset
                                FeStreamHealth.fastPathHits.incrementAndGet()
                            }
                        }

                        if (offset < 0) {
                            FeStreamHealth.fullScanHits.incrementAndGet()
                            peeked.request(TS_SYNC_PEEK_BYTES)
                            val availToCopy = minOf(pBuf.size, TS_SYNC_PEEK_BYTES)
                            val arr = pBuf.readByteArray(availToCopy)
                            offset = findMpegTsOffset(arr)
                            val effectiveTotal = if (originalLen > 0L) originalLen else arr.size.toLong()
                            if (offset < 0 && effectiveTotal in 200L until TS_SYNC_PEEK_BYTES) {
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

                    if (offset < 0) {
                        return FeOutcome.PASS_THROUGH
                    }
                    FeStreamHealth.nonprofitSegments.incrementAndGet()
                    if (offset > 0) {
                        FeStreamHealth.offsetFoundFirstPeek.incrementAndGet()
                        FeStreamHealth.recordOffset(offset)
                        source.skip(offset.toLong())
                        val verifyByte: Byte? = if (source.buffer.size >= 1L) {
                            source.buffer[0L]
                        } else if (source.request(1L)) {
                            source.buffer[0L]
                        } else {
                            null
                        }
                        if (verifyByte != 0x47.toByte()) {
                            FeStreamHealth.offsetVerifyFailed.incrementAndGet()
                            FeStreamHealth.lastGoodOffsetByHost.remove(cdnHost)
                            return FeOutcome.PASS_THROUGH
                        }
                        FeStreamHealth.offsetVerifyOk.incrementAndGet()
                    } else {
                        FeStreamHealth.offsetZero.incrementAndGet()
                    }

                    val cleanLenLong = if (originalLen > offset) originalLen - offset else -1L
                    if (cleanLenLong <= 0L || cleanLenLong > profile.maxCacheableSegBytes.toLong()) {
                        // Unknown length or giant segment (> RAM cap): stream pass-through with 0 cached bytes.
                        return FeOutcome.PASS_THROUGH
                    }
                    val cleanLen = cleanLenLong.toInt()
                    val existingExp = target.expectedLen
                    if (existingExp > 0 && existingExp != cleanLen) {
                        return FeOutcome.PASS_THROUGH
                    }

                    // Claim single-writer ownership only AFTER PNG-stripped TS sync & length are verified.
                    if (claimLock != null) {
                        if (!claimLock.compareAndSet(false, true)) {
                            return FeOutcome.LOST_HEDGE
                        }
                        wonClaim = true
                        cancelPeer?.invoke()
                    }

                    // Pre-allocation memory guard under CRITICAL heap pressure.
                    if (!target.isBufferAllocated && MemoryPressureGuard.currentLevel() == MemoryPressureGuard.PressureLevel.CRITICAL) {
                        feBufferPool.clear()
                        val trimTarget = if (MemoryPressureGuard.isSevereNow()) {
                            effectiveCacheBytes / 4L
                        } else {
                            effectiveCacheBytes / 2L
                        }
                        segmentCache.trimToMaxBytes(trimTarget)
                    }

                    val targetData = target.initHeader(cleanLen, body.contentType() ?: MEDIA_TYPE_TS)
                        ?: return FeOutcome.PASS_THROUGH

                    val input = source.inputStream()
                    val streamStartNs = System.nanoTime()
                    var urgentWindowStartNs = if (!target.isPrefetch) streamStartNs else -1L
                    var urgentWindowStartBytes = 0L
                    var bytesReadThisAttempt = 0L
                    var totalRead = 0
                    var lastPublished = target.availableBytes
                    var scratchBuf: ByteArray? = null
                    var midpointTriggered = false
                    val midpointThreshold = cleanLen / 2

                    // Immediately flush any clean TS bytes already sitting in Okio's buffer from peek().
                    val preBuffered = minOf(source.buffer.size, cleanLen.toLong()).toInt()
                    if (preBuffered > 0 && lastPublished == 0) {
                        val n0 = input.read(targetData, 0, preBuffered)
                        if (n0 > 0) {
                            totalRead = n0
                            bytesReadThisAttempt = n0.toLong()
                            target.advancePublished(totalRead)
                            lastPublished = totalRead
                        }
                    }

                    while (true) {
                        if (target.isFailed || ((call.isCanceled() || target.cancelled) && target.activeReaderCount <= 0) ||
                            isAbandoned?.invoke() == true
                        ) {
                            call.cancel()
                            return FeOutcome.ABORTED_STALE
                        }
                        val avail = target.availableBytes
                        val isUrgentNow = !target.isPrefetch
                        if (isUrgentNow && urgentWindowStartNs < 0L) {
                            // Fresh 3.5s trickle window starting at promotion time so a prefetch that
                            // previously yielded bandwidth to foreground playback is never falsely killed.
                            urgentWindowStartNs = System.nanoTime()
                            urgentWindowStartBytes = bytesReadThisAttempt
                        }
                        if (totalRead >= avail) {
                            val isUrgentStart = isUrgentNow && totalRead < INITIAL_URGENT_THRESHOLD
                            val chunkCap = if (isUrgentStart) INITIAL_URGENT_CHUNK_BYTES else STREAM_READ_BUF_BYTES
                            val maxChunk = minOf(chunkCap, cleanLen - totalRead)
                            if (maxChunk <= 0) break
                            val n = input.read(targetData, totalRead, maxChunk)
                            if (n == -1) break
                            totalRead += n
                            bytesReadThisAttempt += n
                            // Lock-free Dekker advancePublished: 1 volatile store when no reader is parked,
                            // zero hidden holdback if a prefetch is promoted mid-chunk.
                            target.advancePublished(totalRead)
                            lastPublished = totalRead
                            if (!midpointTriggered && isUrgentNow && totalRead >= midpointThreshold) {
                                midpointTriggered = true
                                onUrgentMidpoint?.invoke()
                            }
                        } else {
                            // Retry overlap path: keep already-published prefix immutable.
                            val buf = scratchBuf ?: ByteArray(STREAM_READ_BUF_BYTES).also { scratchBuf = it }
                            val n = input.read(buf, 0, minOf(buf.size, avail - totalRead))
                            if (n == -1) break
                            totalRead += n
                            bytesReadThisAttempt += n
                        }
                        // Dynamic trickle-abort covering both urgent streaming and retry-overlap discard.
                        if (allowTrickleAbort && isUrgentNow && urgentWindowStartNs >= 0L) {
                            val elapsedMs = (System.nanoTime() - urgentWindowStartNs) / 1_000_000L
                            val urgentBytes = bytesReadThisAttempt - urgentWindowStartBytes
                            if (isTrickleStalled(elapsedMs, urgentBytes, totalRead, cleanLen)) {
                                feLogW(TAG) { "downloadOnce: bị bóp băng thông (<96 KB/s) url=$segUrl -> cắt chuyển socket mới" }
                                call.cancel()
                                return FeOutcome.RETRYABLE
                            }
                        }
                    }
                    if (totalRead > lastPublished) {
                        target.advancePublished(totalRead)
                    }

                    if (totalRead != cleanLen) {
                        feLogW(TAG) { "downloadOnce: truncated segment ($totalRead/$cleanLen) url=$segUrl" }
                        return FeOutcome.RETRYABLE
                    }
                    FeOutcome.OK
                }
            } finally {
                if (isSecondary) {
                    if (target.secondaryCall === call) target.secondaryCall = null
                } else {
                    if (target.activeCall === call) target.activeCall = null
                }
            }
        } catch (e: Exception) {
            if (claimLock != null && !wonClaim && claimLock.get()) {
                return FeOutcome.LOST_HEDGE
            }
            // Only treat IOException on a 0-reader prefetch as ABORTED_STALE when it was actually
            // cancelled or became stale — transient CDN timeouts/resets MUST retry on fresh socket!
            if (target.isFailed || (target.activeReaderCount <= 0 &&
                (target.cancelled || isAbandoned?.invoke() == true) && e is IOException)
            ) {
                return FeOutcome.ABORTED_STALE
            }
            feLogW(TAG) { "downloadOnce: error url=$segUrl -> ${e.message}" }
            FeOutcome.RETRYABLE
        }
    }

    private fun sanitizeHeadersForCdn(raw: Map<String, String>): Map<String, String> {
        val out = LinkedHashMap<String, String>(raw.size)
        for ((k, v) in raw) {
            if (k.equals("authority", ignoreCase = true) ||
                k.equals("Origin", ignoreCase = true) ||
                k.equals("Host", ignoreCase = true) ||
                k.equals("If-None-Match", ignoreCase = true) ||
                k.equals("If-Modified-Since", ignoreCase = true) ||
                k.equals("If-Range", ignoreCase = true)
            ) {
                continue
            }
            out[k] = v
        }
        return out
    }

    private fun extractCleanedCdnHeaders(request: Request): Map<String, String> {
        val out = LinkedHashMap<String, String>(8)
        for (i in 0 until request.headers.size) {
            val name = request.headers.name(i)
            if (name.equals("authority", ignoreCase = true) ||
                name.equals("Origin", ignoreCase = true) ||
                name.equals("Host", ignoreCase = true) ||
                name.equals("Range", ignoreCase = true) ||
                name.equals("Accept-Encoding", ignoreCase = true) ||
                name.equals("If-None-Match", ignoreCase = true) ||
                name.equals("If-Modified-Since", ignoreCase = true) ||
                name.equals("If-Range", ignoreCase = true)
            ) {
                continue
            }
            out[name] = request.headers.value(i)
        }
        return out
    }

    /** Zero-copy streaming [Source] over [FeProgressiveSegment] supporting Range slices, boundary promotion & idempotent detach. */
    internal class FeSegmentSource(
        private val seg: FeProgressiveSegment,
        startPos: Int,
        private val endInclusive: Int,
        private val onMidpoint: (() -> Unit)? = null,
        private val onNearBoundary: (() -> Unit)? = null,
        private val onDetachUnused: (() -> Unit)? = null
    ) : Source {
        private var pos = startPos
        private val closed = AtomicBoolean(false)
        private var midpointFired = false
        private var boundaryFired = false

        override fun read(sink: Buffer, byteCount: Long): Long {
            if (closed.get() || byteCount <= 0L) return -1L
            val total = seg.expectedLen
            val limitExclusive = minOf(endInclusive + 1, total)
            if (total <= 0 || pos >= limitExclusive) return -1L

            val avail = seg.awaitMoreThan(pos, SEGMENT_WAIT_TIMEOUT_MS)
            val readableEnd = minOf(avail, limitExclusive)
            if (readableEnd <= pos) {
                if (seg.isFailed) {
                    throw IOException("FE HLS segment download failed at $pos/$total")
                }
                throw IOException("FE HLS segment read timeout at $pos/$total")
            }

            val toWrite = minOf(byteCount, (readableEnd - pos).toLong()).toInt()
            if (toWrite <= 0) return -1L
            if (!seg.copyToSink(pos, toWrite, sink)) {
                if (closed.get()) return -1L
                throw IOException("FE HLS segment buffer unavailable at $pos/$total")
            }
            pos += toWrite

            if (!midpointFired && onMidpoint != null && pos.toLong() >= (total.toLong() * 55L) / 100L) {
                midpointFired = true
                onMidpoint.invoke()
            }
            if (!boundaryFired && onNearBoundary != null && pos.toLong() >= (total.toLong() * 3L) / 4L) {
                boundaryFired = true
                onNearBoundary.invoke()
            }
            return toWrite.toLong()
        }

        override fun timeout(): Timeout = Timeout.NONE

        override fun close() {
            if (closed.compareAndSet(false, true)) {
                seg.detachReader()
                onDetachUnused?.invoke()
            }
        }
    }
}
