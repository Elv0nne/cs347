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
import java.util.concurrent.Executors
import java.util.concurrent.PriorityBlockingQueue
import java.util.concurrent.ScheduledExecutorService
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
 * Pure-Kotlin HLS playlist parsing, URL resolution, and heap-scaled memory profile helpers
 * for FE (`pl.vlogphim.net` + `cdn*.nonprofitimgs.asia`) streams.
 * Kept Android-free so every edge case is verified via pure JVM unit tests.
 */
internal object FeHlsPure {

    private val NONPROFIT_CDN_REGEX = Regex(
        """nonprofit(?:imgs)?\.asia|cdn\d+\.nonprofit""",
        RegexOption.IGNORE_CASE
    )
    private val BANDWIDTH_REGEX = Regex("""BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)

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
    internal fun computeFeMemoryProfile(heapMb: Long, cpuCores: Int): FeMemoryProfile {
        val safeCores = maxOf(1, cpuCores)
        val midThreads = minOf(3, maxOf(2, safeCores / 2))
        val highThreads = minOf(4, maxOf(3, safeCores / 2))
        return when {
            heapMb <= 192L -> FeMemoryProfile(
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
            heapMb <= 288L -> FeMemoryProfile(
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
            heapMb <= 512L -> FeMemoryProfile(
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
}

/**
 * Progressive, variable-size HLS segment buffer with lazy allocation and reader ref-counting.
 * - Backing `ByteArray` is allocated only after HTTP 200 + PNG-wrapper offset + size validation pass.
 * - Readers stream bytes progressively (8 KiB initial chunks) while the download is still in flight.
 * - `activeReaders` enables immediate cancellation of abandoned urgent segments on rapid seeking.
 */
internal class FeProgressiveSegment private constructor(
    initialData: ByteArray?,
    initialExpectedLen: Int,
    initialPublished: Int,
    initialComplete: Boolean,
    initialContentType: MediaType?,
    @Volatile internal var isPrefetch: Boolean = false
) {
    internal enum class HeaderState { READY, PASS_THROUGH, FAILED, TIMEOUT }

    @Suppress("PLATFORM_CLASS_MAPPED_TO_KOTLIN")
    private val lock = Object()

    @Volatile private var _data: ByteArray? = initialData
    @Volatile private var _expectedLen: Int = initialExpectedLen
    @Volatile private var _contentType: MediaType? = initialContentType
    @Volatile private var publishedLen: Int = initialPublished
    @Volatile private var headerReady: Boolean = initialExpectedLen > 0
    @Volatile private var passThrough: Boolean = false
    @Volatile private var complete: Boolean = initialComplete
    @Volatile private var failed: Boolean = false

    @Volatile internal var isUrgent: Boolean = !isPrefetch
    @Volatile internal var cancelled: Boolean = false
    @Volatile internal var activeCall: Call? = null
    @Volatile internal var secondaryCall: Call? = null
    private val readers = AtomicInteger(0)
    private val waiters = AtomicInteger(0)

    constructor(isPrefetch: Boolean = false) :
        this(null, -1, 0, false, null, isPrefetch)

    companion object {
        fun completed(bytes: ByteArray, contentType: MediaType? = null): FeProgressiveSegment =
            FeProgressiveSegment(bytes, bytes.size, bytes.size, true, contentType, isPrefetch = false)
    }

    val expectedLen: Int get() = _expectedLen
    val contentType: MediaType? get() = _contentType
    val availableBytes: Int get() = publishedLen
    val isComplete: Boolean get() = complete
    val isFailed: Boolean get() = failed
    val isPassThrough: Boolean get() = passThrough
    val isBufferAllocated: Boolean get() = _data != null
    val activeReaderCount: Int get() = readers.get()

    internal val data: ByteArray
        get() = _data ?: throw IllegalStateException("FeProgressiveSegment buffer accessed before initHeader")

    fun attachReader() {
        readers.incrementAndGet()
    }

    fun detachReader() {
        readers.decrementAndGet()
    }

    fun promoteToUrgent() {
        cancelled = false
        isUrgent = true
        isPrefetch = false
    }

    /** Marks this segment cancelled and aborts any active primary/hedged HTTP calls (race-free). */
    fun cancel() {
        cancelled = true
        activeCall?.cancel()
        secondaryCall?.cancel()
    }

    /** Allocates the exact stripped MPEG-TS buffer and wakes any reader awaiting response headers. */
    fun initHeader(cleanLen: Int, mediaType: MediaType?): ByteArray? {
        if (cleanLen <= 0) return null
        synchronized(lock) {
            if (failed || passThrough) return null
            val existing = _data
            if (existing != null) return existing
            val allocated = ByteArray(cleanLen)
            _data = allocated
            _expectedLen = cleanLen
            _contentType = mediaType
            headerReady = true
            lock.notifyAll()
            return allocated
        }
    }

    /** Zero-copy handoff when an immutable stripped buffer is already present in LRU cache. */
    fun publishCompleted(existingBytes: ByteArray, mediaType: MediaType? = null): Boolean {
        if (existingBytes.isEmpty()) return false
        synchronized(lock) {
            if (failed || passThrough) return false
            if (complete) return true
            _data = existingBytes
            _expectedLen = existingBytes.size
            _contentType = mediaType
            publishedLen = existingBytes.size
            headerReady = true
            complete = true
            activeCall = null
            secondaryCall = null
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
        if (waiters.get() > 0) {
            synchronized(lock) {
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
            lock.notifyAll()
        }
    }

    fun markFailed() {
        synchronized(lock) {
            if (complete) return
            failed = true
            activeCall = null
            secondaryCall = null
            lock.notifyAll()
        }
    }

    fun awaitHeader(timeoutMs: Long): HeaderState {
        if (headerReady) return HeaderState.READY
        if (passThrough) return HeaderState.PASS_THROUGH
        if (failed) return HeaderState.FAILED
        val deadline = System.currentTimeMillis() + timeoutMs
        synchronized(lock) {
            while (!headerReady && !passThrough && !failed) {
                val remaining = deadline - System.currentTimeMillis()
                if (remaining <= 0L) return HeaderState.TIMEOUT
                try {
                    lock.wait(remaining)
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
        if (publishedLen > pos || complete || failed) return publishedLen
        val deadline = System.currentTimeMillis() + timeoutMs
        synchronized(lock) {
            waiters.incrementAndGet()
            try {
                while (publishedLen <= pos && !complete && !failed) {
                    val remaining = deadline - System.currentTimeMillis()
                    if (remaining <= 0L) break
                    try {
                        lock.wait(remaining)
                    } catch (_: InterruptedException) {
                        Thread.currentThread().interrupt()
                        throw InterruptedIOException("FE segment read wait interrupted")
                    }
                }
                return publishedLen
            } finally {
                waiters.decrementAndGet()
            }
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
    private const val MAX_PLAYLIST_CACHE = 16
    private const val MAX_PLAYLIST_INDEX = 8
    private const val MAX_PLAYLIST_BYTES = 512 * 1024
    private const val TS_PACKET_SIZE = 188
    private const val TS_SYNC_PEEK_BYTES = 65536L
    private const val INITIAL_URGENT_CHUNK_BYTES = 8 * 1024
    private const val INITIAL_URGENT_THRESHOLD = 64 * 1024
    private const val STREAM_READ_BUF_BYTES = 32 * 1024
    private const val HEADER_WAIT_TIMEOUT_MS = 18_000L
    private const val SEGMENT_WAIT_TIMEOUT_MS = 35_000L

    private val MEDIA_TYPE_M3U8 = "application/vnd.apple.mpegurl".toMediaTypeOrNull()
    private val MEDIA_TYPE_TS = "video/mp2t".toMediaTypeOrNull()
    private val PNG_MAGIC = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)

    private val profile: FeHlsPure.FeMemoryProfile = FeHlsPure.computeFeMemoryProfile(
        heapMb = Runtime.getRuntime().maxMemory() / (1024L * 1024L),
        cpuCores = Runtime.getRuntime().availableProcessors()
    )

    private val httpClient: OkHttpClient by lazy {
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
        Executors.newSingleThreadScheduledExecutor(
            ThreadFactory { r -> Thread(r, "fe-hls-hedge").apply { isDaemon = true } }
        )
    }

    private val cdnHostHealth = HostHealthTracker()

    private val adaptivePrefetch = AdaptivePrefetchController(
        minAhead = profile.prefetchMin,
        defaultAhead = profile.prefetchDefault,
        maxAhead = profile.prefetchMax
    )

    private val segmentCache = ByteLruCache(profile.cacheMaxBytes)
    private val inflight = ConcurrentHashMap<String, FeProgressiveSegment>()

    // Short-TTL playlist cache + API-21-safe single-flight deduplication so ExoPlayer joins
    // any background warm-up fetch instead of issuing duplicate .m3u8 HTTP requests.
    private data class CachedPlaylist(val atMs: Long, val text: String, val contentType: String?)
    private class InflightPlaylist(
        val latch: CountDownLatch = CountDownLatch(1),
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
        val headers: Map<String, String>
    )
    private val playlistIndices = object : LinkedHashMap<String, PlaylistIndex>(8, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, PlaylistIndex>?): Boolean =
            size > MAX_PLAYLIST_INDEX
    }

    @Volatile var lastActiveAtMs: Long = 0L
    @Volatile private var activePlaylistKey: String? = null
    @Volatile private var activeSegIndex: Int = -1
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

    /** Clears cached FE segments (e.g. when switching to HY playback) to stay within TV RAM budget. */
    fun clearCache() {
        cancelAllPrefetches()
        segmentCache.evictNotMatchingPrefix("\u0000")
    }

    /** Clears playlists, indices, and cached segments (e.g. on account logout/switch). */
    fun clearAll() {
        clearCache()
        synchronized(playlistCache) { playlistCache.clear() }
        synchronized(playlistIndices) { playlistIndices.clear() }
        activePlaylistKey = null
        activeSegIndex = -1
    }

    private fun cancelAllPrefetches() {
        for ((k, seg) in inflight) {
            if (seg.activeReaderCount <= 0 && (seg.isPrefetch || !seg.isUrgent)) {
                seg.cancel()
                seg.markFailed()
                inflight.remove(k, seg)
            }
        }
    }

    // ===================== Playlist Cache & Pre-Warm =====================

    fun cachePlaylist(url: String, text: String, contentType: String?) {
        if (text.length > MAX_PLAYLIST_BYTES) return
        synchronized(playlistCache) {
            playlistCache[url] = CachedPlaylist(System.currentTimeMillis(), text, contentType)
        }
    }

    private fun playlistTtlFor(text: String): Long =
        if (text.contains("#EXT-X-ENDLIST") || text.contains("#EXT-X-STREAM-INF")) VOD_PLAYLIST_TTL_MS
        else LIVE_PLAYLIST_TTL_MS

    fun getCachedPlaylistResponse(request: Request): Response? {
        val url = request.url.toString()
        val now = System.currentTimeMillis()
        var entry = synchronized(playlistCache) {
            val hit = playlistCache[url]
            if (hit != null && now - hit.atMs >= playlistTtlFor(hit.text)) {
                playlistCache.remove(url)
                null
            } else {
                hit
            }
        }
        // Single-flight join: if a background warm-up is already fetching this exact .m3u8, join it!
        if (entry == null) {
            val inflightFetch = playlistInflight[url]
            if (inflightFetch != null) {
                runCatching { inflightFetch.latch.await(6L, TimeUnit.SECONDS) }
                entry = inflightFetch.result ?: synchronized(playlistCache) { playlistCache[url] }
            }
        }
        val resolved = entry ?: return null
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
        val now = System.currentTimeMillis()
        val alreadyFresh = synchronized(playlistCache) {
            playlistCache[playlistUrl]?.let { now - it.atMs < playlistTtlFor(it.text) } == true
        }
        if (alreadyFresh || playlistInflight.containsKey(playlistUrl)) return

        val holder = InflightPlaylist()
        if (playlistInflight.putIfAbsent(playlistUrl, holder) != null) return
        val headersSnapshot = HashMap(playlistHeaders)
        try {
            prefetchExecutor.execute(PrioritizedTask(priority = 10, seq = taskSeq.incrementAndGet()) {
                try {
                    val fetched = fetchPlaylistSingleFlightBody(playlistUrl, headersSnapshot)
                    if (fetched != null) {
                        holder.result = fetched.first
                        warmUpFromPlaylist(playlistUrl, fetched.first.text, fetched.second, warmSegments = warmSegments)
                    }
                } finally {
                    holder.latch.countDown()
                    playlistInflight.remove(playlistUrl, holder)
                }
            })
        } catch (_: Exception) {
            holder.latch.countDown()
            playlistInflight.remove(playlistUrl, holder)
        }
    }

    private fun fetchPlaylistSingleFlightBody(
        url: String,
        playlistHeaders: Map<String, String>
    ): Pair<CachedPlaylist, Map<String, String>>? {
        return runCatching {
            val reqBuilder = Request.Builder().url(url)
            playlistHeaders.forEach { (k, v) ->
                if (!k.equals("authority", ignoreCase = true)) {
                    reqBuilder.header(k, v)
                }
            }
            httpClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val ct = resp.header("Content-Type")
                val declared = resp.body.contentLength()
                if (declared > MAX_PLAYLIST_BYTES) return@use null
                val setCookies = runCatching { resp.headers.values("Set-Cookie") }.getOrDefault(emptyList())
                val bodyText = resp.body.string()
                if (bodyText.length <= MAX_PLAYLIST_BYTES && bodyText.trimStart().startsWith("#EXTM3U")) {
                    val entry = CachedPlaylist(System.currentTimeMillis(), bodyText, ct)
                    cachePlaylist(url, bodyText, ct)
                    val effectiveHeaders = if (setCookies.isNotEmpty()) {
                        HashMap(playlistHeaders).apply {
                            val freshCookie = setCookies.joinToString("; ") { it.substringBefore(";") }
                            val prev = this["Cookie"]
                            this["Cookie"] = if (prev.isNullOrBlank()) freshCookie else "$prev; $freshCookie"
                        }
                    } else {
                        playlistHeaders
                    }
                    entry to effectiveHeaders
                } else {
                    null
                }
            }
        }.getOrNull()
    }

    private fun preResolveCdnHosts(segments: List<String>) {
        val uniqueHosts = LinkedHashSet<String>(4)
        for (i in 0 until minOf(segments.size, 12)) {
            val host = runCatching { URI(segments[i]).host }.getOrNull()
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
        warmFirstSegment: Boolean = true
    ): Int {
        val segments = FeHlsPure.parseMediaPlaylistSegments(playlistText, playlistUrl)
        if (segments.isEmpty()) return 0

        val cdnHeaders = sanitizeHeadersForCdn(requestHeaders)
        val urlToIdx = HashMap<String, Int>(segments.size * 2)
        for (i in segments.indices) {
            urlToIdx[segments[i]] = i
        }
        val index = PlaylistIndex(playlistUrl, segments, urlToIdx, cdnHeaders)
        synchronized(playlistIndices) {
            playlistIndices[playlistUrl] = index
        }
        feLogD(TAG) { "registerMediaPlaylist: indexed ${segments.size} segments for $playlistUrl" }
        preResolveCdnHosts(segments)

        if (warmFirstSegment && MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.CRITICAL) {
            // Warm up to 2 initial segments across distinct CDN shards in parallel
            // so ExoPlayer's startup buffer fills immediately without cold TCP/TLS stalls.
            val warmCount = minOf(segments.size, minOf(2, profile.prefetchDefault))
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
                        priority = 15 + i,
                        isPrefetch = true
                    )
                }
            }
        }
        return segments.size
    }

    /**
     * Pre-warms a playlist asynchronously right after `loadSingleStream()` preflight:
     * - Media playlist -> indexes segments and starts prefetching initial segments.
     * - Master playlist -> fetches & caches ALL variant media playlists (0ms quality switch!),
     *   and warms initial segments of the highest-bandwidth variant.
     */
    fun warmUpFromPlaylist(
        playlistUrl: String,
        playlistText: String,
        playlistHeaders: Map<String, String>,
        warmSegments: Boolean = true
    ) {
        val headersSnapshot = HashMap(playlistHeaders)
        cachePlaylist(playlistUrl, playlistText, "application/vnd.apple.mpegurl")
        val directSegments = registerMediaPlaylist(playlistUrl, playlistText, headersSnapshot, warmFirstSegment = warmSegments)
        if (directSegments > 0) return

        val variants = FeHlsPure.parseMasterPlaylistVariants(playlistText, playlistUrl)
        if (variants.isEmpty()) return
        variants.take(4).forEachIndexed { idx, (_, variantUrl) ->
            val isPrimaryVariant = (idx == 0)
            val holder = InflightPlaylist()
            if (playlistInflight.putIfAbsent(variantUrl, holder) != null) return@forEachIndexed
            try {
                prefetchExecutor.execute(PrioritizedTask(priority = if (isPrimaryVariant) 20 else 35 + idx, seq = taskSeq.incrementAndGet()) {
                    try {
                        val fetched = fetchPlaylistSingleFlightBody(variantUrl, headersSnapshot)
                        if (fetched != null) {
                            holder.result = fetched.first
                            registerMediaPlaylist(
                                variantUrl, fetched.first.text, fetched.second,
                                warmFirstSegment = warmSegments && isPrimaryVariant
                            )
                        }
                    } finally {
                        holder.latch.countDown()
                        playlistInflight.remove(variantUrl, holder)
                    }
                })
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

        // Mutually evict Hydrax cache when FE playback is active (32-bit TV RAM discipline).
        lastActiveAtMs = System.currentTimeMillis()
        HydraxInterceptor.clearCache()

        val match = findPlaylistMatch(segUrl)
        val playlistKey = match?.first?.key ?: "unindexed"
        val segIndex = match?.second ?: -1
        val playlist = match?.first
        val cacheKey = segCacheKey(playlistKey, segUrl)
        val ahead = adaptivePrefetch.currentAhead()

        if (playlist != null && segIndex >= 0) {
            val prevPlaylist = activePlaylistKey
            val prevIdx = activeSegIndex
            activePlaylistKey = playlistKey
            activeSegIndex = segIndex
            if (prevPlaylist != null && (prevPlaylist != playlistKey || kotlin.math.abs(segIndex - prevIdx) > 1)) {
                cancelStaleDownloads(playlistKey, segIndex, ahead)
                if (prevPlaylist != playlistKey) {
                    segmentCache.evictNotMatchingPrefix("$playlistKey|")
                }
            }
        }

        val cdnHeaders = extractCleanedCdnHeaders(request)

        // 1. Instant RAM cache hit (0ms seek / already-prefetched segment / CacheDataSource range slice).
        val cachedBytes = segmentCache.get(cacheKey)
        if (cachedBytes != null) {
            Anime47Provider.Session.StreamHealthStats.fastPathHits.incrementAndGet()
            Anime47Provider.Session.StreamHealthStats.nonprofitSegments.incrementAndGet()
            Anime47Provider.Session.StreamHealthStats.offsetVerifyOk.incrementAndGet()
            if (playlist != null && segIndex >= 0) {
                schedulePrefetch(playlist, segIndex, ahead, cdnHeaders)
            }
            feLogD(TAG) { "serveSegment: RAM CACHE HIT idx=$segIndex (${cachedBytes.size}B, range=$rangeHeader) url=$segUrl" }
            return buildCachedResponse(request, cachedBytes, MEDIA_TYPE_TS, rangeHeader)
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

        // Launch parallel lookahead prefetch immediately while current segment streams.
        if (playlist != null && segIndex >= 0) {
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
        val source = FeSegmentSource(seg, start.toInt(), endInclusive.toInt())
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

    private fun buildCachedResponse(
        request: Request,
        bytes: ByteArray,
        mediaType: MediaType?,
        rangeHeader: String?
    ): Response {
        val total = bytes.size.toLong()
        val (start, endInclusive) = if (rangeHeader != null) {
            HydraxPure.parseRange(rangeHeader, total)
        } else {
            0L to (total - 1L)
        }
        if (start > endInclusive || start < 0L || endInclusive >= total) {
            return rangeNotSatisfiableResponse(request, total)
        }
        val sliceLen = endInclusive - start + 1L
        val completed = FeProgressiveSegment.completed(bytes, mediaType).apply { attachReader() }
        val buffered = FeSegmentSource(completed, start.toInt(), endInclusive.toInt()).buffer()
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
            for (idx in playlistIndices.values) {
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
            if (seg.activeReaderCount > 0) continue
            val isStale = if (!k.startsWith(prefix) || activePlaylist == null) {
                true
            } else {
                val url = k.substring(prefix.length)
                val segIdx = activePlaylist.urlToIndex[url]
                segIdx == null || segIdx < newIdx || segIdx > newIdx + ahead + 1
            }
            if (isStale) {
                seg.cancel()
                seg.markFailed()
                inflight.remove(k, seg)
            }
        }
    }

    private fun schedulePrefetch(
        playlist: PlaylistIndex,
        currentIdx: Int,
        ahead: Int,
        cdnHeaders: Map<String, String>
    ) {
        val effectiveAhead = when (MemoryPressureGuard.currentLevel()) {
            MemoryPressureGuard.PressureLevel.NORMAL -> ahead
            MemoryPressureGuard.PressureLevel.ELEVATED -> minOf(ahead, profile.prefetchMin)
            MemoryPressureGuard.PressureLevel.CRITICAL -> {
                segmentCache.trimToMaxBytes(profile.cacheMaxBytes / 2L)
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
        attachReader: Boolean = false
    ): FeProgressiveSegment {
        inflight[cacheKey]?.let { existing ->
            if (!existing.isFailed) {
                if (attachReader) existing.attachReader()
                if (!isPrefetch) existing.promoteToUrgent()
                return existing
            }
            inflight.remove(cacheKey, existing)
        }
        val newSeg = FeProgressiveSegment(isPrefetch = isPrefetch)
        if (attachReader) newSeg.attachReader()
        val prev = inflight.putIfAbsent(cacheKey, newSeg)
        if (prev != null) {
            if (attachReader) {
                newSeg.detachReader()
                prev.attachReader()
            }
            if (!isPrefetch) prev.promoteToUrgent()
            return prev
        }

        val action: () -> Unit = {
            try {
                if (newSeg.isFailed || (newSeg.cancelled && newSeg.activeReaderCount <= 0)) {
                    newSeg.markFailed()
                } else {
                    val cached = segmentCache.get(cacheKey)
                    if (cached != null) {
                        newSeg.publishCompleted(cached, MEDIA_TYPE_TS)
                    } else if (isPrefetch && !newSeg.isUrgent && isStalePrefetch(playlistKey, segIndex)) {
                        newSeg.markFailed()
                    } else {
                        downloadSegment(playlistKey, segUrl, segIndex, cacheKey, headers, newSeg)
                    }
                }
            } finally {
                inflight.remove(cacheKey, newSeg)
            }
        }

        if (!isPrefetch) {
            try {
                urgentExecutor.execute(action)
            } catch (_: Exception) {
                inflight.remove(cacheKey, newSeg)
                newSeg.markFailed()
            }
        } else {
            try {
                prefetchExecutor.execute(PrioritizedTask(priority, taskSeq.incrementAndGet(), action))
            } catch (_: Exception) {
                inflight.remove(cacheKey, newSeg)
                newSeg.markFailed()
            }
        }
        return newSeg
    }

    private enum class FeOutcome { OK, RETRYABLE, PASS_THROUGH, ABORTED_STALE, LOST_HEDGE }

    private fun downloadSegment(
        playlistKey: String,
        segUrl: String,
        segIndex: Int,
        cacheKey: String,
        headers: Map<String, String>,
        target: FeProgressiveSegment
    ) {
        // Urgent segments use speculative fresh-socket hedging to defeat zombie/stalled H2 sockets.
        if (!target.isPrefetch && target.availableBytes == 0) {
            when (tryFeUrgentHedged(segUrl, cacheKey, headers, target)) {
                FeHedgeResult.COMPLETED -> return
                FeHedgeResult.PASS_THROUGH -> {
                    target.markPassThrough()
                    return
                }
                FeHedgeResult.ABORTED -> {
                    target.markFailed()
                    return
                }
                FeHedgeResult.RETRYABLE -> {
                    // Fall through to one quick retry below.
                }
            }
        }

        val maxAttempts = 2
        repeat(maxAttempts) { attempt ->
            val staleNow = target.isFailed ||
                (target.cancelled && target.activeReaderCount <= 0) ||
                (target.isPrefetch && !target.isUrgent && isStalePrefetch(playlistKey, segIndex)) ||
                (target.activeReaderCount <= 0 && !target.isPrefetch && isStalePrefetch(playlistKey, segIndex))
            if (staleNow) {
                target.markFailed()
                return
            }

            val startedMs = System.currentTimeMillis()
            val outcome = downloadOnce(httpClient, segUrl, headers, target)
            val elapsedMs = System.currentTimeMillis() - startedMs
            when (outcome) {
                FeOutcome.OK -> {
                    if (target.markComplete()) {
                        adaptivePrefetch.recordTransfer(target.expectedLen.toLong(), elapsedMs)
                        runCatching { URI(segUrl).host }.getOrNull()?.let { host ->
                            cdnHostHealth.recordSuccess(host, target.expectedLen.toLong(), elapsedMs)
                        }
                        // Insert into LRU cache BEFORE inflight.remove() to prevent duplicate fetches.
                        segmentCache.put(cacheKey, target.data)
                    }
                    return
                }
                FeOutcome.PASS_THROUGH -> {
                    target.markPassThrough()
                    return
                }
                FeOutcome.ABORTED_STALE, FeOutcome.LOST_HEDGE -> {
                    target.markFailed()
                    return
                }
                FeOutcome.RETRYABLE -> {
                    if (attempt < maxAttempts - 1) {
                        Anime47Provider.Session.StreamHealthStats.transientRetries.incrementAndGet()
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

    private enum class FeHedgeResult { COMPLETED, PASS_THROUGH, ABORTED, RETRYABLE }

    private fun tryFeUrgentHedged(
        segUrl: String,
        cacheKey: String,
        headers: Map<String, String>,
        target: FeProgressiveSegment
    ): FeHedgeResult {
        val cdnHost = runCatching { URI(segUrl).host }.getOrNull() ?: ""
        val hedgeDelayMs = if (cdnHost.isNotEmpty()) cdnHostHealth.computeHedgeDelayMs(cdnHost) else 1_600L
        val winnerClaimed = AtomicBoolean(false)
        val hedgeFired = AtomicBoolean(false)
        val hedgeDone = CountDownLatch(1)
        val hedgeOutcome = AtomicReference<FeOutcome?>(null)
        val hedgeElapsedRef = AtomicLong(0L)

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
                        val hStart = System.currentTimeMillis()
                        try {
                            val res = downloadOnce(
                                client = hedgeHttpClient,
                                segUrl = segUrl,
                                headers = headers,
                                target = target,
                                claimLock = winnerClaimed,
                                isSecondary = true,
                                cancelPeer = { target.activeCall?.cancel() }
                            )
                            hedgeElapsedRef.set(System.currentTimeMillis() - hStart)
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

        val pStart = System.currentTimeMillis()
        val pOutcome = downloadOnce(
            client = httpClient,
            segUrl = segUrl,
            headers = headers,
            target = target,
            claimLock = winnerClaimed,
            isSecondary = false,
            cancelPeer = { target.secondaryCall?.cancel() }
        )
        val pElapsed = System.currentTimeMillis() - pStart
        timerFuture?.cancel(false)

        if (pOutcome == FeOutcome.OK && target.markComplete()) {
            adaptivePrefetch.recordTransfer(target.expectedLen.toLong(), pElapsed)
            if (cdnHost.isNotEmpty()) cdnHostHealth.recordSuccess(cdnHost, target.expectedLen.toLong(), pElapsed)
            segmentCache.put(cacheKey, target.data)
            return FeHedgeResult.COMPLETED
        }

        if (hedgeFired.get()) {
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
                if (cdnHost.isNotEmpty()) cdnHostHealth.recordSuccess(cdnHost, target.expectedLen.toLong(), hElapsed)
                segmentCache.put(cacheKey, target.data)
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
        cancelPeer: (() -> Unit)? = null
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
            if (target.isFailed || (target.cancelled && target.activeReaderCount <= 0)) {
                return FeOutcome.ABORTED_STALE
            }
            if (claimLock != null && claimLock.get()) {
                return FeOutcome.LOST_HEDGE
            }
            try {
                val proceedStart = System.currentTimeMillis()
                call.execute().use { resp ->
                    val proceedMs = System.currentTimeMillis() - proceedStart
                    if (!resp.isSuccessful) {
                        return if (isTransientHttpCode(resp.code)) FeOutcome.RETRYABLE else FeOutcome.PASS_THROUGH
                    }
                    Anime47Provider.Session.StreamHealthStats.recordCdnProceed(cdnHost, proceedMs)
                    val body = resp.body
                    val originalLen = body.contentLength()
                    val source = body.source()

                    // Detect PNG-wrapper offset using O(1) fast path + 64 KiB scan fallback.
                    val expectedOffset = Anime47Provider.lastGoodOffsetByHost[cdnHost]
                        ?: Anime47Provider.EXPECTED_TS_OFFSET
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
                            Anime47Provider.Session.StreamHealthStats.fastPathHits.incrementAndGet()
                        } else if (expectedOffset > 0 &&
                            pBuf.size >= PNG_MAGIC.size.toLong() &&
                            PNG_MAGIC.indices.all { pBuf[it.toLong()] == PNG_MAGIC[it] }
                        ) {
                            val needed = expectedOffset.toLong() + TS_PACKET_SIZE * 2L + 1L
                            if (peeked.request(needed) &&
                                pBuf[expectedOffset.toLong()] == 0x47.toByte() &&
                                pBuf[expectedOffset.toLong() + TS_PACKET_SIZE] == 0x47.toByte() &&
                                pBuf[expectedOffset.toLong() + TS_PACKET_SIZE * 2L] == 0x47.toByte()
                            ) {
                                offset = expectedOffset
                                Anime47Provider.Session.StreamHealthStats.fastPathHits.incrementAndGet()
                            }
                        }

                        if (offset < 0) {
                            Anime47Provider.Session.StreamHealthStats.fullScanHits.incrementAndGet()
                            peeked.request(TS_SYNC_PEEK_BYTES)
                            val availToCopy = minOf(pBuf.size, TS_SYNC_PEEK_BYTES)
                            val arr = pBuf.readByteArray(availToCopy)
                            offset = findMpegTsOffset(arr)
                            if (offset > 0) {
                                Anime47Provider.lastGoodOffsetByHost[cdnHost] = offset
                            }
                        }
                    } finally {
                        peeked.close()
                    }

                    if (offset < 0) {
                        return FeOutcome.PASS_THROUGH
                    }
                    Anime47Provider.Session.StreamHealthStats.nonprofitSegments.incrementAndGet()
                    if (offset > 0) {
                        Anime47Provider.Session.StreamHealthStats.offsetFoundFirstPeek.incrementAndGet()
                        Anime47Provider.Session.StreamHealthStats.recordOffset(offset)
                        source.skip(offset.toLong())
                        val verifyByte: Byte? = if (source.buffer.size >= 1L) {
                            source.buffer[0L]
                        } else {
                            runCatching { if (source.request(1L)) source.buffer[0L] else null }.getOrNull()
                        }
                        if (verifyByte != 0x47.toByte()) {
                            Anime47Provider.Session.StreamHealthStats.offsetVerifyFailed.incrementAndGet()
                            Anime47Provider.lastGoodOffsetByHost.remove(cdnHost)
                            return FeOutcome.PASS_THROUGH
                        }
                        Anime47Provider.Session.StreamHealthStats.offsetVerifyOk.incrementAndGet()
                    } else {
                        Anime47Provider.Session.StreamHealthStats.offsetZero.incrementAndGet()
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

                    val targetData = target.initHeader(cleanLen, body.contentType() ?: MEDIA_TYPE_TS)
                        ?: return FeOutcome.PASS_THROUGH

                    val input = source.inputStream()
                    val streamStartMs = System.currentTimeMillis()
                    var bytesReadThisAttempt = 0L
                    var totalRead = 0
                    var lastPublished = target.availableBytes
                    var scratchBuf: ByteArray? = null

                    // Immediately flush any clean TS bytes already sitting in Okio's buffer from peek().
                    val preBuffered = minOf(source.buffer.size.toInt(), cleanLen)
                    if (preBuffered > 0 && lastPublished == 0) {
                        val n0 = input.read(targetData, 0, preBuffered)
                        if (n0 > 0) {
                            totalRead = n0
                            bytesReadThisAttempt = n0.toLong()
                            target.advancePublished(totalRead)
                            lastPublished = totalRead
                        }
                    }

                    val allowTrickleAbort = !target.isPrefetch && (claimLock != null)
                    while (true) {
                        if (target.isFailed || ((call.isCanceled() || target.cancelled) && target.activeReaderCount <= 0)) {
                            return FeOutcome.ABORTED_STALE
                        }
                        val avail = target.availableBytes
                        if (totalRead >= avail) {
                            val isUrgentStart = !target.isPrefetch && totalRead < INITIAL_URGENT_THRESHOLD
                            val chunkCap = if (isUrgentStart) INITIAL_URGENT_CHUNK_BYTES else STREAM_READ_BUF_BYTES
                            val maxChunk = minOf(chunkCap, cleanLen - totalRead)
                            if (maxChunk <= 0) break
                            val n = input.read(targetData, totalRead, maxChunk)
                            if (n == -1) break
                            totalRead += n
                            bytesReadThisAttempt += n
                            if (isUrgentStart || totalRead - lastPublished >= STREAM_READ_BUF_BYTES || totalRead == cleanLen) {
                                target.advancePublished(totalRead)
                                lastPublished = totalRead
                            }
                            if (allowTrickleAbort &&
                                isTrickleStalled(System.currentTimeMillis() - streamStartMs, bytesReadThisAttempt, totalRead, cleanLen)
                            ) {
                                feLogW(TAG) { "downloadOnce: bị bóp băng thông (<96 KB/s) url=$segUrl -> cắt chuyển socket mới" }
                                call.cancel()
                                return FeOutcome.RETRYABLE
                            }
                        } else {
                            // Retry overlap path: keep already-published prefix immutable.
                            val buf = scratchBuf ?: ByteArray(STREAM_READ_BUF_BYTES).also { scratchBuf = it }
                            val n = input.read(buf, 0, minOf(buf.size, avail - totalRead))
                            if (n == -1) break
                            totalRead += n
                            bytesReadThisAttempt += n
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
            if (target.isFailed || (target.activeReaderCount <= 0 && (target.cancelled || target.isPrefetch) && e is IOException)) {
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
                k.equals("Host", ignoreCase = true)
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
                name.equals("Accept-Encoding", ignoreCase = true)
            ) {
                continue
            }
            out[name] = request.headers.value(i)
        }
        return out
    }

    /** Zero-copy streaming [Source] over [FeProgressiveSegment] supporting Range slices and idempotent detach. */
    internal class FeSegmentSource(
        private val seg: FeProgressiveSegment,
        startPos: Int,
        private val endInclusive: Int
    ) : Source {
        private var pos = startPos
        private var closed = false

        override fun read(sink: Buffer, byteCount: Long): Long {
            if (closed || byteCount <= 0L) return -1L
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
            sink.write(seg.data, pos, toWrite)
            pos += toWrite
            return toWrite.toLong()
        }

        override fun timeout(): Timeout = Timeout.NONE

        override fun close() {
            if (!closed) {
                closed = true
                seg.detachReader()
            }
        }
    }
}
