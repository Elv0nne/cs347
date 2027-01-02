package recloudstream

/**
 * Hydrax / Abyss.to ("HY" server) extractor.
 *
 * Ported from AbyssVideoDownloader (github.com/abdlhay/AbyssVideoDownloader).
 * The HY server on Anime47 embeds videos from abysscdn.com / playhydrax.com / zplayer.io.
 * Those pages ship a base64 blob called `datas` containing an AES-CTR encrypted JSON
 * payload that, once decrypted, lists CDN "sources" (resolutions). Actual segment bytes
 * are fetched from `{sub}.{domain}/sora/{size}/{token}` where `token` is itself an
 * AES-CTR encrypted+double-base64 path — there is no normal HLS/mp4 URL to hand to
 * a player directly, so we relay through a fake local URL + [HydraxInterceptor] that
 * translates player Range requests into the segment-token protocol on the fly.
 */

import android.util.Log
import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.lagradost.cloudstream3.app
import com.lagradost.cloudstream3.network.CloudflareKiller
import com.lagradost.cloudstream3.utils.ExtractorLink
import com.lagradost.cloudstream3.utils.ExtractorLinkType
import com.lagradost.cloudstream3.utils.Qualities
import com.lagradost.cloudstream3.utils.newExtractorLink
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import okhttp3.Call
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.Interceptor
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
import java.net.URLDecoder
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.PriorityBlockingQueue
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import javax.crypto.Cipher
import javax.crypto.spec.IvParameterSpec
import javax.crypto.spec.SecretKeySpec

// ===================== Shared concurrency & URL fast-path helpers =====================

internal class RefMutex(
    val mutex: Mutex = Mutex(),
    val refs: AtomicInteger = AtomicInteger(1)
)

internal suspend inline fun <K, R> withKeyedMutex(
    map: ConcurrentHashMap<K, RefMutex>,
    key: K,
    crossinline block: suspend () -> R
): R {
    var entry: RefMutex
    while (true) {
        val existing = map[key]
        if (existing != null) {
            val c = existing.refs.get()
            if (c > 0 && existing.refs.compareAndSet(c, c + 1)) {
                entry = existing
                break
            }
            map.remove(key, existing)
        } else {
            val fresh = RefMutex()
            if (map.putIfAbsent(key, fresh) == null) {
                entry = fresh
                break
            }
        }
    }
    return try {
        entry.mutex.withLock { block() }
    } finally {
        if (entry.refs.decrementAndGet() == 0) {
            map.remove(key, entry)
        }
    }
}

internal class RefLock(
    val refs: AtomicInteger = AtomicInteger(1)
)

internal inline fun <K, R> withKeyedSyncLock(
    map: ConcurrentHashMap<K, RefLock>,
    key: K,
    block: () -> R
): R {
    var entry: RefLock
    while (true) {
        val existing = map[key]
        if (existing != null) {
            val c = existing.refs.get()
            if (c > 0 && existing.refs.compareAndSet(c, c + 1)) {
                entry = existing
                break
            }
            map.remove(key, existing)
        } else {
            val fresh = RefLock()
            if (map.putIfAbsent(key, fresh) == null) {
                entry = fresh
                break
            }
        }
    }
    return try {
        synchronized(entry) { block() }
    } finally {
        if (entry.refs.decrementAndGet() == 0) {
            map.remove(key, entry)
        }
    }
}

/**
 * Zero-allocation fast host extractor for standard `http(s)://host[:port]/...` URLs.
 * Falls back to [URI] when userinfo (`@`) or IPv6 literals (`[`) are present.
 */
internal fun extractHostFast(url: String): String? {
    val schemeEnd = url.indexOf("://")
    if (schemeEnd <= 0) return runCatching { URI(url).host }.getOrNull()?.takeIf { it.isNotEmpty() }
    val hostStart = schemeEnd + 3
    if (hostStart >= url.length) return null
    var end = url.length
    for (i in hostStart until url.length) {
        val c = url[i]
        if (c == '/' || c == '?' || c == '#') {
            end = i
            break
        }
        if (c == '@' || c == '[' || c <= ' ') {
            return runCatching { URI(url).host }.getOrNull()?.takeIf { it.isNotEmpty() }
        }
    }
    val colon = url.indexOf(':', hostStart)
    val hostEnd = if (colon in hostStart until end) colon else end
    return if (hostEnd > hostStart) url.substring(hostStart, hostEnd) else null
}

// ===================== Pure-Kotlin helpers (API 21+ & JVM-testable) =====================

/**
 * Pure-Kotlin RFC 4648 Base64 codec.
 *
 * Replaces `java.util.Base64` (requires Android API 26+, whereas this plugin targets minSdk 21
 * without core library desugaring) and works identically in plain JVM unit tests without Robolectric.
 */
internal object Base64Codec {
    private val ENCODE_TABLE =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toCharArray()

    private val DECODE_TABLE = IntArray(128) { -1 }.apply {
        ENCODE_TABLE.forEachIndexed { idx, ch -> this[ch.code] = idx }
        // Tolerate URL-safe alphabet chars on decode just in case
        this['-'.code] = 62
        this['_'.code] = 63
    }

    fun encode(input: ByteArray, pad: Boolean = true): String {
        val len = input.size
        if (len == 0) return ""
        val outLen = if (pad) ((len + 2) / 3) * 4 else (len * 4 + 2) / 3
        val out = CharArray(outLen)
        var i = 0
        var o = 0
        while (i < len) {
            val b0 = input[i++].toInt() and 0xFF
            val hasB1 = i < len
            val b1 = if (hasB1) input[i++].toInt() and 0xFF else 0
            val hasB2 = i < len
            val b2 = if (hasB2) input[i++].toInt() and 0xFF else 0

            val triple = (b0 shl 16) or (b1 shl 8) or b2
            out[o++] = ENCODE_TABLE[(triple ushr 18) and 0x3F]
            out[o++] = ENCODE_TABLE[(triple ushr 12) and 0x3F]
            if (hasB1) {
                out[o++] = ENCODE_TABLE[(triple ushr 6) and 0x3F]
            } else if (pad) {
                out[o++] = '='
            }
            if (hasB2) {
                out[o++] = ENCODE_TABLE[triple and 0x3F]
            } else if (pad) {
                out[o++] = '='
            }
        }
        return String(out, 0, o)
    }

    private val ENCODE_BYTES =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toByteArray(Charsets.US_ASCII)

    fun encodeToAsciiBytes(input: ByteArray, pad: Boolean = true): ByteArray {
        val len = input.size
        if (len == 0) return ByteArray(0)
        val outLen = if (pad) ((len + 2) / 3) * 4 else (len * 4 + 2) / 3
        val out = ByteArray(outLen)
        var i = 0
        var o = 0
        while (i < len) {
            val b0 = input[i++].toInt() and 0xFF
            val hasB1 = i < len
            val b1 = if (hasB1) input[i++].toInt() and 0xFF else 0
            val hasB2 = i < len
            val b2 = if (hasB2) input[i++].toInt() and 0xFF else 0

            val triple = (b0 shl 16) or (b1 shl 8) or b2
            out[o++] = ENCODE_BYTES[(triple ushr 18) and 0x3F]
            out[o++] = ENCODE_BYTES[(triple ushr 12) and 0x3F]
            if (hasB1) {
                out[o++] = ENCODE_BYTES[(triple ushr 6) and 0x3F]
            } else if (pad) {
                out[o++] = '='.code.toByte()
            }
            if (hasB2) {
                out[o++] = ENCODE_BYTES[triple and 0x3F]
            } else if (pad) {
                out[o++] = '='.code.toByte()
            }
        }
        return out
    }

    fun decode(input: String): ByteArray {
        // Two-pass zero-StringBuilder decode: count valid Base64 chars, then decode directly.
        var validCount = 0
        var endIndex = input.length
        for (idx in 0 until input.length) {
            val ch = input[idx]
            if (ch == '=') {
                endIndex = idx
                break
            }
            val code = ch.code
            if (code < 128 && DECODE_TABLE[code] >= 0) {
                validCount++
            } else if (!ch.isWhitespace()) {
                throw IllegalArgumentException("Invalid Base64 character: '$ch'")
            }
        }
        if (validCount == 0) return ByteArray(0)
        if (validCount % 4 == 1) {
            throw IllegalArgumentException("Invalid Base64 length: $validCount")
        }
        val outLen = (validCount * 3) / 4
        val out = ByteArray(outLen)
        var acc = 0
        var bits = 0
        var o = 0
        for (idx in 0 until endIndex) {
            val code = input[idx].code
            if (code >= 128) continue
            val v = DECODE_TABLE[code]
            if (v < 0) continue
            acc = (acc shl 6) or v
            bits += 6
            if (bits >= 8) {
                bits -= 8
                if (o < outLen) {
                    out[o++] = ((acc ushr bits) and 0xFF).toByte()
                }
            }
        }
        return out
    }
}

/** Shared crypto/token helpers (single source of truth for HydraxExtractor & HydraxInterceptor). */
internal object HydraxCrypto {
    private val HEX_CHARS = "0123456789abcdef".toCharArray()

    // Cached AES key+IV per file size: an entire movie shares one sizeForKey across hundreds of segments.
    private const val MAX_KEY_CACHE = 24
    private val numberKeyCache = object : LinkedHashMap<Long, Pair<SecretKeySpec, IvParameterSpec>>(32, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, Pair<SecretKeySpec, IvParameterSpec>>?): Boolean =
            size > MAX_KEY_CACHE
    }

    private val md5Local = object : ThreadLocal<MessageDigest>() {
        override fun initialValue(): MessageDigest = MessageDigest.getInstance("MD5")
    }

    private val aesCtrLocal = object : ThreadLocal<Cipher>() {
        override fun initialValue(): Cipher = Cipher.getInstance("AES/CTR/NoPadding")
    }

    internal fun bytesToHexLower(bytes: ByteArray): String {
        val out = CharArray(bytes.size * 2)
        for (i in bytes.indices) {
            val v = bytes[i].toInt() and 0xFF
            out[i * 2] = HEX_CHARS[v ushr 4]
            out[i * 2 + 1] = HEX_CHARS[v and 0x0F]
        }
        return String(out)
    }

    fun md5Hex(bytes: ByteArray): String {
        val md = md5Local.get()!!
        md.reset()
        return bytesToHexLower(md.digest(bytes))
    }

    /** getKey() for a Number: each digit char -> its numeric value as a raw byte. */
    fun keyForNumber(value: Long): String {
        val str = value.toString()
        val bytes = ByteArray(str.length) { idx ->
            val c = str[idx]
            if (c.isDigit()) (c - '0').toByte() else c.code.toByte()
        }
        return md5Hex(bytes)
    }

    /** getKey() for a String: plain UTF-8 bytes. */
    fun keyForString(value: String): String = md5Hex(value.toByteArray(Charsets.UTF_8))

    private fun keySpecAndIvForNumber(sizeForKey: Long): Pair<SecretKeySpec, IvParameterSpec> {
        synchronized(numberKeyCache) {
            numberKeyCache[sizeForKey]?.let { return it }
        }
        val keyBytes = keyForNumber(sizeForKey).toByteArray(Charsets.UTF_8)
        val spec = SecretKeySpec(keyBytes, "AES")
        val iv = IvParameterSpec(keyBytes.copyOfRange(0, 16))
        val pair = spec to iv
        synchronized(numberKeyCache) {
            numberKeyCache[sizeForKey] = pair
        }
        return pair
    }

    fun aesCtrEncryptToIso(data: String, keyHex: String): String {
        val keyBytes = keyHex.toByteArray(Charsets.UTF_8)
        val cipher = aesCtrLocal.get()!!
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(keyBytes, "AES"), IvParameterSpec(keyBytes.copyOfRange(0, 16)))
        return String(cipher.doFinal(data.toByteArray(Charsets.UTF_8)), Charsets.ISO_8859_1)
    }

    fun aesCtrDecryptFromIso(cipherIso: String, keyHex: String): String {
        val keyBytes = keyHex.toByteArray(Charsets.UTF_8)
        val cipher = aesCtrLocal.get()!!
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(keyBytes, "AES"), IvParameterSpec(keyBytes.copyOfRange(0, 16)))
        val cipherBytes = ByteArray(cipherIso.length) { cipherIso[it].code.toByte() }
        return String(cipher.doFinal(cipherBytes), Charsets.UTF_8)
    }

    fun doubleBase64(input: String): String {
        val first = Base64Codec.encode(input.toByteArray(Charsets.ISO_8859_1), pad = false)
        return Base64Codec.encode(first.toByteArray(Charsets.US_ASCII), pad = false)
    }

    fun doubleBase64Bytes(input: ByteArray): String {
        val firstBytes = Base64Codec.encodeToAsciiBytes(input, pad = false)
        return Base64Codec.encode(firstBytes, pad = false)
    }

    /** Fast segment token generator reusing cached AES Key/IV and ThreadLocal Cipher. */
    fun segmentToken(path: String, sizeForKey: Long): String {
        val (spec, iv) = keySpecAndIvForNumber(sizeForKey)
        val cipher = aesCtrLocal.get()!!
        cipher.init(Cipher.ENCRYPT_MODE, spec, iv)
        return doubleBase64Bytes(cipher.doFinal(path.toByteArray(Charsets.UTF_8)))
    }
}

/** Recycler callback allowing fixed-size or bucketed byte-array pools to share [RefCountedBuffer]. */
internal interface BufferRecycler {
    fun recycle(bytes: ByteArray)
}

/**
 * Bounded pool of fixed-size 2 MiB [ByteArray] fragment buffers.
 * Eliminates ART Large Object Space (LOS) `mmap`/`munmap`/page-fault churn & GC pauses
 * during continuous playback and rapid seeking on 32-bit Android TV 12 boxes.
 */
internal class FragmentBufferPool(
    private val fragmentSize: Int = HydraxPure.FRAGMENT_SIZE.toInt(),
    private val maxSpareBuffers: Int = 2
) : BufferRecycler {
    private val spare = ArrayDeque<ByteArray>(maxSpareBuffers)

    fun acquire(requestedSize: Int): RefCountedBuffer {
        if (requestedSize != fragmentSize || maxSpareBuffers <= 0) {
            return RefCountedBuffer(ByteArray(requestedSize), pool = null)
        }
        val reused = synchronized(this) {
            if (spare.isEmpty()) null else spare.removeLast()
        }
        return RefCountedBuffer(reused ?: ByteArray(fragmentSize), pool = this)
    }

    override fun recycle(bytes: ByteArray) {
        if (bytes.size != fragmentSize || maxSpareBuffers <= 0) return
        synchronized(this) {
            if (spare.size < maxSpareBuffers) {
                spare.addLast(bytes)
            }
        }
    }

    fun clear() {
        synchronized(this) { spare.clear() }
    }

    fun spareCount(): Int = synchronized(this) { spare.size }
}

/**
 * Reference-counted byte buffer backing a [ProgressiveSegment], [FeProgressiveSegment],
 * or pooled LRU cache entry. Returns its array to [BufferRecycler] only when every reader,
 * loader, and cache reference has released it — preventing use-after-free while achieving near-zero GC churn.
 */
internal class RefCountedBuffer(
    val bytes: ByteArray,
    private val pool: BufferRecycler? = null
) {
    private val refs = AtomicInteger(1)

    fun refCount(): Int = refs.get()

    /** Atomically increments reference count if still alive (> 0). */
    fun retain(): Boolean {
        while (true) {
            val cur = refs.get()
            if (cur <= 0) return false
            if (refs.compareAndSet(cur, cur + 1)) return true
        }
    }

    /** Decrements reference count; recycles backing array to pool once the last owner releases. */
    fun release() {
        if (refs.decrementAndGet() == 0) {
            pool?.recycle(bytes)
        }
    }
}

/**
 * Pure-Kotlin progressive segment buffer enabling zero-copy streaming reads while a 2 MiB
 * Abyss segment is still downloading.
 *
 * Invariants:
 * - [data] indices `[0, publishedLen)` are immutable once published.
 * - [publishedLen] is monotonically non-decreasing (so retries never overwrite already-streamed bytes).
 * - Multiple concurrent readers (e.g. moov detector + ExoPlayer Range requests) share one download.
 * - Pooled 2 MiB buffers are ref-counted via [RefCountedBuffer] and recycled only once all owners finish.
 */
internal class ProgressiveSegment private constructor(
    initialBuffer: RefCountedBuffer?,
    val expectedLen: Int,
    initialPublished: Int,
    initialComplete: Boolean,
    @Volatile internal var isPrefetch: Boolean = false,
    private val bufferPool: FragmentBufferPool? = null,
    initialOwners: Int = 1,
    initialReaders: Int = 0
) {
    @Suppress("PLATFORM_CLASS_MAPPED_TO_KOTLIN")
    private val lock = Object()

    // Lazy 2 MiB backing array: cancelled queued prefetches and failed HTTP attempts never allocate LOS memory.
    @Volatile private var _buffer: RefCountedBuffer? = initialBuffer
    @Volatile private var released: Boolean = false
    private var liveOwners: Int = initialOwners
    private var loaderFinished: Boolean = false

    internal val isBufferAllocated: Boolean get() = _buffer != null
    internal val data: ByteArray
        get() = (_buffer ?: synchronized(lock) {
            if (released || failed) throw IllegalStateException("ProgressiveSegment buffer accessed after release/failure")
            _buffer ?: allocateBufferLocked()
        }).bytes

    private fun allocateBufferLocked(): RefCountedBuffer {
        val buf = bufferPool?.acquire(expectedLen) ?: RefCountedBuffer(ByteArray(expectedLen), null)
        _buffer = buf
        return buf
    }

    @Volatile private var publishedLen: Int = initialPublished
    @Volatile private var complete: Boolean = initialComplete
    @Volatile private var failed: Boolean = false
    @Volatile internal var isUrgent: Boolean = !isPrefetch
    @Volatile internal var isTailMoovPrefetch: Boolean = false
    @Volatile internal var isWarmUpPrefetch: Boolean = false
    internal val isPinnedPrefetch: Boolean get() = isTailMoovPrefetch || isWarmUpPrefetch
    @Volatile internal var cancelled: Boolean = false
    @Volatile internal var activeCall: Call? = null
    @Volatile internal var secondaryCall: Call? = null
    @Volatile internal var promotedAtMs: Long = 0L
    @Volatile internal var activeRescue: PromotedRescueState? = null
    @Volatile internal var queuedAction: (() -> Unit)? = null
    @Volatile internal var terminalHttpCode: Int = 0
    private val started = AtomicBoolean(false)
    private val promotedOnce = AtomicBoolean(false)
    private val readers = AtomicInteger(initialReaders)
    // Dekker-paired exact-goal wakeup threshold: writer only acquires lock & notifies
    // once publishedLen reaches the smallest byte offset any parked reader is waiting for.
    @Volatile private var minWaiterGoal: Int = Int.MAX_VALUE

    fun tryClaimStart(): Boolean = started.compareAndSet(false, true)
    val isStarted: Boolean get() = started.get()

    /**
     * Lock-free, use-after-free-proof copy of `[srcPos, srcPos + length)` into [sink].
     * Retains the backing [RefCountedBuffer] across the copy so a concurrent cross-thread
     * `ResponseBody.close()` cannot recycle the array back into the pool mid-copy.
     */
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

    internal class PromotedRescueState(
        val claimLock: AtomicBoolean,
        val primaryBase: String = "",
        val armed: AtomicBoolean = AtomicBoolean(false),
        val fired: AtomicBoolean = AtomicBoolean(false),
        val done: CountDownLatch = CountDownLatch(1),
        val outcome: AtomicReference<Any?> = AtomicReference(null),
        val elapsedMs: AtomicLong = AtomicLong(0L),
        val ttfbMs: AtomicLong = AtomicLong(-1L),
        val permHttpCode: AtomicInteger = AtomicInteger(0),
        @Volatile var backupBase: String? = null,
        @Volatile var timerFuture: java.util.concurrent.ScheduledFuture<*>? = null
    )

    constructor(
        expectedLen: Int,
        isPrefetch: Boolean = false,
        bufferPool: FragmentBufferPool? = null
    ) : this(
        initialBuffer = null,
        expectedLen = expectedLen,
        initialPublished = 0,
        initialComplete = false,
        isPrefetch = isPrefetch,
        bufferPool = bufferPool,
        initialOwners = 1,
        initialReaders = 0
    )

    companion object {
        fun completed(bytes: ByteArray): ProgressiveSegment =
            ProgressiveSegment(
                initialBuffer = RefCountedBuffer(bytes, null),
                expectedLen = bytes.size,
                initialPublished = bytes.size,
                initialComplete = true,
                isPrefetch = false,
                initialOwners = 1,
                initialReaders = 0
            )

        /** Adopts an already-retained [RefCountedBuffer] for a single reader (released on [detachReader]). */
        fun completedRetained(buf: RefCountedBuffer): ProgressiveSegment =
            ProgressiveSegment(
                initialBuffer = buf,
                expectedLen = buf.bytes.size,
                initialPublished = buf.bytes.size,
                initialComplete = true,
                isPrefetch = false,
                initialOwners = 1,
                initialReaders = 1
            )
    }

    val isComplete: Boolean get() = complete
    val isFailed: Boolean get() = failed
    val availableBytes: Int get() = publishedLen
    val activeReaderCount: Int get() = readers.get()

    /** Attaches a reader reference. Returns `false` if this segment was already released or terminally failed. */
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
        releaseOwner()
    }

    /** Releases the loader's ownership ref (called once in the loader thread's `finally` block). */
    fun finishLoader() {
        queuedAction = null
        synchronized(lock) {
            if (loaderFinished) return
            loaderFinished = true
            releaseOwnerLocked()
        }
    }

    private fun releaseOwner() {
        synchronized(lock) {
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

    /** Returns a retained reference to the backing buffer for insertion into [PooledByteLruCache]. */
    fun retainBufferForCache(): RefCountedBuffer? {
        synchronized(lock) {
            val buf = _buffer ?: return null
            return if (buf.retain()) buf else null
        }
    }

    /**
     * Promotes an in-flight prefetch segment so seek/window changes never cancel it.
     * Returns `true` strictly on the first transition from background prefetch to urgent.
     */
    fun promoteToUrgent(): Boolean {
        synchronized(lock) {
            if (failed) return false
            cancelled = false
            isUrgent = true
            isWarmUpPrefetch = false
            isTailMoovPrefetch = false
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
        val rescueFuture: java.util.concurrent.ScheduledFuture<*>?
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

    /**
     * Advances [publishedLen] after writing directly into [data] starting at [publishedLen]
     * (zero-copy single-writer fast path). Uses an exact-goal Dekker [minWaiterGoal] check so
     * streaming skips monitor acquisition and futex wakeups until a reader's requested offset arrives.
     */
    fun advancePublished(newEnd: Int) {
        val clamped = minOf(newEnd, expectedLen)
        if (clamped <= publishedLen || complete || failed) return
        // Single-writer volatile store; Dekker-paired with volatile store to minWaiterGoal in awaitAtLeast.
        publishedLen = clamped
        if (clamped >= minWaiterGoal) {
            synchronized(lock) {
                minWaiterGoal = Int.MAX_VALUE
                lock.notifyAll()
            }
        }
    }

    /** Publishes bytes from [src] covering logical range `[streamOffset, streamOffset + count)`. */
    fun publish(src: ByteArray, srcOffset: Int, count: Int, streamOffset: Int) {
        if (count <= 0) return
        val clampedEnd = minOf(streamOffset + count, expectedLen)
        if (clampedEnd <= publishedLen) return
        synchronized(lock) {
            if (complete || failed || released) return
            val cur = publishedLen
            if (clampedEnd <= cur) return
            val dst = (_buffer ?: allocateBufferLocked()).bytes
            val copyStartStream = maxOf(streamOffset, cur)
            val skipInSrc = copyStartStream - streamOffset
            val copyLen = clampedEnd - copyStartStream
            System.arraycopy(src, srcOffset + skipInSrc, dst, copyStartStream, copyLen)
            publishedLen = clampedEnd
            if (clampedEnd >= minWaiterGoal) {
                minWaiterGoal = Int.MAX_VALUE
                lock.notifyAll()
            }
        }
    }

    /** Zero-copy handoff when a completed immutable buffer is already present in LRU cache. */
    fun publishCompleted(existingBytes: ByteArray): Boolean =
        publishCompletedBuffer(RefCountedBuffer(existingBytes, null))

    /** Zero-copy handoff adopting an already-retained [RefCountedBuffer]. */
    fun publishCompletedBuffer(existingBuf: RefCountedBuffer): Boolean {
        val existingBytes = existingBuf.bytes
        if (existingBytes.size != expectedLen) {
            publish(existingBytes, 0, existingBytes.size, 0)
            existingBuf.release()
            return markComplete()
        }
        synchronized(lock) {
            if (failed || released) {
                existingBuf.release()
                return false
            }
            if (complete) {
                existingBuf.release()
                return true
            }
            val old = _buffer
            _buffer = existingBuf
            old?.release()
            publishedLen = expectedLen
            complete = true
            activeCall = null
            secondaryCall = null
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
            return true
        }
    }

    fun markComplete(): Boolean {
        synchronized(lock) {
            if (failed || publishedLen != expectedLen) return false
            complete = true
            activeCall = null
            secondaryCall = null
            minWaiterGoal = Int.MAX_VALUE
            lock.notifyAll()
            return true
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

    fun awaitAtLeast(targetBytes: Int, timeoutMs: Long = 45_000L): Int {
        val goal = targetBytes.coerceIn(0, expectedLen)
        if (publishedLen >= goal || complete || failed) return publishedLen
        val deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxOf(0L, timeoutMs))
        synchronized(lock) {
            while (publishedLen < goal && !complete && !failed) {
                if (goal < minWaiterGoal) {
                    minWaiterGoal = goal
                }
                // Dekker barrier: re-read volatile publishedLen AFTER volatile store to minWaiterGoal.
                if (publishedLen >= goal || complete || failed) break
                val remainingNs = deadlineNs - System.nanoTime()
                if (remainingNs <= 0L) break
                val waitMs = (remainingNs + 999_999L) / 1_000_000L
                try {
                    lock.wait(waitMs)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    throw InterruptedIOException("Hydrax segment wait interrupted")
                }
            }
            return publishedLen
        }
    }

    fun awaitMoreThan(pos: Int, timeoutMs: Long = 45_000L): Int {
        if (pos >= expectedLen) return expectedLen
        if (publishedLen > pos || complete || failed) return publishedLen
        return awaitAtLeast(pos + 1, timeoutMs)
    }
}

/** Pure-Kotlin LRU byte cache (bounded by total byte size rather than entry count). */
internal class ByteLruCache(private val maxBytes: Long) {
    private val map = LinkedHashMap<String, ByteArray>(32, 0.75f, true)
    private var bytes = 0L

    @Synchronized fun get(key: String): ByteArray? = map[key]
    @Synchronized fun contains(key: String): Boolean = map.containsKey(key)
    @Synchronized fun currentBytes(): Long = bytes
    @Synchronized fun evictNotMatchingPrefix(prefix: String): Int {
        var removed = 0
        val iter = map.entries.iterator()
        while (iter.hasNext()) {
            val e = iter.next()
            if (!e.key.startsWith(prefix)) {
                bytes -= e.value.size
                iter.remove()
                removed++
            }
        }
        return removed
    }

    @Synchronized fun put(key: String, value: ByteArray) {
        map.put(key, value)?.let { bytes -= it.size }
        bytes += value.size
        trimToMaxBytesLocked(maxBytes, keepKey = key)
    }

    @Synchronized fun trimToMaxBytes(targetBytes: Long) {
        trimToMaxBytesLocked(maxOf(0L, targetBytes), keepKey = null)
    }

    private fun trimToMaxBytesLocked(limit: Long, keepKey: String?) {
        val iter = map.entries.iterator()
        while (bytes > limit && iter.hasNext()) {
            val e = iter.next()
            if (e.key == keepKey && map.size == 1) break
            if (e.key == keepKey) continue
            bytes -= e.value.size
            iter.remove()
        }
    }
}

/**
 * Dynamic JVM heap + Linux/Android `/proc/meminfo` (physical RAM & zRAM swap) pressure guard
 * shared by HY and FE streaming engines.
 * Allows maximum aggressive caching/prefetching when headroom is plentiful (e.g. TCL 2.4 GB TV
 * healthy steady state: 667 MB MemAvailable, 285 MB zRAM free -> NORMAL) while self-throttling
 * & trimming caches gracefully BEFORE kswapd thrashing stutters video or LMKD kills CloudStream.
 */
internal object MemoryPressureGuard {
    internal enum class PressureLevel { NORMAL, ELEVATED, CRITICAL }

    internal data class ProcMemInfo(
        val memTotalKb: Long,
        val memAvailableKb: Long,
        val swapTotalKb: Long,
        val swapFreeKb: Long
    )

    private const val CHECK_INTERVAL_MS = 500L
    private const val SYS_MEM_CHECK_INTERVAL_MS = 2_500L
    private const val KB_PER_MB = 1024L

    @Volatile private var lastCheckMs = 0L
    @Volatile private var cachedLevel = PressureLevel.NORMAL
    @Volatile private var lastSysCheckMs = 0L
    @Volatile private var cachedSysMemInfo: ProcMemInfo? = null
    @Volatile private var procMemInfoUnavailable = false
    @Volatile private var cachedTotalRamMb: Long = -1L

    internal fun assess(maxMemBytes: Long, usedMemBytes: Long): PressureLevel {
        if (maxMemBytes <= 0L) return PressureLevel.NORMAL
        val clampedUsed = usedMemBytes.coerceIn(0L, maxMemBytes)
        val freeRatio = (maxMemBytes - clampedUsed).toDouble() / maxMemBytes.toDouble()
        return when {
            freeRatio >= 0.22 -> PressureLevel.NORMAL
            freeRatio >= 0.14 -> PressureLevel.ELEVATED
            else -> PressureLevel.CRITICAL
        }
    }

    internal fun isSevereRatio(maxMemBytes: Long, usedMemBytes: Long): Boolean {
        if (maxMemBytes <= 0L) return false
        val clampedUsed = usedMemBytes.coerceIn(0L, maxMemBytes)
        val freeRatio = (maxMemBytes - clampedUsed).toDouble() / maxMemBytes.toDouble()
        return freeRatio < 0.09
    }

    /** Zero-regex parser for Linux/Android `/proc/meminfo` (`MemTotal`, `MemAvailable`, `SwapTotal`, `SwapFree`). */
    internal fun parseProcMemInfo(content: String): ProcMemInfo? {
        var memTotal = -1L
        var memAvailable = -1L
        var memFree = -1L
        var cached = -1L
        var buffers = -1L
        var swapTotal = 0L
        var swapFree = 0L

        fun extractKb(line: String, prefixLen: Int): Long {
            var i = prefixLen
            val n = line.length
            while (i < n && (line[i] == ' ' || line[i] == '\t')) i++
            var value = 0L
            var sawDigit = false
            while (i < n && line[i] in '0'..'9') {
                value = value * 10L + (line[i] - '0')
                sawDigit = true
                i++
            }
            return if (sawDigit) value else -1L
        }

        for (line in content.lineSequence()) {
            when {
                line.startsWith("MemTotal:") -> memTotal = extractKb(line, 9)
                line.startsWith("MemAvailable:") -> memAvailable = extractKb(line, 13)
                line.startsWith("MemFree:") -> memFree = extractKb(line, 8)
                line.startsWith("Cached:") -> cached = extractKb(line, 7)
                line.startsWith("Buffers:") -> buffers = extractKb(line, 8)
                line.startsWith("SwapTotal:") -> {
                    val v = extractKb(line, 10)
                    if (v >= 0L) swapTotal = v
                }
                line.startsWith("SwapFree:") -> {
                    val v = extractKb(line, 9)
                    if (v >= 0L) swapFree = v
                }
            }
        }
        if (memTotal <= 0L) return null
        // Kernel < 3.14 fallback if MemAvailable is absent: approximate from MemFree + Buffers + Cached.
        val effectiveAvail = if (memAvailable >= 0L) {
            memAvailable
        } else if (memFree >= 0L) {
            memFree + maxOf(0L, buffers) + maxOf(0L, cached)
        } else {
            return null
        }
        return ProcMemInfo(
            memTotalKb = memTotal,
            memAvailableKb = effectiveAvail.coerceAtMost(memTotal),
            swapTotalKb = swapTotal,
            swapFreeKb = swapFree.coerceAtMost(swapTotal)
        )
    }

    /**
     * Classifies Linux/Android OS physical RAM + zRAM swap pressure.
     * Calibrated for 2.4 GB Android TV (e.g. TCL TV steady state: 2,393 MB total, 667 MB available,
     * 610/895 MB zRAM used -> NORMAL; tight headroom or nearly full zRAM -> ELEVATED/CRITICAL).
     */
    internal fun assessSystemMemory(info: ProcMemInfo?): PressureLevel {
        if (info == null || info.memTotalKb <= 0L) return PressureLevel.NORMAL
        val totalMb = info.memTotalKb / KB_PER_MB
        val availMb = info.memAvailableKb / KB_PER_MB
        val swapTotalMb = info.swapTotalKb / KB_PER_MB
        val swapFreeMb = info.swapFreeKb / KB_PER_MB

        val criticalAvailMb = minOf(180L, maxOf(96L, (totalMb * 8L) / 100L))
        val elevatedAvailMb = minOf(320L, maxOf(150L, (totalMb * 14L) / 100L))
        val zramCritical = swapTotalMb >= 256L && swapFreeMb < 64L && availMb < 300L
        val zramElevated = swapTotalMb >= 256L && swapFreeMb < 140L && availMb < 450L

        return when {
            availMb < criticalAvailMb || zramCritical -> PressureLevel.CRITICAL
            availMb < elevatedAvailMb || zramElevated -> PressureLevel.ELEVATED
            else -> PressureLevel.NORMAL
        }
    }

    internal fun isSevereSystemMemory(info: ProcMemInfo?): Boolean {
        if (info == null || info.memTotalKb <= 0L) return false
        val totalMb = info.memTotalKb / KB_PER_MB
        val availMb = info.memAvailableKb / KB_PER_MB
        val swapTotalMb = info.swapTotalKb / KB_PER_MB
        val swapFreeMb = info.swapFreeKb / KB_PER_MB
        val severeAvailMb = minOf(110L, maxOf(64L, (totalMb * 5L) / 100L))
        val severeZram = swapTotalMb >= 256L && swapFreeMb < 32L && availMb < 200L
        return availMb < severeAvailMb || severeZram
    }

    internal fun combineLevels(a: PressureLevel, b: PressureLevel): PressureLevel =
        if (a.ordinal >= b.ordinal) a else b

    private fun readSystemMemInfo(nowMs: Long = System.currentTimeMillis()): ProcMemInfo? {
        if (procMemInfoUnavailable) return null
        if (nowMs - lastSysCheckMs < SYS_MEM_CHECK_INTERVAL_MS && lastSysCheckMs > 0L) {
            return cachedSysMemInfo
        }
        lastSysCheckMs = nowMs
        val file = java.io.File("/proc/meminfo")
        if (!file.exists() || !file.canRead()) {
            procMemInfoUnavailable = true
            return null
        }
        val parsed = runCatching {
            val sb = StringBuilder(1024)
            file.bufferedReader().use { reader ->
                var lines = 0
                var seenTotal = false
                var seenAvail = false
                var seenSwapTotal = false
                var seenSwapFree = false
                while (lines < 64) {
                    val line = reader.readLine() ?: break
                    sb.append(line).append('\n')
                    when {
                        line.startsWith("MemTotal:") -> seenTotal = true
                        line.startsWith("MemAvailable:") -> seenAvail = true
                        line.startsWith("SwapTotal:") -> seenSwapTotal = true
                        line.startsWith("SwapFree:") -> seenSwapFree = true
                    }
                    lines++
                    if (seenTotal && seenAvail && seenSwapTotal && seenSwapFree) break
                }
            }
            parseProcMemInfo(sb.toString())
        }.getOrNull()
        cachedSysMemInfo = parsed
        if (parsed != null && cachedTotalRamMb <= 0L) {
            cachedTotalRamMb = parsed.memTotalKb / KB_PER_MB
        }
        return parsed
    }

    /** Returns device total physical RAM in MiB from `/proc/meminfo`, or `0L` if unavailable (e.g. Windows JVM). */
    fun totalSystemRamMb(): Long {
        val cached = cachedTotalRamMb
        if (cached >= 0L) return cached
        val info = readSystemMemInfo()
        val total = info?.let { it.memTotalKb / KB_PER_MB } ?: 0L
        cachedTotalRamMb = total
        return total
    }

    /**
     * Maps Android `ComponentCallbacks2.TRIM_MEMORY_*` levels to the fraction of cache budget
     * to retain (`0.0` = clear all, `0.25`/`0.50` = shrink LRU, `null` = no action needed).
     */
    internal fun trimRatioForSystemLevel(level: Int): Double? = when {
        level >= 80 -> 0.0   // TRIM_MEMORY_COMPLETE
        level >= 40 -> 0.25  // TRIM_MEMORY_BACKGROUND / TRIM_MEMORY_MODERATE
        level >= 20 -> 0.50  // TRIM_MEMORY_UI_HIDDEN
        level >= 15 -> 0.25  // TRIM_MEMORY_RUNNING_CRITICAL
        level >= 10 -> 0.50  // TRIM_MEMORY_RUNNING_LOW
        else -> null
    }

    fun isSevereNow(): Boolean {
        val rt = Runtime.getRuntime()
        val used = rt.totalMemory() - rt.freeMemory()
        if (isSevereRatio(rt.maxMemory(), used)) return true
        return isSevereSystemMemory(readSystemMemInfo())
    }

    fun currentLevel(): PressureLevel {
        val now = System.currentTimeMillis()
        if (now - lastCheckMs < CHECK_INTERVAL_MS) return cachedLevel
        lastCheckMs = now
        val rt = Runtime.getRuntime()
        val used = rt.totalMemory() - rt.freeMemory()
        val heapLevel = assess(rt.maxMemory(), used)
        val sysLevel = assessSystemMemory(readSystemMemInfo(now))
        val level = combineLevels(heapLevel, sysLevel)
        cachedLevel = level
        return level
    }
}

/**
 * Pure helper shared by HY and FE read loops to detect mid-stream zombie/throttled connections
 * that deliver a tiny initial trickle (defeating TTFB hedging & readTimeout) while stalling playback.
 */
internal fun isTrickleStalled(
    elapsedMs: Long,
    bytesReadInAttempt: Long,
    totalRead: Int,
    expectedLen: Int
): Boolean {
    if (elapsedMs < 3_500L) return false
    if (expectedLen - totalRead <= 256 * 1024) return false // Almost finished; let it complete.
    val bytesPerSec = (bytesReadInAttempt * 1000L) / elapsedMs
    return bytesPerSec < 96L * 1024L // < 96 KiB/s (< 0.77 Mbps) -> clear throttled/zombie socket
}

/**
 * Ref-counted LRU byte cache backed by [RefCountedBuffer].
 * Retains on `getRetained()` / `put()` and releases on overwrite/eviction/clear so evicted
 * 2 MiB arrays recycle straight into [FragmentBufferPool] once active readers finish.
 */
internal class PooledByteLruCache(private val maxBytes: Long) {
    private val map = LinkedHashMap<String, RefCountedBuffer>(32, 0.75f, true)
    private var bytes = 0L

    @Synchronized
    fun getRetained(key: String): RefCountedBuffer? {
        val hit = map[key] ?: return null
        return if (hit.retain()) hit else null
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
                bytes -= e.value.bytes.size
                e.value.release()
                iter.remove()
                removed++
            }
        }
        return removed
    }

    @Synchronized
    fun clear() {
        for (buf in map.values) {
            buf.release()
        }
        map.clear()
        bytes = 0L
    }

    /** Stores an ALREADY-RETAINED [RefCountedBuffer] (caller transfers 1 ref to the cache). */
    @Synchronized
    fun putRetained(key: String, value: RefCountedBuffer) {
        map.put(key, value)?.let { old ->
            bytes -= old.bytes.size
            old.release()
        }
        bytes += value.bytes.size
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
            bytes -= e.value.bytes.size
            e.value.release()
            iter.remove()
        }
    }
}

/**
 * Lightweight EWMA throughput & 4-tier adaptive prefetch calculator.
 * Pure Kotlin so it is directly unit-testable on the JVM.
 */
internal class AdaptivePrefetchController(
    private val minAhead: Int = 2,
    private val defaultAhead: Int = 4,
    private val maxAhead: Int = 6
) {
    @Volatile private var ewmaBytesPerSec: Double = 0.0

    @Synchronized
    fun recordTransfer(bytes: Long, durationMs: Long) {
        if (bytes <= 0L || durationMs <= 0L) return
        val sample = (bytes.toDouble() * 1000.0) / durationMs.toDouble()
        ewmaBytesPerSec = if (ewmaBytesPerSec <= 0.0) {
            sample
        } else {
            ewmaBytesPerSec * 0.65 + sample * 0.35
        }
    }

    fun currentAhead(): Int {
        val bps = ewmaBytesPerSec
        val highAhead = maxOf(defaultAhead, maxAhead - 1)
        return when {
            bps <= 0.0 -> defaultAhead
            bps < 1_500_000.0 -> minAhead       // < 1.5 MB/s: protect foreground segment
            bps < 4_000_000.0 -> defaultAhead   // 1.5–4 MB/s: balanced buffer
            bps < 8_000_000.0 -> highAhead      // 4–8 MB/s: expanded lookahead
            else -> maxAhead                     // >= 8 MB/s: full lookahead for instant seeking
        }
    }

    fun estimatedBytesPerSec(): Double = ewmaBytesPerSec
}

/**
 * Pure-Kotlin CDN host health & failover selector.
 * Tracks consecutive errors + throughput-normalized EWMA latency (ms per MiB) so dead or
 * throttled Abyss domains are bypassed, tiny tail segments do not skew speed rankings, and
 * untried backup mirrors are explored when known mirrors are slow.
 */
internal class HostHealthTracker {
    private class Stats(
        @Volatile var consecutiveFailures: Int = 0,
        @Volatile var lastFailureMs: Long = 0L,
        @Volatile var ewmaMsPerMiB: Double = 0.0,
        @Volatile var ewmaTtfbMs: Double = 0.0
    )

    private val statsMap = ConcurrentHashMap<String, Stats>()
    private val failureCooldownMs = 30_000L

    private companion object {
        const val MAX_TRACKED_HOSTS = 128
        const val ONE_MIB = 1_048_576.0
        // Baseline score assigned to untried mirrors: slower than a fast (<2s/MiB) mirror,
        // faster than a throttled (>2s/MiB, <512 KB/s) mirror so slow primary hosts trigger exploration.
        const val UNTRIED_BASELINE_MS_PER_MIB = 2_000.0
        const val MIN_HEDGE_DELAY_MS = 1_200L
        const val DEFAULT_HEDGE_DELAY_MS = 1_600L
        const val MAX_HEDGE_DELAY_MS = 2_500L
        const val MIN_TTFB_HEDGE_DELAY_MS = 550L
        const val MAX_TTFB_HEDGE_DELAY_MS = 2_200L
    }

    private fun statsFor(baseUrl: String): Stats {
        statsMap[baseUrl]?.let { return it }
        if (statsMap.size >= MAX_TRACKED_HOSTS) {
            val now = System.currentTimeMillis()
            // Evict expired failure-only or arbitrary oldest entries to stay strictly bounded.
            val iter = statsMap.entries.iterator()
            var removed = 0
            while (iter.hasNext() && removed < 32) {
                val e = iter.next()
                val s = e.value
                if (s.consecutiveFailures == 0 || now - s.lastFailureMs >= failureCooldownMs) {
                    iter.remove()
                    removed++
                }
            }
            if (statsMap.size >= MAX_TRACKED_HOSTS) statsMap.clear()
        }
        return Stats().let { statsMap.putIfAbsent(baseUrl, it) ?: it }
    }

    /** Backward-compatible overload assuming a standard 2 MiB fragment. */
    fun recordSuccess(baseUrl: String, durationMs: Long) {
        recordSuccess(baseUrl, HydraxPure.FRAGMENT_SIZE, durationMs, ttfbMs = -1L)
    }

    fun recordSuccess(baseUrl: String, bytes: Long, durationMs: Long) {
        recordSuccess(baseUrl, bytes, durationMs, ttfbMs = -1L)
    }

    fun recordSuccess(baseUrl: String, bytes: Long, durationMs: Long, ttfbMs: Long) {
        val s = statsFor(baseUrl)
        s.consecutiveFailures = 0
        if (bytes > 0L && durationMs > 0L) {
            val sampleMsPerMiB = (durationMs.toDouble() * ONE_MIB) / bytes.toDouble()
            val prev = s.ewmaMsPerMiB
            s.ewmaMsPerMiB = if (prev <= 0.0) sampleMsPerMiB else prev * 0.7 + sampleMsPerMiB * 0.3
        }
        if (ttfbMs > 0L) {
            val sampleTtfb = ttfbMs.toDouble()
            val prevTtfb = s.ewmaTtfbMs
            s.ewmaTtfbMs = if (prevTtfb <= 0.0) sampleTtfb else prevTtfb * 0.7 + sampleTtfb * 0.3
        }
    }

    fun recordFailure(baseUrl: String, nowMs: Long = System.currentTimeMillis()) {
        val s = statsFor(baseUrl)
        s.consecutiveFailures = minOf(s.consecutiveFailures + 1, 10)
        s.lastFailureMs = nowMs
    }

    /**
     * Computes adaptive hedged-failover delay before speculatively racing a backup mirror/socket
     * on an urgent segment whose primary has delivered 0 bytes so far.
     * Uses measured TTFB EWMA (sub-second 550ms floor on fast CDNs) when available; otherwise
     * falls back to throughput-derived budget `[1.2s, 2.5s]`.
     */
    fun computeHedgeDelayMs(primaryBaseUrl: String): Long {
        val s = statsMap[primaryBaseUrl] ?: return DEFAULT_HEDGE_DELAY_MS
        val ttfb = s.ewmaTtfbMs
        if (ttfb > 0.0) {
            return (ttfb * 3.0).toLong().coerceIn(MIN_TTFB_HEDGE_DELAY_MS, MAX_TTFB_HEDGE_DELAY_MS)
        }
        val msPerMiB = s.ewmaMsPerMiB
        if (msPerMiB <= 0.0) return DEFAULT_HEDGE_DELAY_MS
        // Estimate TTFB+first-chunk budget from observed host speed, clamped to [1.2s, 2.5s].
        return (msPerMiB * 1.4).toLong().coerceIn(MIN_HEDGE_DELAY_MS, MAX_HEDGE_DELAY_MS)
    }

    /** Orders candidate base URLs: healthy & fastest (ms/MiB) first, cooling down failed hosts last. */
    fun orderCandidates(candidates: List<String>, nowMs: Long = System.currentTimeMillis()): List<String> {
        if (candidates.size <= 1) return candidates
        return candidates.withIndex().sortedWith(
            compareBy<IndexedValue<String>> { (_, url) ->
                val s = statsMap[url]
                if (s != null && s.consecutiveFailures > 0 && nowMs - s.lastFailureMs < failureCooldownMs) {
                    s.consecutiveFailures
                } else {
                    0
                }
            }.thenBy { (_, url) ->
                val s = statsMap[url]
                if (s != null && s.ewmaMsPerMiB > 0.0) s.ewmaMsPerMiB else UNTRIED_BASELINE_MS_PER_MIB
            }.thenBy { (idx, _) -> idx }
        ).map { it.value }
    }

    /**
     * Multi-mirror striping selector for parallel background prefetches:
     * distributes prefetches across all healthy mirrors within 2x of the fastest mirror's speed
     * (plus untried healthy mirrors) to multiply aggregate bandwidth and continuously measure mirrors.
     */
    fun pickPrefetchMirror(
        orderedCandidates: List<String>,
        prefetchOffset: Int,
        nowMs: Long = System.currentTimeMillis()
    ): String {
        if (orderedCandidates.size <= 1) return orderedCandidates.first()
        val fastestUrl = orderedCandidates.first()
        val fastestSpeed = statsMap[fastestUrl]?.ewmaMsPerMiB?.takeIf { it > 0.0 }
            ?: UNTRIED_BASELINE_MS_PER_MIB
        val eligible = ArrayList<String>(orderedCandidates.size)
        for (url in orderedCandidates) {
            val s = statsMap[url]
            val coolingDown = s != null && s.consecutiveFailures > 0 && nowMs - s.lastFailureMs < failureCooldownMs
            if (coolingDown) continue
            val speed = s?.ewmaMsPerMiB ?: 0.0
            if (speed <= 0.0 || speed <= fastestSpeed * 2.0) {
                eligible.add(url)
            }
        }
        if (eligible.isEmpty()) return fastestUrl
        val slot = (maxOf(1, prefetchOffset) - 1) % eligible.size
        return eligible[slot]
    }
}

/**
 * Pure-Kotlin helpers for Hydrax URL parsing, Range parsing, and MP4 header correction.
 * Extracted so JVM unit tests run without Android / Robolectric.
 */
internal object HydraxPure {
    const val FRAGMENT_SIZE = 2097152L // 2 MiB, must match server-side chunking
    const val MAX_PLAUSIBLE_EXTRA_BYTES = 1_000_000L

    val HY_HOSTS = listOf(
        "abysscdn.com", "abyssplayer.com",
        "playhydrax.com", "zplayer.io",
        "short.ink", "short.icu"
    )

    private val RANGE_REGEX = Regex("""bytes=(\d*)-(\d*)""")

    private const val FOURCC_STCO = 0x7374636F // "stco"
    private const val FOURCC_CO64 = 0x636F3634 // "co64"

    private fun isContainerFourCC(fourCC: Int): Boolean = when (fourCC) {
        0x7472616B, // trak
        0x6D646961, // mdia
        0x6D696E66, // minf
        0x7374626C, // stbl
        0x64696E66, // dinf
        0x65647473, // edts
        0x75647461, // udta
        0x6D766578  // mvex
        -> true
        else -> false
    }

    internal data class MemoryProfile(
        val cacheMaxBytes: Long,
        val poolMaxSpareBuffers: Int,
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
     * Caps JVM heap tier by physical system RAM (when known from `/proc/meminfo`) so `largeHeap="true"`
     * on a 2.4 GB Android TV (e.g. TCL 2,393 MB RAM, 512 MB largeHeap) never pushes 44–72 MB of
     * incompressible video bytes into zRAM.
     */
    internal fun effectiveHeapMbForSystemRam(heapMb: Long, totalSystemRamMb: Long): Long {
        if (totalSystemRamMb <= 0L) return heapMb
        val cap = when {
            totalSystemRamMb <= 1600L -> 192L
            totalSystemRamMb <= 2700L -> 288L
            totalSystemRamMb <= 4200L -> 512L
            else -> Long.MAX_VALUE
        }
        return minOf(heapMb, cap)
    }

    /**
     * Scales segment LRU cache, buffer pool, prefetch depth, and thread pools to device heap,
     * physical RAM (when available), & CPU cores.
     * Paired with [MemoryPressureGuard] so high-headroom devices get deep zero-stutter lookahead
     * while 2–2.4 GB Android TVs avoid zRAM thrashing.
     */
    internal fun computeMemoryProfile(
        heapMb: Long,
        cpuCores: Int,
        totalSystemRamMb: Long = 0L
    ): MemoryProfile {
        val effectiveHeapMb = effectiveHeapMbForSystemRam(heapMb, totalSystemRamMb)
        val safeCores = maxOf(1, cpuCores)
        val midPrefetchThreads = minOf(3, maxOf(2, safeCores / 2))
        val highPrefetchThreads = minOf(4, maxOf(3, safeCores / 2))
        return when {
            effectiveHeapMb <= 192L -> MemoryProfile(
                cacheMaxBytes = 14L * 1024 * 1024,
                poolMaxSpareBuffers = 1,
                prefetchMin = 1,
                prefetchDefault = 2,
                prefetchMax = 4,
                prefetchThreads = 2,
                urgentMaxThreads = 4,
                okHttpMaxIdleConns = 8,
                okHttpMaxRequests = 16,
                okHttpMaxRequestsPerHost = 6
            )
            effectiveHeapMb <= 288L -> MemoryProfile(
                cacheMaxBytes = 26L * 1024 * 1024,
                poolMaxSpareBuffers = 2,
                prefetchMin = 2,
                prefetchDefault = 3,
                prefetchMax = 5,
                prefetchThreads = 3,
                urgentMaxThreads = 4,
                okHttpMaxIdleConns = 12,
                okHttpMaxRequests = 24,
                okHttpMaxRequestsPerHost = 8
            )
            effectiveHeapMb <= 512L -> MemoryProfile(
                cacheMaxBytes = 44L * 1024 * 1024,
                poolMaxSpareBuffers = 3,
                prefetchMin = 2,
                prefetchDefault = 4,
                prefetchMax = 8,
                prefetchThreads = midPrefetchThreads,
                urgentMaxThreads = 6,
                okHttpMaxIdleConns = 14,
                okHttpMaxRequests = 28,
                okHttpMaxRequestsPerHost = 10
            )
            else -> MemoryProfile(
                cacheMaxBytes = 72L * 1024 * 1024,
                poolMaxSpareBuffers = 3,
                prefetchMin = 3,
                prefetchDefault = 5,
                prefetchMax = 10,
                prefetchThreads = highPrefetchThreads,
                urgentMaxThreads = 6,
                okHttpMaxIdleConns = 16,
                okHttpMaxRequests = 36,
                okHttpMaxRequestsPerHost = 12
            )
        }
    }

    fun isHydraxHost(url: String): Boolean {
        val host = extractHostFast(url) ?: return false
        return HY_HOSTS.any { domain ->
            host.equals(domain, ignoreCase = true) || host.endsWith(".$domain", ignoreCase = true)
        }
    }

    fun extractVideoId(url: String): String? {
        val uri = runCatching { URI(url) }.getOrNull() ?: return url
        val host = uri.host ?: return url
        val queryV = uri.rawQuery?.split("&")?.firstNotNullOfOrNull { pair ->
            val parts = pair.split("=", limit = 2)
            if (parts.size == 2 && parts[0] == "v" && parts[1].isNotBlank()) {
                runCatching { URLDecoder.decode(parts[1], "UTF-8") }.getOrDefault(parts[1])
            } else {
                null
            }
        }
        return when {
            host.equals("short.ink", true) || host.endsWith(".short.ink", true) ||
                host.equals("short.icu", true) || host.endsWith(".short.icu", true) ||
                host.equals("abyssplayer.com", true) || host.endsWith(".abyssplayer.com", true) -> {
                val pathId = uri.path?.trimEnd('/')?.substringAfterLast('/')?.takeIf { it.isNotBlank() }
                pathId ?: queryV
            }
            host.equals("abysscdn.com", true) || host.endsWith(".abysscdn.com", true) ||
                host.equals("playhydrax.com", true) || host.endsWith(".playhydrax.com", true) ||
                host.equals("zplayer.io", true) || host.endsWith(".zplayer.io", true) -> queryV
            else -> url
        }
    }

    /** Safely strips optional scheme/path and subdomain prefix (e.g. "https://www.example.com/" -> "example.com"). */
    fun normalizeBaseDomain(domain: String): String {
        val noScheme = domain.trim()
            .substringAfter("://", domain.trim())
            .substringBefore('/')
            .substringBefore('?')
            .substringBefore('#')
            .trim()
            .trimEnd('.')
        return if (noScheme.count { it == '.' } >= 2) noScheme.substringAfter('.') else noScheme
    }

    /** RFC 7233 byte-range parser supporting `bytes=start-end`, `bytes=start-`, and suffix `bytes=-N`. */
    fun parseRange(header: String?, totalSize: Long): Pair<Long, Long> {
        if (totalSize <= 0L) return 0L to -1L
        if (header == null) return 0L to (totalSize - 1)
        val match = RANGE_REGEX.find(header) ?: return 0L to (totalSize - 1)
        val startStr = match.groupValues[1]
        val endStr = match.groupValues[2]
        if (startStr.isEmpty() && endStr.isEmpty()) return 0L to (totalSize - 1)
        if (startStr.isEmpty()) {
            // Suffix byte range: bytes=-N (last N bytes)
            val suffixLen = endStr.toLongOrNull() ?: return 0L to -1L
            if (suffixLen <= 0L) return 0L to -1L
            val start = maxOf(0L, totalSize - suffixLen)
            return start to (totalSize - 1)
        }
        val start = startStr.toLongOrNull() ?: 0L
        val end = if (endStr.isEmpty()) totalSize - 1 else (endStr.toLongOrNull() ?: (totalSize - 1))
        return start to minOf(end, totalSize - 1)
    }

    internal data class Mp4Correction(
        val realTotalSize: Long,
        /** Non-null when 8-byte `mdat` box header is missing on server and must be inserted virtually. */
        val mdatInsertOffset: Long? = null
    )

    internal sealed class DetectionResult {
        data class Corrected(val correction: Mp4Correction) : DetectionResult()
        object NoCorrection : DetectionResult()
        object Incomplete : DetectionResult()
    }

    fun readUInt32BE(data: ByteArray, offset: Int): Long {
        return ((data[offset].toLong() and 0xFF) shl 24) or
            ((data[offset + 1].toLong() and 0xFF) shl 16) or
            ((data[offset + 2].toLong() and 0xFF) shl 8) or
            (data[offset + 3].toLong() and 0xFF)
    }

    fun readUInt64BE(data: ByteArray, offset: Int): Long {
        return (readUInt32BE(data, offset) shl 32) or readUInt32BE(data, offset + 4)
    }

    fun buildMdatHeaderBytes(mdatBoxSizeInVirtualSpace: Long): ByteArray {
        val size = mdatBoxSizeInVirtualSpace
        return byteArrayOf(
            ((size ushr 24) and 0xFF).toByte(),
            ((size ushr 16) and 0xFF).toByte(),
            ((size ushr 8) and 0xFF).toByte(),
            (size and 0xFF).toByte(),
            0x6D, 0x64, 0x61, 0x74 // 'm','d','a','t'
        )
    }

    private fun boxTypeEquals(data: ByteArray, offset: Int, expected: String): Boolean {
        return data[offset].toInt().toChar() == expected[0] &&
            data[offset + 1].toInt().toChar() == expected[1] &&
            data[offset + 2].toInt().toChar() == expected[2] &&
            data[offset + 3].toInt().toChar() == expected[3]
    }

    private fun isPrintableBoxType(data: ByteArray, offset: Int): Boolean {
        for (i in 0 until 4) {
            val b = data[offset + i].toInt() and 0xFF
            if (b !in 0x20..0x7E) return false
        }
        return true
    }

    /**
     * Incrementally detects MP4 totalSize mismatch / missing `mdat` header from a streaming [ProgressiveSegment].
     * Returns as soon as `ftyp + moov` (or `ftyp + mdat` header) arrives — typically 50–300 KB instead
     * of blocking for the entire 2 MiB segment 0.
     */
    fun detectCorrectTotalSize(
        declaredTotalSize: Long,
        seg0: ProgressiveSegment,
        timeoutMs: Long = 45_000L,
        onWarn: ((String) -> Unit)? = null
    ): DetectionResult {
        return try {
            val needFirst = minOf(32, seg0.expectedLen)
            val firstAvail = seg0.awaitAtLeast(needFirst, timeoutMs)
            if (firstAvail < needFirst && !seg0.isComplete) {
                return DetectionResult.Incomplete
            }
            if (firstAvail < 32) {
                return DetectionResult.NoCorrection
            }
            val data = seg0.data
            if (!boxTypeEquals(data, 4, "ftyp")) return DetectionResult.NoCorrection
            val ftypSize = readUInt32BE(data, 0)
            if (ftypSize < 8L || ftypSize > seg0.expectedLen.toLong()) return DetectionResult.NoCorrection

            var offset = ftypSize.toInt()
            var mdatHeaderOffset = -1L
            var mdatDeclaredSize = -1L
            var mdatHasLargeSize = false
            var moovBoxStart = -1
            var moovBoxEnd = -1

            while (offset + 8 <= seg0.expectedLen) {
                val avail = seg0.awaitAtLeast(offset + 8, timeoutMs)
                if (avail < offset + 8) {
                    return if (seg0.isFailed || !seg0.isComplete) DetectionResult.Incomplete else DetectionResult.NoCorrection
                }
                val boxSize32 = readUInt32BE(data, offset)
                if (boxTypeEquals(data, offset + 4, "mdat")) {
                    mdatHeaderOffset = offset.toLong()
                    if (boxSize32 == 0L) {
                        // Box extends to EOF -> valid normal MP4
                        return DetectionResult.NoCorrection
                    }
                    if (boxSize32 == 1L) {
                        if (offset + 16 > seg0.expectedLen) return DetectionResult.NoCorrection
                        val largeAvail = seg0.awaitAtLeast(offset + 16, timeoutMs)
                        if (largeAvail < offset + 16) {
                            return if (seg0.isFailed || !seg0.isComplete) DetectionResult.Incomplete else DetectionResult.NoCorrection
                        }
                        mdatDeclaredSize = readUInt64BE(data, offset + 8)
                        mdatHasLargeSize = true
                    } else {
                        mdatDeclaredSize = boxSize32
                    }
                    break
                }

                if (boxSize32 < 8L) {
                    break
                }
                val nextOffset = offset.toLong() + boxSize32
                if (nextOffset > declaredTotalSize || nextOffset > Int.MAX_VALUE.toLong()) {
                    onWarn?.invoke(
                        "detectCorrectTotalSize: box tại offset=$offset khai báo size=$boxSize32 " +
                            "vượt declaredTotalSize=$declaredTotalSize -> dừng quét an toàn"
                    )
                    break
                }
                if (boxTypeEquals(data, offset + 4, "moov")) {
                    moovBoxStart = offset
                    moovBoxEnd = nextOffset.toInt()
                    // Fast exit for giant movie moov (>2 MiB): do not stall waiting for all of seg0.
                    if (nextOffset > seg0.expectedLen.toLong()) {
                        return DetectionResult.NoCorrection
                    }
                }
                offset = nextOffset.toInt()
            }

            val minValidMdatSize = if (mdatHasLargeSize) 16L else 8L
            if (mdatHeaderOffset < 0L || mdatDeclaredSize in 0L..minValidMdatSize) {
                val moovContentStart = if (moovBoxStart >= 0) moovBoxStart + 8 else ftypSize.toInt() + 8
                val moovLimit = if (moovBoxEnd > moovContentStart) moovBoxEnd else offset
                if (moovLimit <= moovContentStart) return DetectionResult.NoCorrection
                val moovTarget = minOf(moovLimit, seg0.expectedLen)
                val moovAvail = seg0.awaitAtLeast(moovTarget, timeoutMs)
                if (moovAvail < moovTarget && (seg0.isFailed || !seg0.isComplete)) {
                    return DetectionResult.Incomplete
                }
                val moovEnd = minOf(moovLimit, moovAvail)
                val fallbackMdatStart = findEarliestChunkOffsetInMoov(data, moovContentStart, moovEnd)
                    ?: return DetectionResult.NoCorrection
                val gap = fallbackMdatStart - offset.toLong()
                if (gap != 8L) {
                    onWarn?.invoke(
                        "detectCorrectTotalSize: khoảng cách cuối moov ($offset) -> stco/co64 ($fallbackMdatStart) = $gap != 8 -> bỏ qua"
                    )
                    return DetectionResult.NoCorrection
                }
                onWarn?.invoke(
                    "detectCorrectTotalSize: thiếu header mdat 8-byte tại offset=$offset -> sẽ chèn header ảo"
                )
                return DetectionResult.Corrected(Mp4Correction(declaredTotalSize + 8L, offset.toLong()))
            }

            val realTotalSize = mdatHeaderOffset + mdatDeclaredSize
            if (realTotalSize == declaredTotalSize) return DetectionResult.NoCorrection
            if (realTotalSize < declaredTotalSize) {
                onWarn?.invoke("detectCorrectTotalSize: realTotalSize=$realTotalSize < declared=$declaredTotalSize -> bỏ qua")
                return DetectionResult.NoCorrection
            }
            if (realTotalSize - declaredTotalSize > MAX_PLAUSIBLE_EXTRA_BYTES) {
                onWarn?.invoke(
                    "detectCorrectTotalSize: realTotalSize=$realTotalSize chênh lệch bất thường so với declared=$declaredTotalSize -> bỏ qua"
                )
                return DetectionResult.NoCorrection
            }
            DetectionResult.Corrected(Mp4Correction(realTotalSize))
        } catch (e: InterruptedIOException) {
            throw e
        } catch (e: Exception) {
            onWarn?.invoke("detectCorrectTotalSize: EXCEPTION: ${e.message}")
            DetectionResult.NoCorrection
        }
    }

    /** Convenience overload for unit tests passing a complete ByteArray. */
    fun detectCorrectTotalSize(declaredTotalSize: Long, seg0: ByteArray): Mp4Correction? {
        return when (val r = detectCorrectTotalSize(declaredTotalSize, ProgressiveSegment.completed(seg0))) {
            is DetectionResult.Corrected -> r.correction
            else -> null
        }
    }

    /**
     * Seek-first exclusive bandwidth decision: on an uncached seek jump (non-sequential miss)
     * that is not already within the final 25% of the segment, defer spawning competing background
     * prefetches until the urgent seek segment hits its midpoint/completion — giving the seek
     * target 100% of Wi-Fi/CDN bandwidth and spawning 0 wasted sockets during rapid scrubbing.
     */
    fun shouldDeferLookaheadOnMiss(
        isCacheHit: Boolean,
        isSequentialStep: Boolean,
        posInSeg: Int,
        fragmentSize: Long = FRAGMENT_SIZE
    ): Boolean {
        if (isCacheHit || isSequentialStep) return false
        return posInSeg.toLong() < (fragmentSize * 3L) / 4L
    }

    /**
     * Non-blocking inspection of already-buffered bytes in [seg0]: returns the end offset of
     * `[ftyp + ... + moov]` when a faststart `moov` box fits within [maxPrefixBytes] (default 512 KiB).
     * Pinning this small prefix lets ExoPlayer resume/reload at 0ms even after seg0 is evicted from LRU.
     */
    fun findMoovPrefixEnd(seg0: ProgressiveSegment, maxPrefixBytes: Int = 512 * 1024): Int? {
        val avail = seg0.availableBytes
        if (avail < 32 || !seg0.isBufferAllocated) return null
        val data = seg0.data
        if (!boxTypeEquals(data, 4, "ftyp")) return null
        val ftypSize = readUInt32BE(data, 0)
        if (ftypSize < 8L || ftypSize > avail.toLong()) return null

        var offset = ftypSize.toInt()
        while (offset + 8 <= avail && offset < maxPrefixBytes) {
            val boxSize = readUInt32BE(data, offset)
            if (boxSize < 8L || boxSize > maxPrefixBytes.toLong()) return null
            val nextEnd = offset.toLong() + boxSize
            if (nextEnd > maxPrefixBytes.toLong() || nextEnd > avail.toLong()) return null
            if (boxTypeEquals(data, offset + 4, "moov")) {
                return nextEnd.toInt()
            }
            if (boxTypeEquals(data, offset + 4, "mdat")) return null
            offset = nextEnd.toInt()
        }
        return null
    }

    /**
     * Detects non-faststart MP4 files (`ftyp -> ... -> mdat -> moov` at tail) from already-buffered
     * bytes of [seg0]. Returns the byte offset where the tail `moov` starts (`mdatEnd`) when it
     * resides beyond segment 0 so we can speculatively prefetch the tail `moov` before ExoPlayer
     * issues its second Range request (eliminates a full startup RTT on non-faststart videos).
     */
    fun findNonFaststartMoovOffset(seg0: ProgressiveSegment, declaredTotalSize: Long): Long? {
        val avail = seg0.availableBytes
        if (avail < 32 || !seg0.isBufferAllocated || declaredTotalSize <= FRAGMENT_SIZE) return null
        val data = seg0.data
        if (!boxTypeEquals(data, 4, "ftyp")) return null
        val ftypSize = readUInt32BE(data, 0)
        if (ftypSize < 8L || ftypSize > avail.toLong()) return null

        var offset = ftypSize.toInt()
        while (offset + 8 <= avail) {
            val boxSize32 = readUInt32BE(data, offset)
            if (boxTypeEquals(data, offset + 4, "moov")) return null // Faststart: moov already at front.
            if (boxTypeEquals(data, offset + 4, "mdat")) {
                val mdatSize = when (boxSize32) {
                    0L -> return null // Extends to EOF.
                    1L -> {
                        if (offset + 16 > avail) return null
                        readUInt64BE(data, offset + 8)
                    }
                    else -> boxSize32
                }
                if (mdatSize < 8L) return null
                val mdatEnd = offset.toLong() + mdatSize
                return if (mdatEnd >= FRAGMENT_SIZE && mdatEnd < declaredTotalSize) mdatEnd else null
            }
            if (boxSize32 < 8L || boxSize32 == 1L) return null
            val nextOffset = offset.toLong() + boxSize32
            if (nextOffset > avail.toLong() || nextOffset > Int.MAX_VALUE.toLong()) return null
            offset = nextOffset.toInt()
        }
        return null
    }

    internal fun findEarliestChunkOffsetInMoov(seg0: ByteArray, moovStartOffset: Int, moovEndOffset: Int): Long? {
        val safeEnd = minOf(moovEndOffset, seg0.size)
        var minOffset: Long? = null

        fun scan(start: Int, end: Int) {
            var scanOffset = start
            while (scanOffset + 8 <= end) {
                val boxSize = readUInt32BE(seg0, scanOffset)
                val nextEnd = scanOffset.toLong() + boxSize
                if (boxSize < 8L || nextEnd > end.toLong()) return
                if (!isPrintableBoxType(seg0, scanOffset + 4)) return
                val fourCC = readUInt32BE(seg0, scanOffset + 4).toInt()

                when {
                    fourCC == FOURCC_STCO -> {
                        if (scanOffset + 16 <= safeEnd) {
                            val entryCount = readUInt32BE(seg0, scanOffset + 12)
                            if (entryCount > 0L && scanOffset + 20 <= safeEnd) {
                                val firstEntry = readUInt32BE(seg0, scanOffset + 16)
                                if (firstEntry > 0L) {
                                    minOffset = minOffset?.let { minOf(it, firstEntry) } ?: firstEntry
                                }
                            }
                        }
                    }
                    fourCC == FOURCC_CO64 -> {
                        if (scanOffset + 16 <= safeEnd) {
                            val entryCount = readUInt32BE(seg0, scanOffset + 12)
                            if (entryCount > 0L && scanOffset + 24 <= safeEnd) {
                                val firstEntry = readUInt64BE(seg0, scanOffset + 16)
                                if (firstEntry > 0L) {
                                    minOffset = minOffset?.let { minOf(it, firstEntry) } ?: firstEntry
                                }
                            }
                        }
                    }
                    isContainerFourCC(fourCC) -> {
                        scan(scanOffset + 8, nextEnd.toInt())
                    }
                }
                scanOffset = nextEnd.toInt()
            }
        }

        scan(moovStartOffset, safeEnd)
        return minOffset
    }
}

private inline fun hyLogD(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.DEBUG)) Log.d(tag, message())
}

private inline fun hyLogW(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.WARN)) Log.w(tag, message())
}

// ===================== Extractor =====================

object HydraxExtractor {

    private const val TAG = "HydraxExtractor"
    const val RELAY_HOST = "hydrax-relay.internal"

    /** Timeout (giây) cho mỗi lần tải trang embed Abyss — khớp ngân sách EPISODE_TIMEOUT_MS (15+8+8+2=33s <= 35s). */
    const val HY_EMBED_TIMEOUT_SEC = 8L

    private const val ABYSS_BASE_URL = "https://abysscdn.com"
    private const val META_TTL_MS = 10 * 60 * 1000L
    private const val MAX_META_CACHE_ENTRIES = 48
    private const val MOBILE_USER_AGENT =
        "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36"

    private val DATAS_REGEX = Regex("""const\s+datas\s*=\s*"([^"]*)"""")
    // Share the single ObjectMapper + KotlinModule reflection cache with Anime47Provider.
    private val mapper get() = sharedJsonMapper

    // CloudflareKiller resolves TLS/anti-bot challenges via WebView when CDN triggers CF.
    private val cloudflareKiller by lazy { CloudflareKiller() }

    fun isHydraxUrl(url: String): Boolean {
        val result = HydraxPure.isHydraxHost(url)
        hyLogD(TAG) { "isHydraxUrl: url=$url -> $result" }
        return result
    }

    // ===================== models =====================

    @JsonIgnoreProperties(ignoreUnknown = true)
    private data class Datas(
        val md5_id: Int? = null,
        val media: String? = null,
        val slug: String? = null,
        val user_id: Int? = null
    )

    @JsonIgnoreProperties(ignoreUnknown = true)
    private data class SourceEntry(
        val label: String? = null,
        val size: Long? = null,
        val sub: String? = null,
        val res_id: Int? = null
    )

    @JsonIgnoreProperties(ignoreUnknown = true)
    private data class Mp4Data(
        val domains: List<String?>? = null,
        val sources: List<SourceEntry?>? = null,
        val slug: String? = null,
        val md5_id: Int? = null
    )

    @JsonIgnoreProperties(ignoreUnknown = true)
    private data class VideoData(val mp4: Mp4Data? = null)

    // ===================== metadata cache + single-flight =====================

    private class CachedMeta(val atMs: Long, val data: Mp4Data)
    private val metaCache = ConcurrentHashMap<String, CachedMeta>()
    private val metaLocks = ConcurrentHashMap<String, RefMutex>()

    private fun evictMetaCacheIfNeeded(now: Long) {
        if (metaCache.size <= MAX_META_CACHE_ENTRIES) return
        metaCache.entries.removeAll { now - it.value.atMs >= META_TTL_MS }
        if (metaCache.size > MAX_META_CACHE_ENTRIES) {
            val oldest = metaCache.entries.sortedBy { it.value.atMs }
                .take(metaCache.size - MAX_META_CACHE_ENTRIES)
            oldest.forEach { metaCache.remove(it.key) }
        }
    }

    private suspend fun fetchMp4Metadata(
        videoId: String,
        referer: String,
        fallbackEmbedUrl: String? = null
    ): Mp4Data? {
        val now = System.currentTimeMillis()
        metaCache[videoId]?.let { if (now - it.atMs < META_TTL_MS) return it.data }

        // Ref-counted single-flight lock prevents split-brain duplicate fetches across concurrent callers.
        return withKeyedMutex(metaLocks, videoId) {
            val nowLocked = System.currentTimeMillis()
            metaCache[videoId]?.let { if (nowLocked - it.atMs < META_TTL_MS) return@withKeyedMutex it.data }

            val primaryEmbedUrl = "$ABYSS_BASE_URL/?v=$videoId"
            val altEmbedUrl = fallbackEmbedUrl?.takeIf {
                !it.equals(primaryEmbedUrl, ignoreCase = true) && HydraxPure.isHydraxHost(it)
            }

            var result: Mp4Data? = null
            for (attempt in 0..1) {
                val targetUrl = if (attempt == 1 && altEmbedUrl != null) altEmbedUrl else primaryEmbedUrl
                val fetch = try {
                    fetchMp4MetadataUncached(videoId, targetUrl, referer)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    hyLogW(TAG) { "fetchMp4Metadata: lần ${attempt + 1} lỗi ($targetUrl): ${e.message}" }
                    FetchMetaResult.RetryableFailure
                }
                when (fetch) {
                    is FetchMetaResult.Success -> {
                        result = fetch.data
                        break
                    }
                    FetchMetaResult.PermanentFailure -> break
                    FetchMetaResult.RetryableFailure -> {
                        if (attempt == 0) delay(200)
                    }
                }
            }
            if (result != null) {
                evictMetaCacheIfNeeded(System.currentTimeMillis())
                metaCache[videoId] = CachedMeta(System.currentTimeMillis(), result)
            }
            result
        }
    }

    private sealed class FetchMetaResult {
        data class Success(val data: Mp4Data) : FetchMetaResult()
        object RetryableFailure : FetchMetaResult()
        object PermanentFailure : FetchMetaResult()
    }

    private suspend fun fetchMp4MetadataUncached(
        videoId: String,
        embedUrl: String,
        referer: String
    ): FetchMetaResult {
        hyLogD(TAG) { "fetchMp4Metadata: videoId=$videoId embedUrl=$embedUrl referer=$referer" }

        val response = app.get(
            embedUrl,
            headers = mapOf(
                "Referer" to referer,
                "User-Agent" to MOBILE_USER_AGENT
            ),
            interceptor = cloudflareKiller,
            timeout = HY_EMBED_TIMEOUT_SEC
        )
        return try {
            hyLogD(TAG) { "fetchMp4Metadata: HTTP code=${response.code} successful=${response.isSuccessful}" }

            if (response.code == 404 || response.code == 410) {
                Log.e(TAG, "fetchMp4Metadata: videoId=$videoId không tồn tại (HTTP ${response.code})")
                return FetchMetaResult.PermanentFailure
            }
            if (!response.isSuccessful) {
                hyLogW(TAG) { "fetchMp4Metadata: HTTP ${response.code} cho videoId=$videoId" }
                return FetchMetaResult.RetryableFailure
            }

            val html = response.text
            if (!html.contains("datas")) {
                Log.e(TAG, "fetchMp4Metadata: không tìm thấy 'datas' trong HTML (len=${html.length}). 250 ký tự đầu: ${html.take(250)}")
                return FetchMetaResult.RetryableFailure
            }

            val encodedDatas = DATAS_REGEX.find(html)?.groupValues?.get(1)
            if (encodedDatas == null) {
                Log.e(TAG, "fetchMp4Metadata: regex không khớp 'datas'. 250 ký tự đầu: ${html.take(250)}")
                return FetchMetaResult.PermanentFailure
            }

            val decodedJson = String(Base64Codec.decode(encodedDatas), Charsets.ISO_8859_1)
            val datas = mapper.readValue(decodedJson, Datas::class.java)
            val encryptedMedia = datas.media
            if (encryptedMedia.isNullOrEmpty()) {
                Log.e(TAG, "fetchMp4Metadata: field 'media' rỗng/null trong datas")
                return FetchMetaResult.PermanentFailure
            }

            val mediaKey = HydraxCrypto.keyForString("${datas.user_id}:${datas.slug}:${datas.md5_id}")
            val decryptedJson = HydraxCrypto.aesCtrDecryptFromIso(encryptedMedia, mediaKey)
            val video = mapper.readValue(decryptedJson, VideoData::class.java)

            val result = video.mp4?.copy(slug = datas.slug, md5_id = datas.md5_id)
            if (result == null) {
                Log.e(TAG, "fetchMp4Metadata: field 'mp4' rỗng/null sau khi giải mã")
                return FetchMetaResult.PermanentFailure
            }
            hyLogD(TAG) { "fetchMp4Metadata: OK domains=${result.domains} sources=${result.sources?.size} md5_id=${result.md5_id}" }
            FetchMetaResult.Success(result)
        } finally {
            runCatching { response.okhttpResponse.close() }
        }
    }

    // ===================== public API =====================

    /**
     * Resolves a HY (Hydrax/Abyss) stream URL into playable [ExtractorLink]s sorted highest quality first.
     * Returned links point at the local relay host; pair with [HydraxInterceptor] via
     * MainAPI.getVideoInterceptor.
     */
    suspend fun getLinks(
        streamUrl: String,
        providerName: String,
        serverName: String?,
        referer: String
    ): List<ExtractorLink> {
        hyLogD(TAG) { "getLinks: BẮT ĐẦU streamUrl=$streamUrl serverName=$serverName" }

        val videoId = HydraxPure.extractVideoId(streamUrl)
        if (videoId.isNullOrBlank()) {
            Log.e(TAG, "getLinks: DỪNG - không tách được videoId từ streamUrl=$streamUrl")
            return emptyList()
        }

        val mp4 = fetchMp4Metadata(videoId, referer, fallbackEmbedUrl = streamUrl)
        if (mp4 == null) {
            Log.e(TAG, "getLinks: DỪNG - fetchMp4Metadata trả về null cho videoId=$videoId")
            return emptyList()
        }

        val md5Id = mp4.md5_id ?: run {
            Log.e(TAG, "getLinks: DỪNG - mp4.md5_id null")
            return emptyList()
        }

        val validDomains = mp4.domains?.filterNotNull().orEmpty()
            .map { HydraxPure.normalizeBaseDomain(it) }
            .filter { it.isNotBlank() }
            .distinct()
        if (validDomains.isEmpty()) {
            Log.e(TAG, "getLinks: DỪNG - không có domain hợp lệ trong mp4.domains=${mp4.domains}")
            return emptyList()
        }
        val primaryDomain = validDomains.first()

        val validSources = mp4.sources?.filterNotNull().orEmpty()
            .filter { !it.sub.isNullOrBlank() && it.size != null && it.size > 0L && it.res_id != null }
            .sortedByDescending { parseQuality(it.label) }

        if (validSources.isEmpty()) {
            hyLogW(TAG) { "getLinks: không có source hợp lệ nào cho videoId=$videoId" }
            return emptyList()
        }

        val displayBaseName = serverName?.takeIf { it.isNotBlank() } ?: "$providerName HY"

        val links = validSources.map { source ->
            val primaryBaseUrl = "https://${source.sub}.$primaryDomain"
            val size = source.size!!
            val resId = source.res_id!!
            // Register all Abyss backup domains for seamless CDN failover during playback.
            val allBaseUrls = validDomains.map { d -> "https://${source.sub}.$d" }
            HydraxInterceptor.registerDomainPool(primaryBaseUrl, md5Id, resId, size, allBaseUrls)

            val relayUrl = buildRelayUrl(primaryBaseUrl, md5Id, resId, size)
            val quality = parseStreamQuality(source.label) ?: Qualities.Unknown.value

            newExtractorLink(
                providerName,
                displayBaseName,
                relayUrl,
                ExtractorLinkType.VIDEO
            ) {
                this.referer = referer
                this.quality = quality
                this.headers = mapOf("Referer" to referer)
            }
        }

        // Pre-warm segment 0 (TLS handshake + moov header) + pre-resolve backup mirror DNS (0 HTTP traffic).
        // Respect active playback on either engine: if FE is actively streaming, warm DNS only;
        // if HY is actively streaming a different episode (e.g. recloudstream preLoadNextLinks at 80%),
        // never cancel active episode prefetches and warm seg0 politely in background.
        validSources.firstOrNull()?.let { best ->
            val primaryBase = "https://${best.sub}.$primaryDomain"
            val now = System.currentTimeMillis()
            val feDominant = FeHlsEngine.isActivelyStreaming(now) &&
                FeHlsEngine.lastActiveAtMs > HydraxInterceptor.lastActiveAtMs
            val hyStreaming = HydraxInterceptor.isActivelyStreaming(now) || HydraxInterceptor.hasActiveReaders()
            if (!feDominant) {
                HydraxInterceptor.warmUp(
                    primaryBase, md5Id, best.res_id!!, best.size!!,
                    cancelActiveEpisode = !hyStreaming
                )
            }
            if (validDomains.size > 1) {
                HydraxInterceptor.preResolveHosts(validDomains.drop(1).take(3).map { d -> "${best.sub}.$d" })
            }
        }

        hyLogD(TAG) { "getLinks: trả về ${links.size} link cho videoId=$videoId" }
        return links
    }

    /**
     * Background next-episode pre-warm (called at >=85% progress of current episode):
     * caches decrypted MP4 metadata, registers mirror pools, pre-resolves DNS, and warms seg0 (moov).
     */
    suspend fun prewarmStream(streamUrl: String, referer: String, warmSegment0: Boolean = true) {
        if (MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.NORMAL) return
        val videoId = HydraxPure.extractVideoId(streamUrl) ?: return
        val mp4 = fetchMp4Metadata(videoId, referer, fallbackEmbedUrl = streamUrl) ?: return
        val md5Id = mp4.md5_id ?: return
        val validDomains = mp4.domains?.filterNotNull().orEmpty()
            .map { HydraxPure.normalizeBaseDomain(it) }
            .filter { it.isNotBlank() }
            .distinct()
        if (validDomains.isEmpty()) return
        val primaryDomain = validDomains.first()
        val best = mp4.sources?.filterNotNull().orEmpty()
            .filter { !it.sub.isNullOrBlank() && it.size != null && it.size > 0L && it.res_id != null }
            .maxByOrNull { parseQuality(it.label) } ?: return
        val primaryBase = "https://${best.sub}.$primaryDomain"
        val allBaseUrls = validDomains.map { d -> "https://${best.sub}.$d" }
        HydraxInterceptor.registerDomainPool(primaryBase, md5Id, best.res_id!!, best.size!!, allBaseUrls)
        if (warmSegment0) {
            HydraxInterceptor.warmUp(primaryBase, md5Id, best.res_id, best.size, cancelActiveEpisode = false)
        }
        if (validDomains.size > 1) {
            HydraxInterceptor.preResolveHosts(validDomains.drop(1).take(2).map { d -> "${best.sub}.$d" })
        }
    }

    private fun parseQuality(label: String?): Int =
        parseStreamQuality(label) ?: 0

    private fun buildRelayUrl(baseUrl: String, md5Id: Int, resId: Int, size: Long): String {
        val builder = "https://$RELAY_HOST/video.mp4".toHttpUrlOrNull()!!.newBuilder()
        return builder
            .addQueryParameter("base", baseUrl)
            .addQueryParameter("md5", md5Id.toString())
            .addQueryParameter("res", resId.toString())
            .addQueryParameter("size", size.toString())
            .build()
            .toString()
    }
}

/**
 * Translates player Range requests against `hydrax-relay.internal` into Abyss's token-chunked
 * segment protocol with progressive streaming, zero-copy reads, priority prefetching, and
 * incremental MP4 header correction.
 */
object HydraxInterceptor : Interceptor {

    private const val TAG = "HydraxInterceptor"
    private const val FRAGMENT_SIZE = HydraxPure.FRAGMENT_SIZE
    private const val MAX_CORRECTION_CACHE = 64
    private const val MAX_DOMAIN_POOL_CACHE = 64

    @Volatile internal var lastActiveAtMs: Long = 0L
    @Volatile private var hasActiveState: Boolean = false
    private const val INITIAL_URGENT_CHUNK_BYTES = 8 * 1024
    private const val INITIAL_URGENT_THRESHOLD = 64 * 1024
    private const val STREAM_READ_BUF_BYTES = 64 * 1024
    private const val SEGMENT_WAIT_TIMEOUT_MS = 45_000L

    private val MEDIA_TYPE_MP4 = "video/mp4".toMediaTypeOrNull()

    // Auto-scale LRU cache, prefetch window, and pools to device JVM heap, real physical RAM, & CPU count.
    private val memoryProfile: HydraxPure.MemoryProfile = HydraxPure.computeMemoryProfile(
        heapMb = Runtime.getRuntime().maxMemory() / (1024L * 1024L),
        cpuCores = Runtime.getRuntime().availableProcessors(),
        totalSystemRamMb = MemoryPressureGuard.totalSystemRamMb()
    )
    private val segmentCacheMaxBytes: Long = memoryProfile.cacheMaxBytes

    @Volatile private var clientInitialized = false
    @Volatile private var hedgeClientInitialized = false

    private val firstChunkLocal = object : ThreadLocal<ByteArray>() {
        override fun initialValue(): ByteArray = ByteArray(INITIAL_URGENT_CHUNK_BYTES)
    }

    private val client: OkHttpClient by lazy {
        clientInitialized = true
        OkHttpClient.Builder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .readTimeout(8, TimeUnit.SECONDS)
            .writeTimeout(10, TimeUnit.SECONDS)
            .connectionPool(ConnectionPool(memoryProfile.okHttpMaxIdleConns, 5, TimeUnit.MINUTES))
            .dispatcher(Dispatcher().apply {
                maxRequests = memoryProfile.okHttpMaxRequests
                maxRequestsPerHost = memoryProfile.okHttpMaxRequestsPerHost
            })
            .protocols(listOf(Protocol.HTTP_2, Protocol.HTTP_1_1))
            .retryOnConnectionFailure(true)
            .build()
    }

    // Separate lazy client with an independent ConnectionPool so hedged failover (including
    // single-mirror hedging & post-trickle retries) always opens a fresh TCP/TLS socket instead
    // of multiplexing onto a head-of-line stalled HTTP/2 connection.
    private val hedgeClient: OkHttpClient by lazy {
        hedgeClientInitialized = true
        OkHttpClient.Builder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .readTimeout(8, TimeUnit.SECONDS)
            .writeTimeout(10, TimeUnit.SECONDS)
            .connectionPool(ConnectionPool(4, 2, TimeUnit.MINUTES))
            .protocols(listOf(Protocol.HTTP_2, Protocol.HTTP_1_1))
            .retryOnConnectionFailure(true)
            .build()
    }

    // Multi-domain failover pool & adaptive throughput controller.
    private val domainPoolCache = object : LinkedHashMap<String, List<String>>(32, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, List<String>>?): Boolean =
            size > MAX_DOMAIN_POOL_CACHE
    }
    private val hostHealth = HostHealthTracker()
    private val adaptivePrefetch = AdaptivePrefetchController(
        minAhead = memoryProfile.prefetchMin,
        defaultAhead = memoryProfile.prefetchDefault,
        maxAhead = memoryProfile.prefetchMax
    )

    fun registerDomainPool(primaryBaseUrl: String, md5Id: Int, resId: Int, size: Long, allBaseUrls: List<String>) {
        if (allBaseUrls.size <= 1) return
        val key = videoKey(primaryBaseUrl, md5Id, resId, size)
        synchronized(domainPoolCache) {
            domainPoolCache[key] = allBaseUrls
        }
    }

    private fun candidateBaseUrlsFor(primaryBaseUrl: String, md5Id: Int, resId: Int, size: Long): List<String> {
        val key = videoKey(primaryBaseUrl, md5Id, resId, size)
        val pool = synchronized(domainPoolCache) { domainPoolCache[key] } ?: return listOf(primaryBaseUrl)
        return hostHealth.orderCandidates(pool)
    }

    // ===================== MP4 correction cache (LRU) =====================

    private class CorrectionBox(val value: HydraxPure.Mp4Correction?)

    private val totalSizeCorrectionCache = object : LinkedHashMap<String, CorrectionBox>(32, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CorrectionBox>?): Boolean =
            size > MAX_CORRECTION_CACHE
    }
    // Pins small faststart [ftyp+...+moov] header prefixes (<= 512 KiB, max 2 videos = <= 1 MiB)
    // so resume/reload/seek-to-0 reads the seek index in 0ms even after seg0 is evicted from LRU.
    private val moovPrefixCache = object : LinkedHashMap<String, ByteArray>(4, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, ByteArray>?): Boolean =
            size > 2
    }
    private val correctionLocks = ConcurrentHashMap<String, RefLock>()

    private sealed class CorrectionLookup {
        data class Ok(val correction: HydraxPure.Mp4Correction?) : CorrectionLookup()
        data class PermanentError(val httpCode: Int) : CorrectionLookup()
    }

    private fun videoKey(baseUrl: String, md5Id: Int, resId: Int, size: Long): String =
        "$baseUrl|$md5Id|$resId|$size"

    private fun segKey(vKey: String, index: Int): String = "$vKey|$index"

    private fun correctionGet(key: String): CorrectionBox? = synchronized(totalSizeCorrectionCache) {
        totalSizeCorrectionCache[key]
    }

    private fun moovPrefixGet(vKey: String): ByteArray? = synchronized(moovPrefixCache) {
        moovPrefixCache[vKey]
    }

    private fun moovPrefixPut(vKey: String, prefix: ByteArray) {
        synchronized(moovPrefixCache) {
            moovPrefixCache[vKey] = prefix
        }
    }

    private fun correctionFor(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        size: Long,
        isWarmUp: Boolean = false
    ): HydraxPure.Mp4Correction? = when (val res = correctionForLookup(baseUrl, md5Id, resId, size, isWarmUp)) {
        is CorrectionLookup.Ok -> res.correction
        is CorrectionLookup.PermanentError -> null
    }

    private fun correctionForLookup(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        size: Long,
        isWarmUp: Boolean = false
    ): CorrectionLookup {
        val key = videoKey(baseUrl, md5Id, resId, size)
        correctionGet(key)?.let { return CorrectionLookup.Ok(it.value) }

        return withKeyedSyncLock(correctionLocks, key) {
            correctionGet(key)?.let { return@withKeyedSyncLock CorrectionLookup.Ok(it.value) }

            val seg0 = getOrStartSegment(
                baseUrl, md5Id, resId, size, index = 0,
                prefetchAhead = if (isWarmUp) 0 else 1,
                inline = false,
                attachReader = true,
                isPrefetchRequest = isWarmUp,
                isWarmUpPrefetch = isWarmUp
            ) ?: return@withKeyedSyncLock CorrectionLookup.Ok(null)

            try {
                val detected = HydraxPure.detectCorrectTotalSize(size, seg0) { msg -> hyLogW(TAG) { msg } }
                // Pin faststart moov prefix if already buffered within <= 512 KiB.
                if (moovPrefixGet(key) == null) {
                    HydraxPure.findMoovPrefixEnd(seg0)?.let { moovEnd ->
                        if (seg0.availableBytes >= moovEnd) {
                            moovPrefixPut(key, seg0.data.copyOfRange(0, moovEnd))
                            hasActiveState = true
                        }
                    } ?: run {
                        // Non-faststart MP4 (mdat before moov at tail): speculatively prefetch the
                        // tail moov segment(s) before ExoPlayer issues its second Range request!
                        val tailMoovOffset = HydraxPure.findNonFaststartMoovOffset(seg0, size)
                        if (tailMoovOffset != null &&
                            MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.CRITICAL
                        ) {
                            val lastIdx = ((size - 1L) / FRAGMENT_SIZE).toInt()
                            val moovStartIdx = (tailMoovOffset / FRAGMENT_SIZE).toInt().coerceIn(1, lastIdx)
                            val endIdx = minOf(lastIdx, moovStartIdx + 1)
                            for (tIdx in moovStartIdx..endIdx) {
                                val tKey = segKey(key, tIdx)
                                val tLen = expectedLengthFor(size, tIdx)
                                if (tLen > 0 && !segmentCache.contains(tKey) && !inflight.containsKey(tKey)) {
                                    startDownloadIfAbsent(
                                        baseUrl, md5Id, resId, size, tIdx, key, tKey, tLen,
                                        priority = 4, inline = false, isPrefetch = true,
                                        useUrgentPool = !isWarmUp,
                                        isTailMoovPrefetch = true
                                    )
                                }
                            }
                        }
                    }
                }
                when (detected) {
                    is HydraxPure.DetectionResult.Corrected -> {
                        cacheCorrection(key, detected.correction)
                        CorrectionLookup.Ok(detected.correction)
                    }
                    HydraxPure.DetectionResult.NoCorrection -> {
                        cacheCorrection(key, null)
                        CorrectionLookup.Ok(null)
                    }
                    HydraxPure.DetectionResult.Incomplete -> {
                        val permCode = seg0.terminalHttpCode
                        if (permCode == 403 || permCode == 404 || permCode == 410) {
                            CorrectionLookup.PermanentError(permCode)
                        } else {
                            // Transient network error: do not cache so next request retries cleanly.
                            CorrectionLookup.Ok(null)
                        }
                    }
                }
            } finally {
                seg0.detachReader()
            }
        }
    }

    private fun cacheCorrection(key: String, correction: HydraxPure.Mp4Correction?) {
        synchronized(totalSizeCorrectionCache) {
            totalSizeCorrectionCache[key] = CorrectionBox(correction)
        }
    }

    // ===================== Segment cache / zero-alloc pool / priority prefetch =====================

    private val fragmentPool = FragmentBufferPool(
        fragmentSize = FRAGMENT_SIZE.toInt(),
        maxSpareBuffers = memoryProfile.poolMaxSpareBuffers
    )
    // Keep cache + spare pool strictly inside memoryProfile.cacheMaxBytes (32-bit TV safe).
    private val effectiveCacheBytes: Long = maxOf(
        FRAGMENT_SIZE * 4L,
        segmentCacheMaxBytes - memoryProfile.poolMaxSpareBuffers.toLong() * FRAGMENT_SIZE
    )
    private val segmentCache = PooledByteLruCache(effectiveCacheBytes)
    private val inflight = ConcurrentHashMap<String, ProgressiveSegment>()

    // Tracks active playback focus so stale prefetches from before a seek are cancelled immediately.
    @Volatile private var activeVideoKey: String? = null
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
            2, memoryProfile.urgentMaxThreads, 30, TimeUnit.SECONDS,
            java.util.concurrent.SynchronousQueue<Runnable>(),
            ThreadFactory { r -> Thread(r, "hydrax-urgent").apply { isDaemon = true } },
            ThreadPoolExecutor.CallerRunsPolicy()
        ).apply { allowCoreThreadTimeOut(true) }
    }

    private val fetchExecutor: ThreadPoolExecutor by lazy {
        ThreadPoolExecutor(
            memoryProfile.prefetchThreads, memoryProfile.prefetchThreads, 30, TimeUnit.SECONDS,
            PriorityBlockingQueue<Runnable>(),
            ThreadFactory { r -> Thread(r, "hydrax-prefetch").apply { isDaemon = true } }
        ).apply { allowCoreThreadTimeOut(true) }
    }

    // Single lightweight daemon timer for speculative hedged failover on stalled urgent segments.
    // removeOnCancelPolicy=true immediately frees cancelled futures & captured segment references
    // (API 21+); allowCoreThreadTimeOut=true exits idle thread cleanly when not streaming.
    private val hedgeScheduler: ScheduledExecutorService by lazy {
        ScheduledThreadPoolExecutor(
            1,
            ThreadFactory { r -> Thread(r, "hydrax-hedge").apply { isDaemon = true } }
        ).apply {
            removeOnCancelPolicy = true
            setKeepAliveTime(30, TimeUnit.SECONDS)
            allowCoreThreadTimeOut(true)
        }
    }

    /** Evicts idle sockets only on already-initialized pools (safe for plugin unload). */
    fun evictIdleConnectionsIfInitialized() {
        if (clientInitialized) runCatching { client.connectionPool.evictAll() }
        if (hedgeClientInitialized) runCatching { hedgeClient.connectionPool.evictAll() }
    }

    fun isActivelyStreaming(nowMs: Long = System.currentTimeMillis()): Boolean =
        lastActiveAtMs > 0L && (nowMs - lastActiveAtMs) < 25_000L

    fun hasActiveReaders(): Boolean {
        for (seg in inflight.values) {
            if (seg.activeReaderCount > 0) return true
        }
        return false
    }

    /** Zero-lock fast check before mutual RAM eviction when FE is active. */
    fun clearCacheIfNonEmpty() {
        if (hasActiveState || segmentCache.currentBytes() > 0L) clearCache()
    }

    /** Responds to Android OS `ComponentCallbacks2.onTrimMemory` / `onLowMemory` signals. */
    fun trimMemory(retainRatio: Double) {
        if (!hasActiveState && segmentCache.currentBytes() <= 0L && fragmentPool.spareCount() <= 0 && inflight.isEmpty()) {
            return
        }
        fragmentPool.clear()
        if (retainRatio <= 0.0) {
            clearCache()
        } else {
            val targetBytes = (effectiveCacheBytes.toDouble() * retainRatio.coerceIn(0.0, 1.0)).toLong()
            segmentCache.trimToMaxBytes(targetBytes)
        }
    }

    /** Releases cached HY segments & spare 2 MiB pool (e.g. when FE starts) to stay TV-RAM safe. */
    fun clearCache() {
        for ((k, seg) in inflight) {
            if (seg.cancelIfUnused()) {
                inflight.remove(k, seg)
            }
        }
        segmentCache.clear()
        fragmentPool.clear()
        synchronized(moovPrefixCache) { moovPrefixCache.clear() }
        hasActiveState = false
    }

    /** Pre-warms TLS + segment 0 (moov header) without ever disrupting an actively playing episode. */
    fun warmUp(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        size: Long,
        cancelActiveEpisode: Boolean = true
    ) {
        val vKey = videoKey(baseUrl, md5Id, resId, size)
        val currentlyPlayingOther = activeVideoKey != null && activeVideoKey != vKey &&
            (hasActiveReaders() || isActivelyStreaming())
        val effectiveCancel = cancelActiveEpisode && !currentlyPlayingOther
        if (!effectiveCancel && MemoryPressureGuard.currentLevel() != MemoryPressureGuard.PressureLevel.NORMAL) {
            return
        }
        if (effectiveCancel && activeVideoKey != null && activeVideoKey != vKey) {
            cancelStalePrefetches(vKey, 0, 1)
        }
        try {
            val prio = if (effectiveCancel) 15 else 40
            fetchExecutor.execute(PrioritizedTask(priority = prio, seq = taskSeq.incrementAndGet()) {
                runCatching {
                    val alreadyChecked = (correctionGet(vKey) != null)
                    if (!alreadyChecked) {
                        correctionFor(baseUrl, md5Id, resId, size, isWarmUp = true)
                    } else {
                        // Correction already known, but seg0 may have been evicted from LRU during
                        // long ending playback -> re-warm seg0 so next-episode start stays 0ms!
                        val seg0Key = segKey(vKey, 0)
                        val len0 = expectedLengthFor(size, 0)
                        if (len0 > 0 && !segmentCache.contains(seg0Key) && !inflight.containsKey(seg0Key)) {
                            startDownloadIfAbsent(
                                baseUrl, md5Id, resId, size, index = 0,
                                vKey = vKey, key = seg0Key, expectedLen = len0,
                                priority = prio, inline = false,
                                isPrefetch = true, isWarmUpPrefetch = true
                            )
                        }
                    }
                }
            })
        } catch (_: Exception) {
            // Best effort
        }
    }

    /** Asynchronously warms OS DNS cache for backup mirrors (0 HTTP bytes, 0ms failover DNS). */
    fun preResolveHosts(hosts: List<String>) {
        if (hosts.isEmpty()) return
        try {
            fetchExecutor.execute(PrioritizedTask(priority = 60, seq = taskSeq.incrementAndGet()) {
                for (host in hosts) {
                    runCatching { InetAddress.getAllByName(host) }
                }
            })
        } catch (_: Exception) {
            // Best effort
        }
    }

    private fun expectedLengthFor(serverTotalSize: Long, index: Int): Int {
        val len = minOf(FRAGMENT_SIZE, serverTotalSize - index.toLong() * FRAGMENT_SIZE)
        return if (len <= 0L) 0 else len.toInt()
    }

    private fun getOrStartSegment(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        index: Int,
        prefetchAhead: Int,
        inline: Boolean,
        attachReader: Boolean = false,
        boostNextPriority: Boolean = false,
        urgentNextPrefetch: Boolean = false,
        posInSeg: Int = 0,
        isPrefetchRequest: Boolean = false,
        isWarmUpPrefetch: Boolean = false
    ): ProgressiveSegment? {
        val expectedLen = expectedLengthFor(serverTotalSize, index)
        if (expectedLen <= 0) return null

        val vKey = videoKey(baseUrl, md5Id, resId, serverTotalSize)
        val key = segKey(vKey, index)
        val lastSegIdx = if (serverTotalSize > 0L) ((serverTotalSize - 1L) / FRAGMENT_SIZE).toInt() else 0
        var isSequentialStep = false

        if (prefetchAhead > 0) {
            val prevKey = activeVideoKey
            val prevIdx = activeSegIndex
            activeVideoKey = vKey
            activeSegIndex = index
            isSequentialStep = (prevKey == vKey && prevIdx >= 0 && (index == prevIdx || index == prevIdx + 1))
            // Free full pipe immediately when user resumes mid-episode (prevKey == null && index > 1),
            // seeks away, advances past abandoned seeks, or switches videos.
            if ((prevKey == null && index > 1) ||
                (prevKey != null && (prevKey != vKey || index != prevIdx))
            ) {
                if (prevKey == null || prevKey != vKey || kotlin.math.abs(index - prevIdx) > 1) {
                    val preserveSeg0 = (prevKey == vKey && prevIdx == 0 && index >= lastSegIdx - 2 && moovPrefixGet(vKey) == null)
                    cancelStalePrefetches(vKey, index, prefetchAhead, preserveSeg0 = preserveSeg0)
                    // When switching episodes/videos, immediately release previous episode's 2 MiB LOS buffers.
                    if (prevKey != null && prevKey != vKey) {
                        segmentCache.evictNotMatchingPrefix("$vKey|")
                    }
                } else {
                    cancelBehindPlayback(vKey, index)
                }
            }
        }

        val cachedBuf = segmentCache.getRetained(key)
        val isCacheHit = (cachedBuf != null)
        val seg = if (cachedBuf != null) {
            ProgressiveSegment.completedRetained(cachedBuf)
        } else {
            startDownloadIfAbsent(
                baseUrl, md5Id, resId, serverTotalSize, index, vKey, key, expectedLen,
                priority = if (isPrefetchRequest) 20 else 0,
                inline = inline,
                isPrefetch = isPrefetchRequest,
                attachReader = attachReader,
                isWarmUpPrefetch = isWarmUpPrefetch
            )
        }

        if (prefetchAhead > 0) {
            val deferLookahead = HydraxPure.shouldDeferLookaheadOnMiss(isCacheHit, isSequentialStep, posInSeg)
            if (!deferLookahead) {
                schedulePrefetch(
                    baseUrl, md5Id, resId, serverTotalSize, vKey, index, prefetchAhead,
                    boostNextPriority = boostNextPriority,
                    urgentNextPrefetch = urgentNextPrefetch
                )
            }
        }

        return seg
    }

    /** Cancels 0-reader in-flight segments strictly behind playback that are not nearly finished (<70%). */
    private fun cancelBehindPlayback(vKey: String, newIdx: Int) {
        val prefix = "$vKey|"
        for ((k, seg) in inflight) {
            // Same-video warm-up seg0 MUST be cancellable once playback moves past it (only tail moov stays pinned).
            if (seg.activeReaderCount > 0 || seg.isTailMoovPrefetch || !k.startsWith(prefix)) continue
            val segIdx = k.substring(prefix.length).toIntOrNull() ?: continue
            if (segIdx < newIdx) {
                val nearlyDone = seg.expectedLen > 0 && seg.availableBytes >= (seg.expectedLen * 7) / 10
                if (!nearlyDone && seg.cancelIfUnused()) {
                    inflight.remove(k, seg)
                }
            }
        }
    }

    /** Unleashes deferred seek lookahead once the urgent seek target hits midpoint or completes. */
    private fun unleashDeferredLookahead(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        vKey: String,
        segIndex: Int
    ) {
        if (activeVideoKey != vKey || activeSegIndex != segIndex) return
        val ahead = adaptivePrefetch.currentAhead()
        if (ahead > 0) {
            schedulePrefetch(baseUrl, md5Id, resId, serverTotalSize, vKey, segIndex, ahead)
        }
    }

    /** Promotes or starts `segIndex + 1` at urgent priority when playback approaches the 2 MiB boundary. */
    private fun boostNextSegmentAtBoundary(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        segIndex: Int
    ) {
        val last = if (serverTotalSize > 0L) ((serverTotalSize - 1L) / FRAGMENT_SIZE).toInt() else return
        val nextIdx = segIndex + 1
        if (nextIdx > last) return
        val vKey = videoKey(baseUrl, md5Id, resId, serverTotalSize)
        val nextKey = segKey(vKey, nextIdx)
        if (segmentCache.contains(nextKey)) return
        val existing = inflight[nextKey]
        if (existing != null && !existing.isFailed) {
            if (existing.promoteToUrgent()) {
                promoteAndDispatchOrRescue(baseUrl, md5Id, resId, serverTotalSize, nextIdx, nextKey, existing)
            }
            return
        }
        val expectedLen = expectedLengthFor(serverTotalSize, nextIdx)
        if (expectedLen <= 0) return
        startDownloadIfAbsent(
            baseUrl, md5Id, resId, serverTotalSize, nextIdx, vKey, nextKey, expectedLen,
            priority = 3, inline = false, isPrefetch = true, useUrgentPool = true, prefetchOffset = 1
        )
    }

    private fun cancelStalePrefetches(
        newVKey: String,
        newIdx: Int,
        ahead: Int,
        preserveSeg0: Boolean = false
    ) {
        val prefix = "$newVKey|"
        for ((k, seg) in inflight) {
            // Never cancel a segment currently being read by ExoPlayer.
            // Protect cross-episode next-ep warm-ups (!sameVideo), but DO cancel stale same-video
            // seg0 warm-ups when the user resumes mid-episode or seeks away (unless preserveSeg0).
            if (seg.activeReaderCount > 0) continue
            val sameVideo = k.startsWith(prefix)
            if (!sameVideo && seg.isWarmUpPrefetch) continue
            val isStale = if (!sameVideo) {
                true
            } else if (seg.isTailMoovPrefetch) {
                // Keep speculative tail moov prefetch alive while probing seg0/seg1; once playback
                // advances into the video (newIdx >= 2) far from the tail, cancel unused extra tail segs.
                val segIdx = k.substring(prefix.length).toIntOrNull()
                newIdx >= 2 && (segIdx == null || kotlin.math.abs(segIdx - newIdx) > ahead + 2)
            } else {
                val segIdx = k.substring(prefix.length).toIntOrNull()
                if (preserveSeg0 && segIdx == 0) {
                    false
                } else {
                    segIdx == null || segIdx < newIdx || segIdx > newIdx + ahead + 1
                }
            }
            if (isStale && seg.cancelIfUnused()) {
                // Evict immediately from inflight so seeking back to this segment launches cleanly on
                // urgentExecutor instead of colliding with a cancelled low-priority queued task.
                inflight.remove(k, seg)
            }
        }
    }

    private fun schedulePrefetch(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        vKey: String,
        currentIndex: Int,
        ahead: Int,
        boostNextPriority: Boolean = false,
        urgentNextPrefetch: Boolean = false
    ) {
        if (serverTotalSize <= 0L) return
        val effectiveAhead = when (MemoryPressureGuard.currentLevel()) {
            MemoryPressureGuard.PressureLevel.NORMAL -> ahead
            MemoryPressureGuard.PressureLevel.ELEVATED -> {
                fragmentPool.clear()
                minOf(ahead, memoryProfile.prefetchMin)
            }
            MemoryPressureGuard.PressureLevel.CRITICAL -> {
                fragmentPool.clear()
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
        val last = ((serverTotalSize - 1L) / FRAGMENT_SIZE).toInt()
        for (offset in 1..effectiveAhead) {
            val targetIdx = currentIndex + offset
            if (targetIdx > last) break
            val k = segKey(vKey, targetIdx)
            if (segmentCache.contains(k)) continue
            val existing = inflight[k]
            if (existing != null) {
                // Seeking directly into >=75% of a segment: promote & dispatch/rescue already-inflight next seg!
                if (urgentNextPrefetch && offset == 1 && !existing.isFailed && existing.promoteToUrgent()) {
                    promoteAndDispatchOrRescue(baseUrl, md5Id, resId, serverTotalSize, targetIdx, k, existing)
                }
                continue
            }
            val expectedLen = expectedLengthFor(serverTotalSize, targetIdx)
            if (expectedLen <= 0) continue
            val prio = if (boostNextPriority && offset == 1) 5 else 10 + offset
            val useUrgentPool = urgentNextPrefetch && offset == 1
            startDownloadIfAbsent(
                baseUrl, md5Id, resId, serverTotalSize, targetIdx, vKey, k, expectedLen,
                priority = prio, inline = false, isPrefetch = true,
                useUrgentPool = useUrgentPool, prefetchOffset = offset
            )
        }
    }

    /**
     * When a background prefetch is promoted to urgent:
     * - If it is still sitting unstarted in `fetchExecutor`'s queue, claim it atomically and
     *   dispatch immediately onto `urgentExecutor` (eliminates prefetch-queue starvation on seeks!).
     * - Otherwise it is already executing on a worker thread: if still at 0 bytes, arm a fresh-socket
     *   / backup-mirror rescue hedge.
     */
    private fun promoteAndDispatchOrRescue(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        index: Int,
        key: String,
        seg: ProgressiveSegment
    ) {
        if (!seg.isStarted && seg.tryClaimStart()) {
            val act = seg.queuedAction
            seg.queuedAction = null
            if (act != null) {
                try {
                    urgentExecutor.execute(act)
                } catch (_: Exception) {
                    inflight.remove(key, seg)
                    seg.markFailed()
                    seg.finishLoader()
                }
            } else {
                inflight.remove(key, seg)
                seg.markFailed()
                seg.finishLoader()
            }
            return
        }
        if (seg.availableBytes == 0 && !seg.isComplete && !seg.isFailed) {
            schedulePromotedRescueHedge(baseUrl, md5Id, resId, serverTotalSize, index, key, seg)
        }
    }

    private fun startDownloadIfAbsent(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        index: Int,
        vKey: String,
        key: String,
        expectedLen: Int,
        priority: Int,
        inline: Boolean,
        isPrefetch: Boolean = false,
        attachReader: Boolean = false,
        useUrgentPool: Boolean = false,
        prefetchOffset: Int = 0,
        isTailMoovPrefetch: Boolean = false,
        isWarmUpPrefetch: Boolean = false
    ): ProgressiveSegment {
        hasActiveState = true
        while (true) {
            val existing = inflight[key]
            if (existing != null) {
                if (!existing.isFailed && (!attachReader || existing.attachReader())) {
                    if (!isPrefetch && existing.promoteToUrgent()) {
                        promoteAndDispatchOrRescue(baseUrl, md5Id, resId, serverTotalSize, index, key, existing)
                    }
                    return existing
                }
                inflight.remove(key, existing)
                // If existing just finished and moved into cache, serve the cached buffer immediately.
                if (attachReader) {
                    segmentCache.getRetained(key)?.let { return ProgressiveSegment.completedRetained(it) }
                }
            }
            val newSeg = ProgressiveSegment(expectedLen, isPrefetch = isPrefetch, bufferPool = fragmentPool).apply {
                this.isTailMoovPrefetch = isTailMoovPrefetch
                this.isWarmUpPrefetch = isWarmUpPrefetch
            }
            val runAction: () -> Unit = {
                try {
                    if (newSeg.isFailed || (newSeg.cancelled && newSeg.activeReaderCount <= 0)) {
                        newSeg.markFailed()
                    } else {
                        // Re-check cache after winning putIfAbsent (closes handoff race window).
                        val cached = segmentCache.getRetained(key)
                        if (cached != null) {
                            newSeg.publishCompletedBuffer(cached)
                        } else if (newSeg.activeReaderCount <= 0 && !newSeg.isPinnedPrefetch &&
                            isPrefetch && !newSeg.isUrgent && isStalePrefetch(vKey, index)
                        ) {
                            // User already seeked away or switched videos; skip network call entirely.
                            newSeg.markFailed()
                        } else {
                            downloadSegmentProgressive(
                                baseUrl, md5Id, resId, serverTotalSize, index, vKey, key, newSeg, prefetchOffset
                            )
                        }
                    }
                } finally {
                    if (!newSeg.isComplete) {
                        newSeg.markFailed()
                    }
                    inflight.remove(key, newSeg)
                    newSeg.finishLoader()
                }
            }
            // Publish queuedAction BEFORE putIfAbsent so any concurrent urgent promotion can claim it immediately.
            newSeg.queuedAction = runAction
            if (attachReader) newSeg.attachReader()
            val prev = inflight.putIfAbsent(key, newSeg)
            if (prev != null) {
                newSeg.queuedAction = null
                if (attachReader) newSeg.detachReader()
                newSeg.finishLoader()
                if (!prev.isFailed && (!attachReader || prev.attachReader())) {
                    if (!isPrefetch && prev.promoteToUrgent()) {
                        promoteAndDispatchOrRescue(baseUrl, md5Id, resId, serverTotalSize, index, key, prev)
                    }
                    return prev
                }
                inflight.remove(key, prev)
                continue
            }

            if (inline) {
                if (newSeg.tryClaimStart()) {
                    newSeg.queuedAction = null
                    runAction()
                }
            } else if (!isPrefetch || useUrgentPool) {
                // Foreground segment (and imminent boundary-crossing next segment) bypass prefetch queue.
                if (newSeg.tryClaimStart()) {
                    newSeg.queuedAction = null
                    try {
                        urgentExecutor.execute(runAction)
                    } catch (_: Exception) {
                        inflight.remove(key, newSeg)
                        newSeg.markFailed()
                        newSeg.finishLoader()
                    }
                }
            } else {
                try {
                    fetchExecutor.execute(PrioritizedTask(priority, taskSeq.incrementAndGet()) {
                        if (newSeg.tryClaimStart()) {
                            newSeg.queuedAction = null
                            runAction()
                        }
                    })
                } catch (_: Exception) {
                    if (newSeg.tryClaimStart()) {
                        newSeg.queuedAction = null
                        inflight.remove(key, newSeg)
                        newSeg.markFailed()
                        newSeg.finishLoader()
                    }
                }
            }
            return newSeg
        }
    }

    private fun isStalePrefetch(vKey: String, targetIdx: Int): Boolean {
        val curKey = activeVideoKey ?: return false
        if (curKey != vKey) return true
        val curIdx = activeSegIndex
        if (curIdx < 0) return false
        return targetIdx < curIdx || targetIdx > curIdx + adaptivePrefetch.currentAhead() + 1
    }

    private fun downloadSegmentProgressive(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        index: Int,
        vKey: String,
        key: String,
        target: ProgressiveSegment,
        prefetchOffset: Int = 0
    ) {
        val expectedLen = target.expectedLen
        val path = "/mp4/$md5Id/$resId/$serverTotalSize/$FRAGMENT_SIZE/$index"
        val token = HydraxCrypto.segmentToken(path, serverTotalSize)
        val ordered = candidateBaseUrlsFor(baseUrl, md5Id, resId, serverTotalSize)
        // Multi-mirror striping for parallel background prefetches across healthy fast mirrors.
        val candidates = if (target.isPrefetch && !target.isUrgent && ordered.size > 1 && prefetchOffset > 0) {
            val preferred = hostHealth.pickPrefetchMirror(ordered, prefetchOffset)
            if (preferred == ordered.first()) ordered else listOf(preferred) + ordered.filter { it != preferred }
        } else {
            ordered
        }

        val isAbandoned: () -> Boolean = {
            if (target.activeReaderCount > 0) {
                false
            } else if (target.isTailMoovPrefetch) {
                val curKey = activeVideoKey
                val curIdx = activeSegIndex
                curKey != null && curKey == vKey && curIdx >= 2 &&
                    kotlin.math.abs(index - curIdx) > adaptivePrefetch.currentAhead() + 2
            } else {
                val curKey = activeVideoKey
                if (target.isWarmUpPrefetch && curKey != null && curKey != vKey) {
                    false // Protect next-episode warm-up while current episode plays.
                } else {
                    isStalePrefetch(vKey, index)
                }
            }
        }
        var startAttempt = 0
        var lastPermanentHttpCode = 0
        var allAttemptedPermanent = true
        // Speculative hedged failover on ALL urgent segments (both multi-mirror & single-mirror
        // via independent fresh-socket hedgeClient): if primary delivers 0 bytes within
        // TTFB-adaptive hedgeDelayMs, race backup/fresh socket in parallel.
        if (!target.isPrefetch && target.availableBytes == 0) {
            val backupBase = if (candidates.size > 1) candidates[1] else candidates[0]
            val hedgePermCode = AtomicInteger(0)
            val hedgeResult = tryUrgentHedgedFirstAttempt(
                primaryBase = candidates[0],
                backupBase = backupBase,
                baseUrl = baseUrl,
                md5Id = md5Id,
                resId = resId,
                serverTotalSize = serverTotalSize,
                token = token,
                vKey = vKey,
                index = index,
                expectedLen = expectedLen,
                key = key,
                target = target,
                isAbandoned = isAbandoned,
                permHttpCodeOut = hedgePermCode
            )
            when (hedgeResult) {
                HedgeAttemptResult.COMPLETED -> {
                    unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index)
                    return
                }
                HedgeAttemptResult.ABORTED -> {
                    target.markFailed()
                    return
                }
                HedgeAttemptResult.PERMANENT_ERROR -> {
                    val code = hedgePermCode.get()
                    if (candidates.size <= 1) {
                        target.terminalHttpCode = code
                        target.markFailed()
                        return
                    }
                    lastPermanentHttpCode = code
                    startAttempt = 1
                }
                HedgeAttemptResult.PRIMARY_FAILED_ONLY -> {
                    // Backup was never fired or lost the first-byte race -> fail over cleanly to attempt 1.
                    allAttemptedPermanent = false
                    startAttempt = 1
                }
                HedgeAttemptResult.BOTH_FAILED -> {
                    // Both primary and distinct backup truly failed -> advance past both.
                    val code = hedgePermCode.get()
                    if (code != 0) {
                        if (candidates.size <= 2) {
                            target.terminalHttpCode = code
                            target.markFailed()
                            return
                        }
                        lastPermanentHttpCode = code
                    } else {
                        allAttemptedPermanent = false
                    }
                    startAttempt = if (candidates.size > 1) 2 else 1
                }
            }
        }

        val maxAttempts = maxOf(3, candidates.size)
        for (attempt in startAttempt until maxAttempts) {
            // Abort immediately if this prefetch or abandoned 0-reader seek became stale.
            val staleNow = target.isFailed ||
                (target.cancelled && target.activeReaderCount <= 0) ||
                isAbandoned()
            if (staleNow) {
                target.markFailed()
                return
            }
            val candidateBase = candidates[attempt % candidates.size]
            val segUrl = "$candidateBase/sora/$serverTotalSize/$token"
            val useFreshSocket = (attempt > 0 && candidateBase == candidates[0])
            val activeClient = if (useFreshSocket) hedgeClient else client

            // Attach a rescue handle on 0-byte attempts so if ExoPlayer promotes this prefetch
            // while it is stuck waiting for headers, a fresh-socket backup hedge can rescue it!
            val rescue = if (attempt == 0 && target.availableBytes == 0) {
                ProgressiveSegment.PromotedRescueState(AtomicBoolean(false), primaryBase = candidateBase).also {
                    target.activeRescue = it
                }
            } else {
                null
            }
            // If promotion already raced right before activeRescue was published, arm the rescue now.
            if (rescue != null && !target.isPrefetch && target.availableBytes == 0) {
                schedulePromotedRescueHedge(baseUrl, md5Id, resId, serverTotalSize, index, key, target)
            }

            val startNs = System.nanoTime()
            val ttfbRef = AtomicLong(-1L)
            val permCodeRef = AtomicInteger(0)
            val canFailover = (attempt + 1 < maxAttempts)
            val outcome = streamSegmentOnce(
                http = activeClient,
                segUrl = segUrl,
                index = index,
                expectedLen = expectedLen,
                target = target,
                claimLock = rescue?.claimLock,
                isSecondary = false,
                cancelPeer = { target.secondaryCall?.cancel() },
                allowTrickleAbort = canFailover,
                ttfbOut = ttfbRef,
                onUrgentMidpoint = { unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index) },
                isAbandoned = isAbandoned,
                permHttpCodeOut = permCodeRef
            )
            if (outcome == StreamOutcome.PERMANENT_ERROR && permCodeRef.get() != 0) {
                lastPermanentHttpCode = permCodeRef.get()
            } else if (outcome != StreamOutcome.OK && outcome != StreamOutcome.LOST_HEDGE) {
                allAttemptedPermanent = false
            }
            val elapsedMs = maxOf(1L, (System.nanoTime() - startNs) / 1_000_000L)
            rescue?.timerFuture?.cancel(false)
            if (rescue != null && target.activeRescue === rescue) {
                target.activeRescue = null
            }
            // Atomically close the rescue launch gate so a concurrent timer callback can NEVER
            // launch a rescue thread after we proceed to attempt + 1 or exit finishLoader().
            val firedRescue = if (rescue != null && !rescue.fired.compareAndSet(false, true)) rescue else null

            if (outcome == StreamOutcome.OK && target.markComplete()) {
                hostHealth.recordSuccess(candidateBase, expectedLen.toLong(), elapsedMs, ttfbRef.get())
                adaptivePrefetch.recordTransfer(expectedLen.toLong(), elapsedMs)
                // Insert into cache before inflight.remove() so concurrent callers never double-download.
                target.retainBufferForCache()?.let {
                    segmentCache.putRetained(key, it)
                    hasActiveState = true
                }
                if (!target.isPrefetch) {
                    unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index)
                }
                return
            }

            // If a promoted-prefetch rescue hedge was launched, wait for it before retrying or finishing
            // so inflight & loader ownership remain alive until the rescue writer exits!
            if (firedRescue != null) {
                try {
                    firedRescue.done.await()
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    target.markFailed()
                    return
                }
                val hOutcome = firedRescue.outcome.get() as? StreamOutcome
                val hBackup = firedRescue.backupBase
                if (hOutcome == StreamOutcome.OK && target.markComplete()) {
                    val hElapsed = firedRescue.elapsedMs.get().coerceAtLeast(1L)
                    if (hBackup != null) {
                        hostHealth.recordSuccess(hBackup, expectedLen.toLong(), hElapsed, firedRescue.ttfbMs.get())
                    }
                    adaptivePrefetch.recordTransfer(expectedLen.toLong(), hElapsed)
                    target.retainBufferForCache()?.let {
                        segmentCache.putRetained(key, it)
                        hasActiveState = true
                    }
                    if (outcome != StreamOutcome.LOST_HEDGE) {
                        hostHealth.recordFailure(candidateBase)
                    }
                    unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index)
                    return
                }
                if (hBackup != null && hOutcome != null &&
                    hOutcome != StreamOutcome.LOST_HEDGE && hOutcome != StreamOutcome.ABORTED_STALE
                ) {
                    hostHealth.recordFailure(hBackup)
                }
                if (hOutcome == StreamOutcome.ABORTED_STALE) {
                    target.markFailed()
                    return
                }
                if (outcome == StreamOutcome.PERMANENT_ERROR && hOutcome == StreamOutcome.PERMANENT_ERROR &&
                    candidates.size <= 2
                ) {
                    target.terminalHttpCode = firedRescue.permHttpCode.get().takeIf { it != 0 } ?: lastPermanentHttpCode
                    target.markFailed()
                    return
                }
            }

            if (outcome == StreamOutcome.OK) {
                // markComplete() returned false only because target was concurrently cancelled/failed;
                // never penalize a healthy mirror or sleep/retry on a cancelled segment!
                target.markFailed()
                return
            }
            if (outcome != StreamOutcome.LOST_HEDGE) {
                hostHealth.recordFailure(candidateBase)
            }
            if (outcome == StreamOutcome.ABORTED_STALE || Thread.currentThread().isInterrupted) {
                target.markFailed()
                return
            }
            // On permanent 403/404/410 across ALL tried candidate mirrors, fail fast instead of stalling.
            if (outcome == StreamOutcome.PERMANENT_ERROR && allAttemptedPermanent && attempt + 1 >= candidates.size) {
                target.terminalHttpCode = lastPermanentHttpCode
                target.markFailed()
                return
            }
            if (attempt < maxAttempts - 1) {
                // Switching straight to a backup CDN needs minimal backoff; same-host retry backs off slightly.
                val hasFreshHost = attempt + 1 < candidates.size
                val delayMs = when {
                    hasFreshHost -> 0L
                    outcome == StreamOutcome.RATE_LIMITED -> 250L * (attempt + 1)
                    else -> 120L * (attempt + 1)
                }
                if (delayMs > 0L) {
                    try {
                        Thread.sleep(delayMs)
                    } catch (_: InterruptedException) {
                        Thread.currentThread().interrupt()
                        target.markFailed()
                        return
                    }
                }
            }
        }
        target.markFailed()
    }

    /**
     * Schedules a fresh-socket / backup-mirror rescue hedge for a background prefetch that was
     * just promoted to urgent while still stalled at 0 bytes. Shares the primary attempt's
     * `claimLock` so whichever socket delivers real bytes first atomically wins and cancels the peer.
     */
    private fun schedulePromotedRescueHedge(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        index: Int,
        key: String,
        target: ProgressiveSegment
    ) {
        val rescue = target.activeRescue ?: return
        if (rescue.fired.get() || rescue.claimLock.get() || target.availableBytes > 0 ||
            target.isComplete || target.isFailed || !rescue.armed.compareAndSet(false, true)
        ) {
            return
        }
        val candidates = candidateBaseUrlsFor(baseUrl, md5Id, resId, serverTotalSize)
        val actualPrimary = rescue.primaryBase.ifBlank { candidates.firstOrNull() ?: baseUrl }
        // Always choose a mirror distinct from the stalled primaryBase (even when prefetch was striped to Mirror B!).
        val backupBase = candidates.firstOrNull { it != actualPrimary } ?: actualPrimary
        val hedgeDelayMs = hostHealth.computeHedgeDelayMs(actualPrimary)
        val path = "/mp4/$md5Id/$resId/$serverTotalSize/$FRAGMENT_SIZE/$index"
        val token = HydraxCrypto.segmentToken(path, serverTotalSize)
        val backupUrl = "$backupBase/sora/$serverTotalSize/$token"
        val vKey = videoKey(baseUrl, md5Id, resId, serverTotalSize)
        val isAbandoned: () -> Boolean = {
            if (target.activeReaderCount > 0) {
                false
            } else if (target.isTailMoovPrefetch) {
                val curKey = activeVideoKey
                val curIdx = activeSegIndex
                curKey != null && curKey == vKey && curIdx >= 2 &&
                    kotlin.math.abs(index - curIdx) > adaptivePrefetch.currentAhead() + 2
            } else {
                val curKey = activeVideoKey
                if (target.isWarmUpPrefetch && curKey != null && curKey != vKey) {
                    false
                } else {
                    isStalePrefetch(vKey, index)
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
                rescue.backupBase = backupBase
                try {
                    urgentExecutor.execute {
                        val hStartNs = System.nanoTime()
                        val hTtfb = AtomicLong(-1L)
                        try {
                            val res = streamSegmentOnce(
                                http = hedgeClient,
                                segUrl = backupUrl,
                                index = index,
                                expectedLen = target.expectedLen,
                                target = target,
                                claimLock = rescue.claimLock,
                                isSecondary = true,
                                cancelPeer = { target.activeCall?.cancel() },
                                allowTrickleAbort = true,
                                ttfbOut = hTtfb,
                                onUrgentMidpoint = {
                                    unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index)
                                },
                                isAbandoned = isAbandoned,
                                permHttpCodeOut = rescue.permHttpCode
                            )
                            rescue.elapsedMs.set(maxOf(1L, (System.nanoTime() - hStartNs) / 1_000_000L))
                            rescue.ttfbMs.set(hTtfb.get())
                            rescue.outcome.set(res)
                        } catch (_: Exception) {
                            rescue.outcome.set(StreamOutcome.RETRYABLE_ERROR)
                        } finally {
                            rescue.done.countDown()
                        }
                    }
                } catch (_: Exception) {
                    rescue.outcome.set(StreamOutcome.RETRYABLE_ERROR)
                    rescue.done.countDown()
                }
            }, hedgeDelayMs, TimeUnit.MILLISECONDS)
        }.getOrNull()
        rescue.timerFuture = future
    }

    private enum class HedgeAttemptResult { COMPLETED, ABORTED, PRIMARY_FAILED_ONLY, BOTH_FAILED, PERMANENT_ERROR }

    private fun tryUrgentHedgedFirstAttempt(
        primaryBase: String,
        backupBase: String,
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        token: String,
        vKey: String,
        index: Int,
        expectedLen: Int,
        key: String,
        target: ProgressiveSegment,
        isAbandoned: () -> Boolean,
        permHttpCodeOut: AtomicInteger? = null
    ): HedgeAttemptResult {
        val primaryUrl = "$primaryBase/sora/$serverTotalSize/$token"
        val backupUrl = "$backupBase/sora/$serverTotalSize/$token"
        val winnerClaimed = AtomicBoolean(false)
        val hedgeFired = AtomicBoolean(false)
        val hedgeDone = CountDownLatch(1)
        val hedgeOutcome = AtomicReference<StreamOutcome?>(null)
        val hedgeElapsedRef = AtomicLong(0L)
        val hedgeTtfbRef = AtomicLong(-1L)
        val hedgePermCode = AtomicInteger(0)

        val hedgeDelayMs = hostHealth.computeHedgeDelayMs(primaryBase)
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
                            val res = streamSegmentOnce(
                                http = hedgeClient,
                                segUrl = backupUrl,
                                index = index,
                                expectedLen = expectedLen,
                                target = target,
                                claimLock = winnerClaimed,
                                isSecondary = true,
                                cancelPeer = { target.activeCall?.cancel() },
                                allowTrickleAbort = true,
                                ttfbOut = hTtfb,
                                onUrgentMidpoint = {
                                    unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index)
                                },
                                isAbandoned = isAbandoned,
                                permHttpCodeOut = hedgePermCode
                            )
                            hedgeElapsedRef.set(maxOf(1L, (System.nanoTime() - hStartNs) / 1_000_000L))
                            hedgeTtfbRef.set(hTtfb.get())
                            hedgeOutcome.set(res)
                        } catch (_: Exception) {
                            hedgeOutcome.set(StreamOutcome.RETRYABLE_ERROR)
                        } finally {
                            hedgeDone.countDown()
                        }
                    }
                } catch (_: Exception) {
                    hedgeOutcome.set(StreamOutcome.RETRYABLE_ERROR)
                    hedgeDone.countDown()
                }
            }, hedgeDelayMs, TimeUnit.MILLISECONDS)
        }.getOrNull()

        val pStartNs = System.nanoTime()
        val pTtfbRef = AtomicLong(-1L)
        val pPermCode = AtomicInteger(0)
        val pOutcome = streamSegmentOnce(
            http = client,
            segUrl = primaryUrl,
            index = index,
            expectedLen = expectedLen,
            target = target,
            claimLock = winnerClaimed,
            isSecondary = false,
            cancelPeer = { target.secondaryCall?.cancel() },
            allowTrickleAbort = true,
            ttfbOut = pTtfbRef,
            onUrgentMidpoint = {
                unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, index)
            },
            isAbandoned = isAbandoned,
            permHttpCodeOut = pPermCode
        )
        val pElapsed = maxOf(1L, (System.nanoTime() - pStartNs) / 1_000_000L)
        timerFuture?.cancel(false)
        val hedgeWasFired = !hedgeFired.compareAndSet(false, true)

        if (pOutcome == StreamOutcome.OK && target.markComplete()) {
            hostHealth.recordSuccess(primaryBase, expectedLen.toLong(), pElapsed, pTtfbRef.get())
            adaptivePrefetch.recordTransfer(expectedLen.toLong(), pElapsed)
            target.retainBufferForCache()?.let {
                segmentCache.putRetained(key, it)
                hasActiveState = true
            }
            return HedgeAttemptResult.COMPLETED
        }

        // If backup hedge was launched, wait for it to finish (it may have won the race!).
        if (hedgeWasFired) {
            try {
                hedgeDone.await()
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return HedgeAttemptResult.ABORTED
            }
            val hOutcome = hedgeOutcome.get()
            if (hOutcome == StreamOutcome.OK && target.markComplete()) {
                val hElapsed = hedgeElapsedRef.get().coerceAtLeast(1L)
                hostHealth.recordSuccess(backupBase, expectedLen.toLong(), hElapsed, hedgeTtfbRef.get())
                adaptivePrefetch.recordTransfer(expectedLen.toLong(), hElapsed)
                target.retainBufferForCache()?.let {
                    segmentCache.putRetained(key, it)
                    hasActiveState = true
                }
                if (pOutcome != StreamOutcome.LOST_HEDGE) {
                    hostHealth.recordFailure(primaryBase)
                }
                return HedgeAttemptResult.COMPLETED
            }
            if (pOutcome != StreamOutcome.LOST_HEDGE && pOutcome != StreamOutcome.ABORTED_STALE) {
                hostHealth.recordFailure(primaryBase)
            }
            if (hOutcome != null && hOutcome != StreamOutcome.LOST_HEDGE && hOutcome != StreamOutcome.ABORTED_STALE) {
                hostHealth.recordFailure(backupBase)
            }
            if (pOutcome == StreamOutcome.ABORTED_STALE || hOutcome == StreamOutcome.ABORTED_STALE ||
                (target.cancelled && target.activeReaderCount <= 0)
            ) {
                return HedgeAttemptResult.ABORTED
            }
            // If backup lost the first-byte race and was cancelled before streaming, it never
            // failed — fall back to PRIMARY_FAILED_ONLY so healthy backup gets tried next!
            if (hOutcome == StreamOutcome.LOST_HEDGE) {
                return HedgeAttemptResult.PRIMARY_FAILED_ONLY
            }
            if (pOutcome == StreamOutcome.PERMANENT_ERROR && hOutcome == StreamOutcome.PERMANENT_ERROR) {
                permHttpCodeOut?.set(if (hPermCodeOrZero(hedgePermCode) != 0) hedgePermCode.get() else pPermCode.get())
            }
            return HedgeAttemptResult.BOTH_FAILED
        }

        if (pOutcome == StreamOutcome.OK || pOutcome == StreamOutcome.ABORTED_STALE ||
            (target.cancelled && target.activeReaderCount <= 0)
        ) {
            return HedgeAttemptResult.ABORTED
        }
        hostHealth.recordFailure(primaryBase)
        if (pOutcome == StreamOutcome.PERMANENT_ERROR) {
            permHttpCodeOut?.set(pPermCode.get())
            return HedgeAttemptResult.PERMANENT_ERROR
        }
        return HedgeAttemptResult.PRIMARY_FAILED_ONLY
    }

    private fun hPermCodeOrZero(ref: AtomicInteger): Int = ref.get()

    private enum class StreamOutcome { OK, RETRYABLE_ERROR, RATE_LIMITED, PERMANENT_ERROR, ABORTED_STALE, LOST_HEDGE }

    private fun streamSegmentOnce(
        http: OkHttpClient,
        segUrl: String,
        index: Int,
        expectedLen: Int,
        target: ProgressiveSegment,
        claimLock: AtomicBoolean? = null,
        isSecondary: Boolean = false,
        cancelPeer: (() -> Unit)? = null,
        allowTrickleAbort: Boolean = false,
        ttfbOut: AtomicLong? = null,
        onUrgentMidpoint: (() -> Unit)? = null,
        isAbandoned: (() -> Boolean)? = null,
        permHttpCodeOut: AtomicInteger? = null
    ): StreamOutcome {
        var wonClaim = (claimLock == null)
        return try {
            val req = Request.Builder()
                .url(segUrl)
                .header("Referer", "https://abysscdn.com/")
                .header("Accept-Encoding", "identity")
                .build()
            val call = http.newCall(req)
            if (isSecondary) target.secondaryCall = call else target.activeCall = call
            if (target.isFailed || (target.cancelled && target.activeReaderCount <= 0) || isAbandoned?.invoke() == true) {
                return StreamOutcome.ABORTED_STALE
            }
            if (claimLock != null && claimLock.get()) {
                return StreamOutcome.LOST_HEDGE
            }
            val callStartNs = System.nanoTime()
            try {
                call.execute().use { resp ->
                    if (!resp.isSuccessful) {
                        hyLogW(TAG) { "streamSegment: segIndex=$index -> HTTP ${resp.code}" }
                        return when (resp.code) {
                            429, 503 -> StreamOutcome.RATE_LIMITED
                            403, 404, 410 -> {
                                permHttpCodeOut?.set(resp.code)
                                StreamOutcome.PERMANENT_ERROR
                            }
                            else -> StreamOutcome.RETRYABLE_ERROR
                        }
                    }
                    val body = resp.body
                    val declaredLen = body.contentLength()
                    if (declaredLen >= 0L && declaredLen != expectedLen.toLong()) {
                        hyLogW(TAG) { "streamSegment: segIndex=$index Content-Length=$declaredLen != expected=$expectedLen -> bỏ" }
                        return StreamOutcome.RETRYABLE_ERROR
                    }
                    val input = body.byteStream()
                    val streamStartNs = System.nanoTime()
                    var urgentWindowStartNs = if (!target.isPrefetch) streamStartNs else -1L
                    var urgentWindowStartBytes = 0L
                    var bytesReadThisAttempt = 0L
                    var totalRead = 0
                    var lastPublished = target.availableBytes
                    var scratchBuf: ByteArray? = null
                    var midpointTriggered = false
                    val midpointThreshold = expectedLen / 2

                    // Pre-allocation memory guard: reclaim spare/old buffers before allocating a fresh 2 MiB array under CRITICAL heap.
                    if (!target.isBufferAllocated && MemoryPressureGuard.currentLevel() == MemoryPressureGuard.PressureLevel.CRITICAL) {
                        fragmentPool.clear()
                        val trimTarget = if (MemoryPressureGuard.isSevereNow()) {
                            effectiveCacheBytes / 4L
                        } else {
                            effectiveCacheBytes / 2L
                        }
                        segmentCache.trimToMaxBytes(trimTarget)
                    }

                    // Hedged / promotable race: prove real payload bytes arrived before claiming single-writer ownership.
                    if (claimLock != null) {
                        val firstChunk = firstChunkLocal.get()!!
                        val firstN = input.read(firstChunk, 0, minOf(firstChunk.size, expectedLen))
                        if (firstN <= 0) return StreamOutcome.RETRYABLE_ERROR
                        ttfbOut?.compareAndSet(-1L, maxOf(1L, (System.nanoTime() - callStartNs) / 1_000_000L))
                        if (target.isFailed || (target.cancelled && target.activeReaderCount <= 0) || isAbandoned?.invoke() == true) {
                            return StreamOutcome.ABORTED_STALE
                        }
                        if (!claimLock.compareAndSet(false, true)) {
                            return StreamOutcome.LOST_HEDGE
                        }
                        wonClaim = true
                        cancelPeer?.invoke()
                        if (target.isFailed) return StreamOutcome.ABORTED_STALE
                        val dst = target.data
                        System.arraycopy(firstChunk, 0, dst, 0, firstN)
                        totalRead = firstN
                        bytesReadThisAttempt = firstN.toLong()
                        target.advancePublished(totalRead)
                        lastPublished = totalRead
                    }

                    if (target.isFailed || ((call.isCanceled() || target.cancelled) && target.activeReaderCount <= 0) ||
                        isAbandoned?.invoke() == true
                    ) {
                        call.cancel()
                        return StreamOutcome.ABORTED_STALE
                    }
                    // Allocate backing 2 MiB array only after HTTP 200 & Content-Length (and hedge win) pass.
                    val targetData = target.data
                    while (true) {
                        if (target.isFailed || ((call.isCanceled() || target.cancelled) && target.activeReaderCount <= 0) ||
                            isAbandoned?.invoke() == true
                        ) {
                            call.cancel()
                            return StreamOutcome.ABORTED_STALE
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
                            // Zero-copy fast path with 8 KiB TTFB chunks then 64 KiB steady-state reads.
                            val isUrgentStart = isUrgentNow && totalRead < INITIAL_URGENT_THRESHOLD
                            val chunkCap = if (isUrgentStart) INITIAL_URGENT_CHUNK_BYTES else STREAM_READ_BUF_BYTES
                            val maxChunk = minOf(chunkCap, expectedLen - totalRead)
                            if (maxChunk <= 0) {
                                // Peek for unexpected trailing bytes
                                if (input.read() != -1) return StreamOutcome.RETRYABLE_ERROR
                                break
                            }
                            val n = input.read(targetData, totalRead, maxChunk)
                            if (n == -1) break
                            if (totalRead == 0) {
                                ttfbOut?.compareAndSet(-1L, maxOf(1L, (System.nanoTime() - callStartNs) / 1_000_000L))
                            }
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
                            // Retry overlap path: read into scratch buffer so already-published bytes stay immutable.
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
                            if (isTrickleStalled(elapsedMs, urgentBytes, totalRead, expectedLen)) {
                                hyLogW(TAG) { "streamSegment: segIndex=$index bị bóp băng thông (<96 KB/s), cắt chuyển mirror khác" }
                                call.cancel()
                                return StreamOutcome.RETRYABLE_ERROR
                            }
                        }
                    }
                    if (totalRead > lastPublished) {
                        target.advancePublished(totalRead)
                    }
                    if (totalRead != expectedLen) {
                        hyLogW(TAG) { "streamSegment: segIndex=$index ngắn hơn kỳ vọng ($totalRead/$expectedLen)" }
                        return StreamOutcome.RETRYABLE_ERROR
                    }
                    StreamOutcome.OK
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
                return StreamOutcome.LOST_HEDGE
            }
            // Only treat IOException on a 0-reader prefetch as ABORTED_STALE when it was actually
            // cancelled or became stale — transient mirror timeouts/resets MUST fail over!
            if (target.isFailed || (target.activeReaderCount <= 0 &&
                (target.cancelled || isAbandoned?.invoke() == true) && e is IOException)
            ) {
                hyLogD(TAG) { "streamSegment: segIndex=$index cancelled/aborted: ${e.message}" }
                return StreamOutcome.ABORTED_STALE
            }
            hyLogW(TAG) { "streamSegment: segIndex=$index EXCEPTION: ${e.message}" }
            StreamOutcome.RETRYABLE_ERROR
        }
    }

    // ===================== OkHttp Interceptor =====================

    override fun intercept(chain: Interceptor.Chain): Response {
        val request = chain.request()
        if (request.url.host != HydraxExtractor.RELAY_HOST) {
            return chain.proceed(request)
        }

        val baseUrl = request.url.queryParameter("base")
        val md5Id = request.url.queryParameter("md5")?.toIntOrNull()
        val resId = request.url.queryParameter("res")?.toIntOrNull()
        val size = request.url.queryParameter("size")?.toLongOrNull()

        hyLogD(TAG) { "intercept: range=${request.header("Range")} method=${request.method} base=$baseUrl md5=$md5Id res=$resId size=$size" }

        if (baseUrl == null || md5Id == null || resId == null || size == null || size <= 0L) {
            Log.e(TAG, "intercept: thiếu/sai tham số relay bắt buộc, url=${request.url}")
            return errorResponse(request, 500, "Missing relay parameters")
        }

        // Mutually evict FE HLS cache when HY playback is active (32-bit TV RAM discipline).
        lastActiveAtMs = System.currentTimeMillis()
        FeHlsEngine.clearCacheIfNonEmpty()

        val correction = when (val lookup = correctionForLookup(baseUrl, md5Id, resId, size)) {
            is CorrectionLookup.Ok -> lookup.correction
            is CorrectionLookup.PermanentError -> {
                // Fail fast with upstream 403/404/410 so ExoPlayer switches to FE in 0ms instead of retrying 6x.
                return errorResponse(request, lookup.httpCode, "Upstream HTTP ${lookup.httpCode}")
            }
        }
        val effectiveSize = correction?.realTotalSize ?: size
        if (effectiveSize <= 0L) {
            return errorResponse(request, 416, "Range Not Satisfiable", mapOf("Content-Range" to "bytes */0"))
        }
        if (correction != null && correction.realTotalSize != size) {
            hyLogW(TAG) { "intercept: size khai báo SAI (declared=$size) -> thật=${correction.realTotalSize}" }
        }
        if (correction?.mdatInsertOffset != null) {
            hyLogW(TAG) { "intercept: thiếu header mdat tại offset=${correction.mdatInsertOffset} -> chèn 8 byte ảo (virtualSize=$effectiveSize)" }
        }

        // Handle HEAD requests cleanly without streaming segment bytes.
        if (request.method.equals("HEAD", ignoreCase = true)) {
            return Response.Builder()
                .request(request)
                .protocol(Protocol.HTTP_1_1)
                .code(200)
                .message("OK")
                .header("Accept-Ranges", "bytes")
                .header("Content-Length", effectiveSize.toString())
                .body("".toResponseBody(MEDIA_TYPE_MP4))
                .build()
        }

        val rangeHeader = request.header("Range")
        val (start, endInclusive) = HydraxPure.parseRange(rangeHeader, effectiveSize)

        if (start > endInclusive || start < 0L) {
            val overshootRatio = start.toDouble() / effectiveSize.toDouble()
            // Stale-session orphan range (>2x file size): clamp to a valid tail window so ExoPlayer resyncs instead of stalling.
            if (overshootRatio > 2.0) {
                val clampedEnd = effectiveSize - 1L
                val clampedStart = maxOf(0L, clampedEnd - FRAGMENT_SIZE + 1L)
                hyLogW(TAG) {
                    "intercept: Range mồ côi (start=$start ratio=$overshootRatio effectiveSize=$effectiveSize) -> clamp [$clampedStart-$clampedEnd]"
                }
                return buildStreamingResponse(
                    request, baseUrl, md5Id, resId, size, effectiveSize,
                    clampedStart, clampedEnd, correction?.mdatInsertOffset, isPartial = true
                )
            }
            Log.e(TAG, "intercept: range không hợp lệ start=$start end=$endInclusive effectiveSize=$effectiveSize header=$rangeHeader")
            return errorResponse(request, 416, "Range Not Satisfiable", mapOf("Content-Range" to "bytes */$effectiveSize"))
        }

        return buildStreamingResponse(
            request, baseUrl, md5Id, resId, size, effectiveSize,
            start, endInclusive, correction?.mdatInsertOffset, isPartial = (rangeHeader != null)
        )
    }

    private fun buildStreamingResponse(
        request: Request,
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        serverTotalSize: Long,
        effectiveSize: Long,
        start: Long,
        endInclusive: Long,
        mdatInsertOffset: Long?,
        isPartial: Boolean
    ): Response {
        val segmentSource = SegmentSource(
            baseUrl, md5Id, resId, serverTotalSize, effectiveSize, start, endInclusive, mdatInsertOffset
        )
        val contentLength = endInclusive - start + 1L
        val buffered = segmentSource.buffer()
        val body = object : ResponseBody() {
            override fun contentType() = MEDIA_TYPE_MP4
            override fun contentLength() = contentLength
            override fun source() = buffered
        }
        val builder = Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .header("Accept-Ranges", "bytes")
            .header("Content-Length", contentLength.toString())
            .body(body)
        return if (isPartial) {
            builder.code(206).message("Partial Content")
                .header("Content-Range", "bytes $start-$endInclusive/$effectiveSize")
                .build()
        } else {
            builder.code(200).message("OK").build()
        }
    }

    private fun errorResponse(
        request: Request,
        code: Int,
        message: String,
        extraHeaders: Map<String, String> = emptyMap()
    ): Response {
        val builder = Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .code(code)
            .message(message)
            .header("Content-Length", "0")
            .body("".toResponseBody(null))
        extraHeaders.forEach { (k, v) -> builder.header(k, v) }
        return builder.build()
    }

    /**
     * Zero-copy streaming [Source] over Abyss 2 MiB [ProgressiveSegment]s.
     * Writes directly from `segment.data` into Okio's `sink` (eliminating the previous 2 MiB
     * intermediate copy through an Okio `Buffer`).
     */
    private class SegmentSource(
        private val baseUrl: String,
        private val md5Id: Int,
        private val resId: Int,
        private val serverTotalSize: Long,
        private val virtualTotalSize: Long,
        startByte: Long,
        private val endByteInclusive: Long,
        private val mdatInsertOffset: Long? = null
    ) : Source {

        private val vKey = videoKey(baseUrl, md5Id, resId, serverTotalSize)
        private val closed = AtomicBoolean(false)
        private val activeSegLock = Any()
        private var currentPos = startByte
        private var activeSeg: ProgressiveSegment? = null
        private var activeSegIndex: Int = -1
        private var activeSegOffset: Int = 0 // current read index inside activeSeg.data
        private var activeSegLimit: Int = 0  // max readable index inside activeSeg.data
        private var nextHalfChecked: Boolean = false
        private var nextUrgentChecked: Boolean = false
        private var cachedMdatHeader: ByteArray? = null

        private fun detachActiveSeg() {
            val prevSeg: ProgressiveSegment?
            val prevIdx: Int
            synchronized(activeSegLock) {
                prevSeg = activeSeg
                prevIdx = activeSegIndex
                activeSeg = null
                activeSegIndex = -1
                nextHalfChecked = false
                nextUrgentChecked = false
            }
            if (prevSeg != null) {
                prevSeg.detachReader()
                if (prevIdx >= 0 && !prevSeg.isComplete && !prevSeg.isPinnedPrefetch && prevSeg.activeReaderCount == 0) {
                    if (isStalePrefetch(vKey, prevIdx) && prevSeg.cancelIfUnused()) {
                        inflight.remove(segKey(vKey, prevIdx), prevSeg)
                    }
                }
            }
        }

        private fun virtualToServer(virtualOffset: Long): Long {
            val insertAt = mdatInsertOffset ?: return virtualOffset
            return if (virtualOffset >= insertAt + 8L) virtualOffset - 8L else virtualOffset
        }

        override fun read(sink: Buffer, byteCount: Long): Long {
            if (closed.get() || currentPos > endByteInclusive || byteCount <= 0L) return -1L

            val insertAt = mdatInsertOffset
            // Case 1: inside virtual 8-byte inserted `mdat` header
            if (insertAt != null && currentPos in insertAt until (insertAt + 8L)) {
                val hdr = cachedMdatHeader ?: HydraxPure.buildMdatHeaderBytes(virtualTotalSize - insertAt)
                    .also { cachedMdatHeader = it }
                val localOffset = (currentPos - insertAt).toInt()
                val remainingInHdr = hdr.size - localOffset
                val remainingInRange = endByteInclusive - currentPos + 1L
                val toWrite = minOf(byteCount, remainingInRange, remainingInHdr.toLong()).toInt()
                if (toWrite <= 0) return -1L
                sink.write(hdr, localOffset, toWrite)
                currentPos += toWrite
                return toWrite.toLong()
            }

            // Case 2: real server bytes
            val serverPos = virtualToServer(currentPos)
            val segIndex = (serverPos / FRAGMENT_SIZE).toInt()
            val segStart = segIndex.toLong() * FRAGMENT_SIZE
            val posInSeg = (serverPos - segStart).toInt()

            // Fast 0ms path for pinned faststart [ftyp+...+moov] header reads (resume/reload/seek-to-0).
            if (activeSeg == null && segIndex == 0) {
                val pinned = moovPrefixGet(vKey)
                if (pinned != null && posInSeg < pinned.size) {
                    val limit = if (insertAt != null && currentPos < insertAt) {
                        minOf(pinned.size, (insertAt - segStart).toInt())
                    } else {
                        pinned.size
                    }
                    if (posInSeg < limit) {
                        val remainingInRange = endByteInclusive - currentPos + 1L
                        val toWrite = minOf(byteCount, remainingInRange, (limit - posInSeg).toLong()).toInt()
                        if (toWrite > 0) {
                            sink.write(pinned, posInSeg, toWrite)
                            currentPos += toWrite
                            return toWrite.toLong()
                        }
                    }
                }
            }

            var seg = synchronized(activeSegLock) { activeSeg }
            if (seg == null || segIndex != activeSegIndex || posInSeg != activeSegOffset || activeSegOffset >= activeSegLimit) {
                detachActiveSeg()
                if (closed.get()) return -1L
                seg = getOrStartSegment(
                    baseUrl, md5Id, resId, serverTotalSize, segIndex,
                    prefetchAhead = adaptivePrefetch.currentAhead(),
                    inline = false,
                    attachReader = true,
                    boostNextPriority = (posInSeg >= FRAGMENT_SIZE / 2),
                    urgentNextPrefetch = (posInSeg >= (FRAGMENT_SIZE * 3) / 4),
                    posInSeg = posInSeg
                )
                if (seg == null) {
                    Log.e(TAG, "SegmentSource.read: segIndex=$segIndex ngoài phạm vi (serverPos=$serverPos serverTotalSize=$serverTotalSize)")
                    return -1L
                }
                val adopted = synchronized(activeSegLock) {
                    if (closed.get()) {
                        false
                    } else {
                        activeSeg = seg
                        activeSegIndex = segIndex
                        activeSegOffset = posInSeg
                        nextHalfChecked = (posInSeg >= FRAGMENT_SIZE / 2)
                        nextUrgentChecked = (posInSeg >= (FRAGMENT_SIZE * 3) / 4)
                        activeSegLimit = if (insertAt != null && currentPos < insertAt) {
                            minOf(seg.expectedLen, (insertAt - segStart).toInt())
                        } else {
                            seg.expectedLen
                        }
                        true
                    }
                }
                if (!adopted) {
                    seg.detachReader()
                    return -1L
                }
            }

            if (activeSegOffset >= activeSegLimit) return -1L

            val avail = seg.awaitMoreThan(activeSegOffset, SEGMENT_WAIT_TIMEOUT_MS)
            val readableEnd = minOf(avail, activeSegLimit)
            if (readableEnd <= activeSegOffset) {
                if (seg.isFailed) {
                    Log.e(TAG, "SegmentSource.read: THẤT BẠI segIndex=$segIndex tại $activeSegOffset/${seg.expectedLen}")
                    throw IOException("Hydrax: tải segment $segIndex thất bại")
                }
                throw IOException("Hydrax: hết thời gian chờ segment $segIndex")
            }

            val remainingInRange = endByteInclusive - currentPos + 1L
            val toWrite = minOf(byteCount, remainingInRange, (readableEnd - activeSegOffset).toLong()).toInt()
            if (toWrite <= 0) return -1L

            if (!seg.copyToSink(activeSegOffset, toWrite, sink)) {
                if (closed.get()) return -1L
                throw IOException("Hydrax: buffer segment $segIndex đã bị thu hồi tại $activeSegOffset/${seg.expectedLen}")
            }
            activeSegOffset += toWrite
            currentPos += toWrite

            // Continuous sequential boundary protection: unleash deferred lookahead at 50%
            // and promote/rescue segIndex+1 at 75% so every 2 MiB crossing is 0ms stutter.
            if (!nextHalfChecked && activeSegOffset >= FRAGMENT_SIZE / 2) {
                nextHalfChecked = true
                unleashDeferredLookahead(baseUrl, md5Id, resId, serverTotalSize, vKey, segIndex)
            }
            if (!nextUrgentChecked && activeSegOffset >= (FRAGMENT_SIZE * 3) / 4) {
                nextUrgentChecked = true
                boostNextSegmentAtBoundary(baseUrl, md5Id, resId, serverTotalSize, segIndex)
            }

            if (activeSegOffset >= seg.expectedLen) {
                detachActiveSeg()
            }
            return toWrite.toLong()
        }

        override fun timeout(): Timeout = Timeout.NONE

        override fun close() {
            if (closed.compareAndSet(false, true)) {
                detachActiveSeg()
                cachedMdatHeader = null
            }
        }
    }
}
