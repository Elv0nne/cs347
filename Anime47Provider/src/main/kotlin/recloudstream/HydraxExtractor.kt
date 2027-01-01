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
import java.util.concurrent.Executors
import java.util.concurrent.PriorityBlockingQueue
import java.util.concurrent.ScheduledExecutorService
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

/**
 * Bounded pool of fixed-size 2 MiB [ByteArray] fragment buffers.
 * Eliminates ART Large Object Space (LOS) `mmap`/`munmap`/page-fault churn & GC pauses
 * during continuous playback and rapid seeking on 32-bit Android TV 12 boxes.
 */
internal class FragmentBufferPool(
    private val fragmentSize: Int = HydraxPure.FRAGMENT_SIZE.toInt(),
    private val maxSpareBuffers: Int = 2
) {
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

    internal fun recycle(bytes: ByteArray) {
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
 * Reference-counted byte buffer backing a [ProgressiveSegment] or [PooledByteLruCache] entry.
 * Returns its 2 MiB array to [FragmentBufferPool] only when every reader, loader, and cache
 * reference has released it — preventing use-after-free while achieving near-zero GC churn.
 */
internal class RefCountedBuffer(
    val bytes: ByteArray,
    private val pool: FragmentBufferPool? = null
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
    @Volatile internal var cancelled: Boolean = false
    @Volatile internal var activeCall: Call? = null
    @Volatile internal var secondaryCall: Call? = null
    private val readers = AtomicInteger(initialReaders)
    private val waiters = AtomicInteger(0)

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

    /** Attaches a reader reference. Returns `false` if this segment was already released/recycled. */
    fun attachReader(): Boolean {
        synchronized(lock) {
            if (released) return false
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

    /** Promotes an in-flight prefetch segment so seek/window changes never cancel it. */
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

    /**
     * Advances [publishedLen] after writing directly into [data] starting at [publishedLen]
     * (zero-copy single-writer fast path). Uses a Dekker-safe [waiters] check so streaming
     * skips monitor acquisition when no reader thread is blocked waiting.
     */
    fun advancePublished(newEnd: Int) {
        val clamped = minOf(newEnd, expectedLen)
        if (clamped <= publishedLen || complete || failed) return
        // Single-writer volatile store; Dekker-paired with waiters.incrementAndGet() in awaitAtLeast.
        publishedLen = clamped
        if (waiters.get() > 0) {
            synchronized(lock) {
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
            lock.notifyAll()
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
            lock.notifyAll()
        }
    }

    fun awaitAtLeast(targetBytes: Int, timeoutMs: Long = 45_000L): Int {
        val goal = targetBytes.coerceIn(0, expectedLen)
        if (publishedLen >= goal || complete || failed) return publishedLen
        val deadline = System.currentTimeMillis() + timeoutMs
        synchronized(lock) {
            waiters.incrementAndGet()
            try {
                while (publishedLen < goal && !complete && !failed) {
                    val remaining = deadline - System.currentTimeMillis()
                    if (remaining <= 0L) break
                    try {
                        lock.wait(remaining)
                    } catch (e: InterruptedException) {
                        Thread.currentThread().interrupt()
                        throw InterruptedIOException("Hydrax segment wait interrupted")
                    }
                }
                return publishedLen
            } finally {
                waiters.decrementAndGet()
            }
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
 * Dynamic JVM heap pressure guard shared by HY and FE streaming engines.
 * Allows maximum aggressive caching/prefetching when heap headroom is plentiful while
 * self-throttling & trimming caches gracefully under tight memory pressure (zero OOM risk).
 */
internal object MemoryPressureGuard {
    internal enum class PressureLevel { NORMAL, ELEVATED, CRITICAL }

    private const val CHECK_INTERVAL_MS = 500L
    @Volatile private var lastCheckMs = 0L
    @Volatile private var cachedLevel = PressureLevel.NORMAL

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

    fun currentLevel(): PressureLevel {
        val now = System.currentTimeMillis()
        if (now - lastCheckMs < CHECK_INTERVAL_MS) return cachedLevel
        lastCheckMs = now
        val rt = Runtime.getRuntime()
        val used = rt.totalMemory() - rt.freeMemory()
        val level = assess(rt.maxMemory(), used)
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
        @Volatile var ewmaMsPerMiB: Double = 0.0
    )

    private val statsMap = ConcurrentHashMap<String, Stats>()
    private val failureCooldownMs = 30_000L

    private companion object {
        const val ONE_MIB = 1_048_576.0
        // Baseline score assigned to untried mirrors: slower than a fast (<2s/MiB) mirror,
        // faster than a throttled (>2s/MiB, <512 KB/s) mirror so slow primary hosts trigger exploration.
        const val UNTRIED_BASELINE_MS_PER_MIB = 2_000.0
        const val MIN_HEDGE_DELAY_MS = 1_200L
        const val DEFAULT_HEDGE_DELAY_MS = 1_600L
        const val MAX_HEDGE_DELAY_MS = 2_500L
    }

    private fun statsFor(baseUrl: String): Stats =
        statsMap[baseUrl] ?: Stats().let { statsMap.putIfAbsent(baseUrl, it) ?: it }

    /** Backward-compatible overload assuming a standard 2 MiB fragment. */
    fun recordSuccess(baseUrl: String, durationMs: Long) {
        recordSuccess(baseUrl, HydraxPure.FRAGMENT_SIZE, durationMs)
    }

    fun recordSuccess(baseUrl: String, bytes: Long, durationMs: Long) {
        val s = statsFor(baseUrl)
        s.consecutiveFailures = 0
        if (bytes > 0L && durationMs > 0L) {
            val sampleMsPerMiB = (durationMs.toDouble() * ONE_MIB) / bytes.toDouble()
            val prev = s.ewmaMsPerMiB
            s.ewmaMsPerMiB = if (prev <= 0.0) sampleMsPerMiB else prev * 0.7 + sampleMsPerMiB * 0.3
        }
    }

    fun recordFailure(baseUrl: String, nowMs: Long = System.currentTimeMillis()) {
        val s = statsFor(baseUrl)
        s.consecutiveFailures = minOf(s.consecutiveFailures + 1, 10)
        s.lastFailureMs = nowMs
    }

    /**
     * Computes adaptive hedged-failover delay before speculatively racing a backup mirror on an
     * urgent segment whose primary mirror has delivered 0 bytes so far.
     */
    fun computeHedgeDelayMs(primaryBaseUrl: String): Long {
        val s = statsMap[primaryBaseUrl] ?: return DEFAULT_HEDGE_DELAY_MS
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
     * Scales segment LRU cache, buffer pool, prefetch depth, and thread pools to device heap & CPU cores.
     * Paired with [MemoryPressureGuard] so high-headroom devices (including 2.8-3 GB Android TVs)
     * get deep zero-stutter lookahead while automatically trimming under memory pressure.
     */
    internal fun computeMemoryProfile(heapMb: Long, cpuCores: Int): MemoryProfile {
        val safeCores = maxOf(1, cpuCores)
        val midPrefetchThreads = minOf(3, maxOf(2, safeCores / 2))
        val highPrefetchThreads = minOf(4, maxOf(3, safeCores / 2))
        return when {
            heapMb <= 192L -> MemoryProfile(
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
            heapMb <= 288L -> MemoryProfile(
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
            heapMb <= 512L -> MemoryProfile(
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
        val host = runCatching { URI(url).host }.getOrNull() ?: return false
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

    /** Safely strips subdomain prefix when present (e.g. "www.example.com" -> "example.com", "example.com" -> "example.com"). */
    fun normalizeBaseDomain(domain: String): String {
        val trimmed = domain.trim().trimEnd('.')
        return if (trimmed.count { it == '.' } >= 2) trimmed.substringAfter('.') else trimmed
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
        onWarn: ((String) -> Unit)? = null
    ): DetectionResult {
        return try {
            val firstAvail = seg0.awaitAtLeast(minOf(32, seg0.expectedLen))
            if (firstAvail < 32) {
                return if (seg0.isFailed) DetectionResult.Incomplete else DetectionResult.NoCorrection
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
                val avail = seg0.awaitAtLeast(offset + 8)
                if (avail < offset + 8) {
                    return if (seg0.isFailed) DetectionResult.Incomplete else DetectionResult.NoCorrection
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
                        val largeAvail = seg0.awaitAtLeast(offset + 16)
                        if (largeAvail < offset + 16) {
                            return if (seg0.isFailed) DetectionResult.Incomplete else DetectionResult.NoCorrection
                        }
                        mdatDeclaredSize = readUInt64BE(data, offset + 8)
                        mdatHasLargeSize = true
                    } else {
                        mdatDeclaredSize = boxSize32
                    }
                    break
                }

                if (boxSize32 <= 0L || boxSize32 == 1L) {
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
                val moovAvail = seg0.awaitAtLeast(minOf(moovLimit, seg0.expectedLen))
                if (moovAvail < minOf(moovLimit, seg0.expectedLen) && seg0.isFailed) {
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
    private val metaLocks = ConcurrentHashMap<String, Mutex>()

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

        // Deduplicate concurrent metadata fetches for the same videoId so CF/embed is only hit once.
        val mutex = metaLocks[videoId] ?: Mutex().let { metaLocks.putIfAbsent(videoId, it) ?: it }
        return try {
            mutex.withLock {
                val nowLocked = System.currentTimeMillis()
                metaCache[videoId]?.let { if (nowLocked - it.atMs < META_TTL_MS) return@withLock it.data }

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
        } finally {
            metaLocks.remove(videoId, mutex)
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
        return FetchMetaResult.Success(result)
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
            val quality = source.label?.filter { it.isDigit() }?.toIntOrNull() ?: Qualities.Unknown.value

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
        validSources.firstOrNull()?.let { best ->
            val primaryBase = "https://${best.sub}.$primaryDomain"
            HydraxInterceptor.warmUp(primaryBase, md5Id, best.res_id!!, best.size!!)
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
        label?.filter { it.isDigit() }?.toIntOrNull() ?: 0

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
    private const val INITIAL_URGENT_CHUNK_BYTES = 8 * 1024
    private const val INITIAL_URGENT_THRESHOLD = 64 * 1024
    private const val STREAM_READ_BUF_BYTES = 32 * 1024
    private const val SEGMENT_WAIT_TIMEOUT_MS = 45_000L

    private val MEDIA_TYPE_MP4 = "video/mp4".toMediaTypeOrNull()

    // Auto-scale LRU cache, prefetch window, and pools to device JVM heap & CPU count (32-bit TV safe).
    private val memoryProfile: HydraxPure.MemoryProfile = HydraxPure.computeMemoryProfile(
        heapMb = Runtime.getRuntime().maxMemory() / (1024L * 1024L),
        cpuCores = Runtime.getRuntime().availableProcessors()
    )
    private val segmentCacheMaxBytes: Long = memoryProfile.cacheMaxBytes

    private val client: OkHttpClient by lazy {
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
    private val correctionLocks = ConcurrentHashMap<String, Any>()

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
    ): HydraxPure.Mp4Correction? {
        val key = videoKey(baseUrl, md5Id, resId, size)
        correctionGet(key)?.let { return it.value }

        val lock = correctionLocks[key] ?: Any().let { correctionLocks.putIfAbsent(key, it) ?: it }
        return try {
            synchronized(lock) {
                correctionGet(key)?.let { return@synchronized it.value }

                val seg0 = getOrStartSegment(
                    baseUrl, md5Id, resId, size, index = 0,
                    prefetchAhead = if (isWarmUp) 0 else 1,
                    inline = false,
                    attachReader = true
                ) ?: return@synchronized null

                try {
                    val detected = HydraxPure.detectCorrectTotalSize(size, seg0) { msg -> hyLogW(TAG) { msg } }
                    // Pin faststart moov prefix if already buffered within <= 512 KiB.
                    if (moovPrefixGet(key) == null) {
                        HydraxPure.findMoovPrefixEnd(seg0)?.let { moovEnd ->
                            if (seg0.availableBytes >= moovEnd) {
                                moovPrefixPut(key, seg0.data.copyOfRange(0, moovEnd))
                            }
                        }
                    }
                    when (detected) {
                        is HydraxPure.DetectionResult.Corrected -> {
                            cacheCorrection(key, detected.correction)
                            detected.correction
                        }
                        HydraxPure.DetectionResult.NoCorrection -> {
                            cacheCorrection(key, null)
                            null
                        }
                        HydraxPure.DetectionResult.Incomplete -> {
                            // Transient network error: do not cache so next request retries cleanly.
                            null
                        }
                    }
                } finally {
                    seg0.detachReader()
                }
            }
        } finally {
            correctionLocks.remove(key, lock)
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
    private val hedgeScheduler: ScheduledExecutorService by lazy {
        Executors.newSingleThreadScheduledExecutor(
            ThreadFactory { r -> Thread(r, "hydrax-hedge").apply { isDaemon = true } }
        )
    }

    /** Releases cached HY segments & spare 2 MiB pool (e.g. when FE starts) to stay TV-RAM safe. */
    fun clearCache() {
        for ((k, seg) in inflight) {
            if (seg.activeReaderCount <= 0) {
                seg.cancel()
                seg.markFailed()
                inflight.remove(k, seg)
            }
        }
        segmentCache.clear()
        fragmentPool.clear()
        synchronized(moovPrefixCache) { moovPrefixCache.clear() }
    }

    /** Pre-warms TLS + segment 0 (moov header) at high priority. */
    fun warmUp(
        baseUrl: String,
        md5Id: Int,
        resId: Int,
        size: Long,
        cancelActiveEpisode: Boolean = true
    ) {
        val vKey = videoKey(baseUrl, md5Id, resId, size)
        if (cancelActiveEpisode && activeVideoKey != null && activeVideoKey != vKey) {
            cancelStalePrefetches(vKey, 0, 1)
        }
        try {
            val prio = if (cancelActiveEpisode) 15 else 40
            fetchExecutor.execute(PrioritizedTask(priority = prio, seq = taskSeq.incrementAndGet()) {
                runCatching { correctionFor(baseUrl, md5Id, resId, size, isWarmUp = true) }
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
        urgentNextPrefetch: Boolean = false
    ): ProgressiveSegment? {
        val expectedLen = expectedLengthFor(serverTotalSize, index)
        if (expectedLen <= 0) return null

        val vKey = videoKey(baseUrl, md5Id, resId, serverTotalSize)
        val key = segKey(vKey, index)
        val lastSegIdx = if (serverTotalSize > 0L) ((serverTotalSize - 1L) / FRAGMENT_SIZE).toInt() else 0

        if (prefetchAhead > 0) {
            val prevKey = activeVideoKey
            val prevIdx = activeSegIndex
            activeVideoKey = vKey
            activeSegIndex = index
            // Free full pipe immediately when user seeks away or switches videos (including rapid scrubs).
            if (prevKey != null && (prevKey != vKey || kotlin.math.abs(index - prevIdx) > 1)) {
                val preserveSeg0 = (prevKey == vKey && prevIdx == 0 && index == lastSegIdx)
                cancelStalePrefetches(vKey, index, prefetchAhead, preserveSeg0 = preserveSeg0)
                // When switching episodes/videos, immediately release previous episode's 2 MiB LOS buffers.
                if (prevKey != vKey) {
                    segmentCache.evictNotMatchingPrefix("$vKey|")
                }
            }
        }

        val seg = segmentCache.getRetained(key)?.let { retainedBuf ->
            ProgressiveSegment.completedRetained(retainedBuf)
        } ?: run {
            startDownloadIfAbsent(
                baseUrl, md5Id, resId, serverTotalSize, index, vKey, key, expectedLen,
                priority = 0, inline = inline, isPrefetch = false, attachReader = attachReader
            )
        }

        if (prefetchAhead > 0) {
            schedulePrefetch(
                baseUrl, md5Id, resId, serverTotalSize, vKey, index, prefetchAhead,
                boostNextPriority = boostNextPriority,
                urgentNextPrefetch = urgentNextPrefetch
            )
        }

        return seg
    }

    private fun cancelStalePrefetches(
        newVKey: String,
        newIdx: Int,
        ahead: Int,
        preserveSeg0: Boolean = false
    ) {
        val prefix = "$newVKey|"
        for ((k, seg) in inflight) {
            // Never cancel a segment currently being read by ExoPlayer; DO cancel abandoned 0-reader seeks!
            if (seg.activeReaderCount > 0) continue
            val isStale = if (!k.startsWith(prefix)) {
                true
            } else {
                val segIdx = k.substring(prefix.length).toIntOrNull()
                if (preserveSeg0 && segIdx == 0) {
                    false
                } else {
                    segIdx == null || segIdx < newIdx || segIdx > newIdx + ahead + 1
                }
            }
            if (isStale) {
                seg.cancel()
                // Evict immediately from inflight so seeking back to this segment launches cleanly on
                // urgentExecutor instead of colliding with a cancelled low-priority queued task.
                seg.markFailed()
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
                segmentCache.trimToMaxBytes(effectiveCacheBytes / 2L)
                0
            }
        }
        if (effectiveAhead <= 0) return
        val last = ((serverTotalSize - 1L) / FRAGMENT_SIZE).toInt()
        for (offset in 1..effectiveAhead) {
            val targetIdx = currentIndex + offset
            if (targetIdx > last) break
            val k = segKey(vKey, targetIdx)
            if (segmentCache.contains(k) || inflight.containsKey(k)) continue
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
        prefetchOffset: Int = 0
    ): ProgressiveSegment {
        while (true) {
            val existing = inflight[key]
            if (existing != null) {
                if (!existing.isFailed && (!attachReader || existing.attachReader())) {
                    if (!isPrefetch) existing.promoteToUrgent()
                    return existing
                }
                inflight.remove(key, existing)
                // If existing just finished and moved into cache, serve the cached buffer immediately.
                if (attachReader) {
                    segmentCache.getRetained(key)?.let { return ProgressiveSegment.completedRetained(it) }
                }
            }
            val newSeg = ProgressiveSegment(expectedLen, isPrefetch = isPrefetch, bufferPool = fragmentPool)
            if (attachReader) newSeg.attachReader()
            val prev = inflight.putIfAbsent(key, newSeg)
            if (prev != null) {
                if (attachReader) newSeg.detachReader()
                newSeg.finishLoader()
                if (!prev.isFailed && (!attachReader || prev.attachReader())) {
                    if (!isPrefetch) prev.promoteToUrgent()
                    return prev
                }
                inflight.remove(key, prev)
                continue
            }

            val action: () -> Unit = {
                try {
                    if (newSeg.isFailed || (newSeg.cancelled && newSeg.activeReaderCount <= 0)) {
                        newSeg.markFailed()
                    } else {
                        // Re-check cache after winning putIfAbsent (closes handoff race window).
                        val cached = segmentCache.getRetained(key)
                        if (cached != null) {
                            newSeg.publishCompletedBuffer(cached)
                        } else if (isPrefetch && !newSeg.isUrgent && isStalePrefetch(vKey, index)) {
                            // User already seeked away or switched videos; skip network call entirely.
                            newSeg.markFailed()
                        } else {
                            downloadSegmentProgressive(
                                baseUrl, md5Id, resId, serverTotalSize, index, vKey, key, newSeg, prefetchOffset
                            )
                        }
                    }
                } finally {
                    inflight.remove(key, newSeg)
                    newSeg.finishLoader()
                }
            }

            if (inline) {
                action()
            } else if (!isPrefetch || useUrgentPool) {
                // Foreground segment (and imminent boundary-crossing next segment) bypass prefetch queue.
                try {
                    urgentExecutor.execute(action)
                } catch (_: Exception) {
                    inflight.remove(key, newSeg)
                    newSeg.markFailed()
                    newSeg.finishLoader()
                }
            } else {
                try {
                    fetchExecutor.execute(PrioritizedTask(priority, taskSeq.incrementAndGet(), action))
                } catch (_: Exception) {
                    inflight.remove(key, newSeg)
                    newSeg.markFailed()
                    newSeg.finishLoader()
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

        var startAttempt = 0
        // Speculative hedged failover on urgent segments with multiple mirrors:
        // if primary delivers 0 bytes within hedgeDelayMs (1.2-2.5s), race backup mirror #1 in parallel.
        if (!target.isPrefetch && candidates.size > 1 && target.availableBytes == 0) {
            val hedgeResult = tryUrgentHedgedFirstAttempt(
                primaryBase = candidates[0],
                backupBase = candidates[1],
                serverTotalSize = serverTotalSize,
                token = token,
                index = index,
                expectedLen = expectedLen,
                key = key,
                target = target
            )
            when (hedgeResult) {
                HedgeAttemptResult.COMPLETED -> return
                HedgeAttemptResult.ABORTED -> {
                    target.markFailed()
                    return
                }
                HedgeAttemptResult.PRIMARY_FAILED_ONLY -> {
                    // Backup was never fired -> proceed immediately to candidates[1] at attempt 1.
                    startAttempt = 1
                }
                HedgeAttemptResult.BOTH_FAILED -> {
                    // Both candidates[0] and candidates[1] already tried -> advance to attempt 2.
                    startAttempt = 2
                }
            }
        }

        val maxAttempts = maxOf(3, candidates.size)
        for (attempt in startAttempt until maxAttempts) {
            // Abort immediately if this prefetch or abandoned 0-reader seek became stale.
            val staleNow = target.isFailed ||
                (target.cancelled && target.activeReaderCount <= 0) ||
                (target.isPrefetch && !target.isUrgent && isStalePrefetch(vKey, index)) ||
                (target.activeReaderCount <= 0 && !target.isPrefetch && isStalePrefetch(vKey, index))
            if (staleNow) {
                target.markFailed()
                return
            }
            val candidateBase = candidates[attempt % candidates.size]
            val segUrl = "$candidateBase/sora/$serverTotalSize/$token"
            val startedMs = System.currentTimeMillis()
            val canFailover = !target.isPrefetch && (attempt + 1 < maxAttempts)
            val outcome = streamSegmentOnce(segUrl, index, expectedLen, target, allowTrickleAbort = canFailover)
            val elapsedMs = System.currentTimeMillis() - startedMs
            if (outcome == StreamOutcome.OK && target.markComplete()) {
                hostHealth.recordSuccess(candidateBase, expectedLen.toLong(), elapsedMs)
                adaptivePrefetch.recordTransfer(expectedLen.toLong(), elapsedMs)
                // Insert into cache before inflight.remove() so concurrent callers never double-download.
                target.retainBufferForCache()?.let { segmentCache.putRetained(key, it) }
                return
            }
            hostHealth.recordFailure(candidateBase)
            if (outcome == StreamOutcome.ABORTED_STALE || Thread.currentThread().isInterrupted) {
                target.markFailed()
                return
            }
            // On permanent 403/404/410 with no untried backup host, fail fast instead of stalling.
            if (outcome == StreamOutcome.PERMANENT_ERROR && attempt + 1 >= candidates.size) {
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

    private enum class HedgeAttemptResult { COMPLETED, ABORTED, PRIMARY_FAILED_ONLY, BOTH_FAILED }

    private fun tryUrgentHedgedFirstAttempt(
        primaryBase: String,
        backupBase: String,
        serverTotalSize: Long,
        token: String,
        index: Int,
        expectedLen: Int,
        key: String,
        target: ProgressiveSegment
    ): HedgeAttemptResult {
        val primaryUrl = "$primaryBase/sora/$serverTotalSize/$token"
        val backupUrl = "$backupBase/sora/$serverTotalSize/$token"
        val winnerClaimed = AtomicBoolean(false)
        val hedgeFired = AtomicBoolean(false)
        val hedgeDone = CountDownLatch(1)
        val hedgeOutcome = AtomicReference<StreamOutcome?>(null)
        val hedgeElapsedRef = AtomicLong(0L)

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
                        val hStart = System.currentTimeMillis()
                        try {
                            val res = streamSegmentOnce(
                                segUrl = backupUrl,
                                index = index,
                                expectedLen = expectedLen,
                                target = target,
                                claimLock = winnerClaimed,
                                isSecondary = true,
                                cancelPeer = { target.activeCall?.cancel() },
                                allowTrickleAbort = true
                            )
                            hedgeElapsedRef.set(System.currentTimeMillis() - hStart)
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

        val pStart = System.currentTimeMillis()
        val pOutcome = streamSegmentOnce(
            segUrl = primaryUrl,
            index = index,
            expectedLen = expectedLen,
            target = target,
            claimLock = winnerClaimed,
            isSecondary = false,
            cancelPeer = { target.secondaryCall?.cancel() },
            allowTrickleAbort = true
        )
        val pElapsed = System.currentTimeMillis() - pStart
        timerFuture?.cancel(false)

        if (pOutcome == StreamOutcome.OK && target.markComplete()) {
            hostHealth.recordSuccess(primaryBase, expectedLen.toLong(), pElapsed)
            adaptivePrefetch.recordTransfer(expectedLen.toLong(), pElapsed)
            target.retainBufferForCache()?.let { segmentCache.putRetained(key, it) }
            return HedgeAttemptResult.COMPLETED
        }

        // If backup hedge was launched, wait for it to finish (it may have won the race!).
        if (hedgeFired.get()) {
            try {
                hedgeDone.await()
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return HedgeAttemptResult.ABORTED
            }
            val hOutcome = hedgeOutcome.get()
            if (hOutcome == StreamOutcome.OK && target.markComplete()) {
                val hElapsed = hedgeElapsedRef.get().coerceAtLeast(1L)
                hostHealth.recordSuccess(backupBase, expectedLen.toLong(), hElapsed)
                adaptivePrefetch.recordTransfer(expectedLen.toLong(), hElapsed)
                target.retainBufferForCache()?.let { segmentCache.putRetained(key, it) }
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
            return HedgeAttemptResult.BOTH_FAILED
        }

        if (pOutcome == StreamOutcome.ABORTED_STALE || (target.cancelled && target.activeReaderCount <= 0)) {
            return HedgeAttemptResult.ABORTED
        }
        hostHealth.recordFailure(primaryBase)
        return HedgeAttemptResult.PRIMARY_FAILED_ONLY
    }

    private enum class StreamOutcome { OK, RETRYABLE_ERROR, RATE_LIMITED, PERMANENT_ERROR, ABORTED_STALE, LOST_HEDGE }

    private fun streamSegmentOnce(
        segUrl: String,
        index: Int,
        expectedLen: Int,
        target: ProgressiveSegment,
        claimLock: AtomicBoolean? = null,
        isSecondary: Boolean = false,
        cancelPeer: (() -> Unit)? = null,
        allowTrickleAbort: Boolean = false
    ): StreamOutcome {
        var wonClaim = (claimLock == null)
        return try {
            val req = Request.Builder()
                .url(segUrl)
                .header("Referer", "https://abysscdn.com/")
                .header("Accept-Encoding", "identity")
                .build()
            val call = client.newCall(req)
            if (isSecondary) target.secondaryCall = call else target.activeCall = call
            if (target.isFailed || (target.cancelled && target.activeReaderCount <= 0)) {
                return StreamOutcome.ABORTED_STALE
            }
            if (claimLock != null && claimLock.get()) {
                return StreamOutcome.LOST_HEDGE
            }
            try {
                call.execute().use { resp ->
                    if (!resp.isSuccessful) {
                        hyLogW(TAG) { "streamSegment: segIndex=$index -> HTTP ${resp.code}" }
                        return when (resp.code) {
                            429, 503 -> StreamOutcome.RATE_LIMITED
                            403, 404, 410 -> StreamOutcome.PERMANENT_ERROR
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
                    val streamStartMs = System.currentTimeMillis()
                    var bytesReadThisAttempt = 0L
                    var totalRead = 0
                    var lastPublished = target.availableBytes
                    var scratchBuf: ByteArray? = null

                    // Hedged race: prove real payload bytes arrived before claiming single-writer ownership.
                    if (claimLock != null) {
                        val firstChunk = ByteArray(minOf(INITIAL_URGENT_CHUNK_BYTES, expectedLen))
                        val firstN = input.read(firstChunk, 0, firstChunk.size)
                        if (firstN <= 0) return StreamOutcome.RETRYABLE_ERROR
                        if (!claimLock.compareAndSet(false, true)) {
                            return StreamOutcome.LOST_HEDGE
                        }
                        wonClaim = true
                        cancelPeer?.invoke()
                        val dst = target.data
                        System.arraycopy(firstChunk, 0, dst, 0, firstN)
                        totalRead = firstN
                        bytesReadThisAttempt = firstN.toLong()
                        target.advancePublished(totalRead)
                        lastPublished = totalRead
                    }

                    // Allocate backing 2 MiB array only after HTTP 200 & Content-Length (and hedge win) pass.
                    val targetData = target.data
                    while (true) {
                        if (target.isFailed || ((call.isCanceled() || target.cancelled) && target.activeReaderCount <= 0)) {
                            return StreamOutcome.ABORTED_STALE
                        }
                        val avail = target.availableBytes
                        if (totalRead >= avail) {
                            // Zero-copy fast path with smaller initial chunks on urgent reads for faster TTFB.
                            val isUrgentStart = !target.isPrefetch && totalRead < INITIAL_URGENT_THRESHOLD
                            val chunkCap = if (isUrgentStart) INITIAL_URGENT_CHUNK_BYTES else STREAM_READ_BUF_BYTES
                            val maxChunk = minOf(chunkCap, expectedLen - totalRead)
                            if (maxChunk <= 0) {
                                // Peek for unexpected trailing bytes
                                if (input.read() != -1) return StreamOutcome.RETRYABLE_ERROR
                                break
                            }
                            val n = input.read(targetData, totalRead, maxChunk)
                            if (n == -1) break
                            totalRead += n
                            bytesReadThisAttempt += n
                            // Publish immediately during urgent TTFB phase; coalesce to 32 KiB chunks after.
                            if (isUrgentStart || totalRead - lastPublished >= STREAM_READ_BUF_BYTES || totalRead == expectedLen) {
                                target.advancePublished(totalRead)
                                lastPublished = totalRead
                            }
                            if (allowTrickleAbort && !target.isPrefetch &&
                                isTrickleStalled(System.currentTimeMillis() - streamStartMs, bytesReadThisAttempt, totalRead, expectedLen)
                            ) {
                                hyLogW(TAG) { "streamSegment: segIndex=$index bị bóp băng thông (<96 KB/s), cắt chuyển mirror khác" }
                                call.cancel()
                                return StreamOutcome.RETRYABLE_ERROR
                            }
                        } else {
                            // Retry overlap path: read into scratch buffer so already-published bytes stay immutable.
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
            if (target.isFailed || (target.activeReaderCount <= 0 && (target.cancelled || target.isPrefetch) && e is IOException)) {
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
        FeHlsEngine.clearCache()

        val correction = correctionFor(baseUrl, md5Id, resId, size)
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

        private var currentPos = startByte
        private var activeSeg: ProgressiveSegment? = null
        private var activeSegIndex: Int = -1
        private var activeSegOffset: Int = 0 // current read index inside activeSeg.data
        private var activeSegLimit: Int = 0  // max readable index inside activeSeg.data
        private var cachedMdatHeader: ByteArray? = null

        private fun detachActiveSeg() {
            activeSeg?.detachReader()
            activeSeg = null
            activeSegIndex = -1
        }

        private fun virtualToServer(virtualOffset: Long): Long {
            val insertAt = mdatInsertOffset ?: return virtualOffset
            return if (virtualOffset >= insertAt + 8L) virtualOffset - 8L else virtualOffset
        }

        override fun read(sink: Buffer, byteCount: Long): Long {
            if (currentPos > endByteInclusive || byteCount <= 0L) return -1L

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
                val vKey = videoKey(baseUrl, md5Id, resId, serverTotalSize)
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

            var seg = activeSeg
            if (seg == null || segIndex != activeSegIndex || posInSeg != activeSegOffset || activeSegOffset >= activeSegLimit) {
                detachActiveSeg()
                seg = getOrStartSegment(
                    baseUrl, md5Id, resId, serverTotalSize, segIndex,
                    prefetchAhead = adaptivePrefetch.currentAhead(),
                    inline = false,
                    attachReader = true,
                    boostNextPriority = (posInSeg >= FRAGMENT_SIZE / 2),
                    urgentNextPrefetch = (posInSeg >= (FRAGMENT_SIZE * 3) / 4)
                )
                if (seg == null) {
                    Log.e(TAG, "SegmentSource.read: segIndex=$segIndex ngoài phạm vi (serverPos=$serverPos serverTotalSize=$serverTotalSize)")
                    return -1L
                }
                activeSeg = seg
                activeSegIndex = segIndex
                activeSegOffset = posInSeg
                activeSegLimit = if (insertAt != null && currentPos < insertAt) {
                    minOf(seg.expectedLen, (insertAt - segStart).toInt())
                } else {
                    seg.expectedLen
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

            sink.write(seg.data, activeSegOffset, toWrite)
            activeSegOffset += toWrite
            currentPos += toWrite

            if (activeSegOffset >= seg.expectedLen) {
                detachActiveSeg()
            }
            return toWrite.toLong()
        }

        override fun timeout(): Timeout = Timeout.NONE

        override fun close() {
            detachActiveSeg()
            cachedMdatHeader = null
        }
    }
}
