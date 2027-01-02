package recloudstream

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayOutputStream
import java.util.Base64
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Pure JVM unit tests for Hydrax (HY server) codec, crypto, progressive streaming buffer,
 * LRU cache, URL/Range parsing, and MP4 box correction logic.
 */
class HydraxExtractorTest {

    // ===================== Base64Codec =====================

    @Test
    fun `Base64Codec matches java util Base64 across all byte values and lengths`() {
        val allBytes = ByteArray(256) { it.toByte() }
        for (len in listOf(0, 1, 2, 3, 4, 5, 16, 17, 18, 255, 256)) {
            val sample = allBytes.copyOf(len)
            val expectedPadded = Base64.getEncoder().encodeToString(sample)
            val expectedNoPad = expectedPadded.replace("=", "")
            assertEquals("padded len=$len", expectedPadded, Base64Codec.encode(sample, pad = true))
            assertEquals("nopad len=$len", expectedNoPad, Base64Codec.encode(sample, pad = false))
            assertArrayEquals("decode padded len=$len", sample, Base64Codec.decode(expectedPadded))
            assertArrayEquals("decode nopad len=$len", sample, Base64Codec.decode(expectedNoPad))
        }
    }

    @Test
    fun `doubleBase64Bytes matches original doubleBase64 string output`() {
        val sample = byteArrayOf(0x00, 0x01, 0x7F, 0x80.toByte(), 0xFE.toByte(), 0xFF.toByte(), 0x41, 0x42)
        val isoStr = String(sample, Charsets.ISO_8859_1)
        assertEquals(HydraxCrypto.doubleBase64(isoStr), HydraxCrypto.doubleBase64Bytes(sample))
    }

    // ===================== HydraxCrypto =====================

    @Test
    fun `AES CTR encrypt and decrypt roundtrip works`() {
        val key = HydraxCrypto.keyForString("123:slug-abc:456")
        val plain = """{"mp4":{"domains":["www.example.com"],"sources":[{"label":"1080p","size":12345678,"sub":"s1","res_id":1}]}}"""
        val cipherIso = HydraxCrypto.aesCtrEncryptToIso(plain, key)
        val decrypted = HydraxCrypto.aesCtrDecryptFromIso(cipherIso, key)
        assertEquals(plain, decrypted)
    }

    @Test
    fun `segmentToken is deterministic and matches manual crypto pipeline`() {
        val path = "/mp4/42/1/999999/2097152/0"
        val size = 999999L
        val expected = HydraxCrypto.doubleBase64(
            HydraxCrypto.aesCtrEncryptToIso(path, HydraxCrypto.keyForNumber(size))
        )
        assertEquals(expected, HydraxCrypto.segmentToken(path, size))
        // Second call hits cached key/iv + ThreadLocal cipher
        assertEquals(expected, HydraxCrypto.segmentToken(path, size))
    }

    @Test
    fun `bytesToHexLower produces exact lowercase hex`() {
        val b = byteArrayOf(0x00, 0x0F, 0x10, 0xAB.toByte(), 0xFF.toByte())
        assertEquals("000f10abff", HydraxCrypto.bytesToHexLower(b))
    }

    // ===================== HydraxPure URL & domain =====================

    @Test
    fun `isHydraxHost matches valid domains and rejects spoofed hosts`() {
        assertTrue(HydraxPure.isHydraxHost("https://abysscdn.com/?v=abc"))
        assertTrue(HydraxPure.isHydraxHost("https://www.abysscdn.com/?v=abc"))
        assertTrue(HydraxPure.isHydraxHost("https://abyssplayer.com/opymqxBrtY"))
        assertTrue(HydraxPure.isHydraxHost("https://short.icu/xyz123"))
        assertTrue(HydraxPure.isHydraxHost("https://playhydrax.com/?v=123"))
        assertTrue(HydraxPure.isHydraxHost("https://zplayer.io/?v=123"))

        assertFalse(HydraxPure.isHydraxHost("https://abysscdn.com.evil.com/?v=abc"))
        assertFalse(HydraxPure.isHydraxHost("https://not-abysscdn.com/?v=abc"))
        assertFalse(HydraxPure.isHydraxHost("https://pl.vlogphim.net/m3u8/abc"))
        assertFalse(HydraxPure.isHydraxHost("not a url"))
    }

    @Test
    fun `extractVideoId handles query path trailing slash fragments and encoded values`() {
        assertEquals("abc123", HydraxPure.extractVideoId("https://abysscdn.com/?v=abc123"))
        assertEquals("abc=1", HydraxPure.extractVideoId("https://abysscdn.com/?foo=bar&v=abc%3D1&x=2"))
        assertEquals("opymqxBrtY", HydraxPure.extractVideoId("https://abyssplayer.com/opymqxBrtY"))
        assertEquals("opymqxBrtY", HydraxPure.extractVideoId("https://abyssplayer.com/opymqxBrtY/?t=10#top"))
        assertEquals("xyz123", HydraxPure.extractVideoId("https://short.icu/xyz123/"))
        assertEquals("fallback", HydraxPure.extractVideoId("https://abyssplayer.com/?v=fallback"))
    }

    @Test
    fun `normalizeBaseDomain preserves two-label domains and strips subdomains`() {
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("www.example.com"))
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("cdn.example.com"))
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("example.com"))
        assertEquals("abyss.to", HydraxPure.normalizeBaseDomain("abyss.to"))
    }

    // ===================== HydraxPure parseRange =====================

    @Test
    fun `parseRange handles standard open-ended suffix and invalid ranges`() {
        assertEquals(0L to 999L, HydraxPure.parseRange(null, 1000L))
        assertEquals(0L to 99L, HydraxPure.parseRange("bytes=0-99", 1000L))
        assertEquals(500L to 999L, HydraxPure.parseRange("bytes=500-", 1000L))
        assertEquals(800L to 999L, HydraxPure.parseRange("bytes=800-5000", 1000L))
        assertEquals(900L to 999L, HydraxPure.parseRange("bytes=-100", 1000L))
        assertEquals(0L to 999L, HydraxPure.parseRange("bytes=-5000", 1000L))
        assertEquals(0L to -1L, HydraxPure.parseRange("bytes=0-10", 0L))
        assertEquals(0L to -1L, HydraxPure.parseRange("bytes=-0", 1000L))
        // Overshoot preserves start > endInclusive for 416 / stale-session detection
        val (s, e) = HydraxPure.parseRange("bytes=2000-", 1000L)
        assertTrue(s > e)
    }

    // ===================== ProgressiveSegment =====================

    @Test
    fun `ProgressiveSegment streams bytes before download finishes and deduplicates retry overlap`() {
        val total = 1024
        val expected = ByteArray(total) { (it * 31 and 0xFF).toByte() }
        val seg = ProgressiveSegment(total)
        val receivedFirstChunk = CountDownLatch(1)
        val readerDone = CountDownLatch(1)
        val readOut = ByteArray(total)
        val error = AtomicBoolean(false)

        val reader = Thread {
            try {
                var pos = 0
                while (pos < total) {
                    val avail = seg.awaitMoreThan(pos, 5000L)
                    if (avail <= pos) {
                        error.set(true)
                        return@Thread
                    }
                    val n = avail - pos
                    System.arraycopy(seg.data, pos, readOut, pos, n)
                    if (pos == 0) receivedFirstChunk.countDown()
                    pos += n
                }
            } finally {
                readerDone.countDown()
            }
        }
        reader.start()

        // Publish first chunk (simulates partial attempt 0)
        seg.publish(expected, 0, 256, 0)
        assertTrue("reader should receive first chunk before full segment completes", receivedFirstChunk.await(2, TimeUnit.SECONDS))
        assertFalse(seg.isComplete)

        // Simulate retry re-sending overlapping bytes [0..512) with tampered early byte that must NOT overwrite
        val retryChunk = expected.copyOfRange(0, 512)
        retryChunk[0] = (expected[0].toInt() xor 0xFF).toByte()
        seg.publish(retryChunk, 0, retryChunk.size, 0)
        seg.publish(expected, 512, 512, 512)
        assertTrue(seg.markComplete())
        assertTrue(readerDone.await(2, TimeUnit.SECONDS))
        assertFalse(error.get())
        assertArrayEquals(expected, readOut)
    }

    @Test
    fun `ProgressiveSegment wakes readers immediately on failure`() {
        val seg = ProgressiveSegment(512)
        val woken = CountDownLatch(1)
        val result = AtomicInteger(-1)
        Thread {
            result.set(seg.awaitMoreThan(0, 10_000L))
            woken.countDown()
        }.start()
        Thread.sleep(30)
        seg.markFailed()
        assertTrue(woken.await(2, TimeUnit.SECONDS))
        assertEquals(0, result.get())
        assertTrue(seg.isFailed)
    }

    // ===================== ByteLruCache =====================

    @Test
    fun `ByteLruCache evicts least recently used entries cleanly`() {
        val cache = ByteLruCache(maxBytes = 10)
        cache.put("a", ByteArray(4) { 1 })
        cache.put("b", ByteArray(4) { 2 })
        // Touch "a" so "b" becomes LRU
        assertNotNull(cache.get("a"))
        cache.put("c", ByteArray(4) { 3 })
        assertTrue(cache.contains("a"))
        assertFalse(cache.contains("b"))
        assertTrue(cache.contains("c"))
        assertEquals(8L, cache.currentBytes())

        // Overwriting existing key updates total byte size accurately
        cache.put("a", ByteArray(6) { 9 })
        assertEquals(10L, cache.currentBytes())
    }

    // ===================== MP4 box detection =====================

    private fun box(type: String, payload: ByteArray): ByteArray {
        val out = ByteArrayOutputStream()
        val size = 8 + payload.size
        out.write((size ushr 24) and 0xFF)
        out.write((size ushr 16) and 0xFF)
        out.write((size ushr 8) and 0xFF)
        out.write(size and 0xFF)
        out.write(type.toByteArray(Charsets.US_ASCII))
        out.write(payload)
        return out.toByteArray()
    }

    private fun uint32BE(v: Int): ByteArray = byteArrayOf(
        ((v ushr 24) and 0xFF).toByte(),
        ((v ushr 16) and 0xFF).toByte(),
        ((v ushr 8) and 0xFF).toByte(),
        (v and 0xFF).toByte()
    )

    @Test
    fun `detectCorrectTotalSize returns null for valid MP4`() {
        val ftyp = box("ftyp", ByteArray(16))
        val moov = box("moov", ByteArray(24))
        val mdatPayload = ByteArray(100)
        val mdat = box("mdat", mdatPayload)
        val total = (ftyp.size + moov.size + mdat.size).toLong()
        val seg0 = ftyp + moov + mdat
        assertNull(HydraxPure.detectCorrectTotalSize(total, seg0))
    }

    @Test
    fun `detectCorrectTotalSize catches missing 8-byte mdat header via stco`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        // Build moov -> trak -> stco pointing to moovEnd + 8
        val stcoPlaceholder = box("stco", uint32BE(0) + uint32BE(1) + uint32BE(0))
        val trakPlaceholder = box("trak", stcoPlaceholder)
        val moovSize = 8 + trakPlaceholder.size
        val moovEnd = ftyp.size + moovSize
        val expectedChunkOffset = moovEnd + 8

        val stco = box("stco", uint32BE(0) + uint32BE(1) + uint32BE(expectedChunkOffset))
        val trak = box("trak", stco)
        val moov = box("moov", trak)
        val fakeRawPayload = ByteArray(64) { 0x11 }
        val declaredTotal = (ftyp.size + moov.size + fakeRawPayload.size).toLong()
        val seg0 = ftyp + moov + fakeRawPayload

        val correction = HydraxPure.detectCorrectTotalSize(declaredTotal, seg0)
        assertNotNull(correction)
        assertEquals(declaredTotal + 8L, correction!!.realTotalSize)
        assertEquals(moovEnd.toLong(), correction.mdatInsertOffset)
    }

    @Test
    fun `detectCorrectTotalSize safely ignores mdat size 0 extending to EOF`() {
        val ftyp = box("ftyp", ByteArray(16))
        val moov = box("moov", ByteArray(24))
        val mdatZero = uint32BE(0) + "mdat".toByteArray(Charsets.US_ASCII) + ByteArray(64)
        val seg0 = ftyp + moov + mdatZero
        assertNull(HydraxPure.detectCorrectTotalSize(seg0.size.toLong(), seg0))
    }

    @Test
    fun `detectCorrectTotalSize rejects absurd ftypSize without crashing`() {
        val bad = byteArrayOf(0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte()) +
            "ftyp".toByteArray(Charsets.US_ASCII) + ByteArray(64)
        assertNull(HydraxPure.detectCorrectTotalSize(1000L, bad))
    }

    @Test
    fun `detectCorrectTotalSize handles mdat size mismatch within plausible bound`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        val moov = box("moov", ByteArray(24)) // 32B
        val mdatHeader = uint32BE(500) + "mdat".toByteArray(Charsets.US_ASCII) + ByteArray(64)
        val seg0 = ftyp + moov + mdatHeader
        val declaredTotal = 500L // real = 24 + 32 + 500 = 556
        val correction = HydraxPure.detectCorrectTotalSize(declaredTotal, seg0)
        assertNotNull(correction)
        assertEquals(556L, correction!!.realTotalSize)
        assertNull(correction.mdatInsertOffset)
    }

    @Test
    fun `findEarliestChunkOffsetInMoov does not overflow on giant boxSize`() {
        // Construct box with 32-bit size 0x80000010 (negative if cast to Int)
        val badBox = byteArrayOf(0x80.toByte(), 0x00, 0x00, 0x10) +
            "trak".toByteArray(Charsets.US_ASCII) + ByteArray(32)
        assertNull(HydraxPure.findEarliestChunkOffsetInMoov(badBox, 0, badBox.size))
    }

    @Test
    fun `ProgressiveSegment incremental detection returns before full 2MB completes`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        val moov = box("moov", ByteArray(24)) // 32B
        val mdatHdr = uint32BE(500) + "mdat".toByteArray(Charsets.US_ASCII) // 8B
        val seg0 = ProgressiveSegment(2097152)
        // Only publish the first 64 bytes of a 2 MiB segment!
        val prefix = ftyp + moov + mdatHdr
        seg0.publish(prefix, 0, prefix.size, 0)

        val result = HydraxPure.detectCorrectTotalSize(500L, seg0)
        assertTrue(result is HydraxPure.DetectionResult.Corrected)
        val correction = (result as HydraxPure.DetectionResult.Corrected).correction
        assertEquals(556L, correction.realTotalSize)
    }

    // ===================== Round 2: Zero-copy, promotion, adaptive prefetch, failover =====================

    @Test
    fun `ProgressiveSegment advancePublished streams zero-copy and promoteToUrgent clears prefetch flag`() {
        val seg = ProgressiveSegment(1024, isPrefetch = true)
        assertTrue(seg.isPrefetch)
        assertFalse(seg.isUrgent)
        seg.promoteToUrgent()
        assertFalse(seg.isPrefetch)
        assertTrue(seg.isUrgent)

        val woken = CountDownLatch(1)
        val seenAvail = AtomicInteger(0)
        Thread {
            seenAvail.set(seg.awaitMoreThan(0, 5000L))
            woken.countDown()
        }.start()

        Thread.sleep(20)
        seg.data[0] = 0x42
        seg.data[1] = 0x43
        seg.advancePublished(2)
        assertTrue(woken.await(2, TimeUnit.SECONDS))
        assertEquals(2, seenAvail.get())
        assertEquals(0x42.toByte(), seg.data[0])
        assertEquals(0x43.toByte(), seg.data[1])
    }

    @Test
    fun `AdaptivePrefetchController scales window with EWMA throughput`() {
        val ctrl = AdaptivePrefetchController(minAhead = 2, defaultAhead = 4, maxAhead = 8)
        assertEquals(4, ctrl.currentAhead()) // no samples yet

        // Slow network: 500 KB/s
        ctrl.recordTransfer(500_000L, 1000L)
        assertEquals(2, ctrl.currentAhead())

        // Fast network samples push EWMA into 4-8 MB/s tier (maxAhead - 1 = 7)
        repeat(6) { ctrl.recordTransfer(6_000_000L, 1000L) }
        assertEquals(7, ctrl.currentAhead())

        // Ultra-fast network samples push EWMA >= 8 MB/s -> full maxAhead (8)
        repeat(6) { ctrl.recordTransfer(12_000_000L, 1000L) }
        assertEquals(8, ctrl.currentAhead())
    }

    @Test
    fun `HostHealthTracker routes around failed hosts and prefers fastest healthy host`() {
        val tracker = HostHealthTracker()
        val a = "https://s1.a.com"
        val b = "https://s1.b.com"
        val c = "https://s1.c.com"
        val all = listOf(a, b, c)

        val now = 100_000L
        // Initial order preserved
        assertEquals(all, tracker.orderCandidates(all, now))

        // Host a fails, host c is faster than host b
        tracker.recordFailure(a, now)
        tracker.recordSuccess(b, 800L)
        tracker.recordSuccess(c, 250L)
        assertEquals(listOf(c, b, a), tracker.orderCandidates(all, now + 1000L))

        // Host a recovers after cooldown expires
        val afterCooldown = now + 60_000L
        val orderedAfter = tracker.orderCandidates(all, afterCooldown)
        assertEquals(c, orderedAfter.first())
        assertTrue(orderedAfter.contains(a))
    }

    // ===================== Round 3: 32-bit armeabi-v7a TV 12 RAM/GC optimizations =====================

    @Test
    fun `Base64Codec decode handles whitespace, URL-safe chars, and rejects invalid chars`() {
        val sample = byteArrayOf(0x00, 0xFB.toByte(), 0xFF.toByte(), 0x41, 0x42)
        val encoded = Base64Codec.encode(sample, pad = true)
        val withWs = "  ${encoded.substring(0, 3)}\n\t${encoded.substring(3)}  "
        assertArrayEquals(sample, Base64Codec.decode(withWs))

        val urlSafe = encoded.replace('+', '-').replace('/', '_').replace("=", "")
        assertArrayEquals(sample, Base64Codec.decode(urlSafe))

        assertArrayEquals(
            encoded.toByteArray(Charsets.US_ASCII),
            Base64Codec.encodeToAsciiBytes(sample, pad = true)
        )

        var threw = false
        try {
            Base64Codec.decode("AB\$D")
        } catch (_: IllegalArgumentException) {
            threw = true
        }
        assertTrue("Expected IllegalArgumentException for invalid Base64 char", threw)

        var threwLen = false
        try {
            Base64Codec.decode("A")
        } catch (_: IllegalArgumentException) {
            threwLen = true
        }
        assertTrue("Expected IllegalArgumentException for invalid Base64 length (mod 4 == 1)", threwLen)
    }

    @Test
    fun `ProgressiveSegment allocates backing buffer lazily so cancelled prefetches allocate 0 bytes`() {
        val seg = ProgressiveSegment(2 * 1024 * 1024, isPrefetch = true)
        assertFalse("Backing 2 MiB array must not be allocated before download begins", seg.isBufferAllocated)
        seg.markFailed()
        assertFalse("Failing before reading must keep backing buffer unallocated", seg.isBufferAllocated)

        val live = ProgressiveSegment(64, isPrefetch = false)
        assertFalse(live.isBufferAllocated)
        live.publish(byteArrayOf(1, 2, 3), 0, 3, 0)
        assertTrue(live.isBufferAllocated)
        assertEquals(3, live.availableBytes)
    }

    @Test
    fun `ByteLruCache evictNotMatchingPrefix drops previous episode segments cleanly`() {
        val cache = ByteLruCache(maxBytes = 100)
        cache.put("ep1|0", ByteArray(20))
        cache.put("ep1|1", ByteArray(20))
        cache.put("ep2|0", ByteArray(25))
        assertEquals(65L, cache.currentBytes())

        val evicted = cache.evictNotMatchingPrefix("ep2|")
        assertEquals(2, evicted)
        assertEquals(25L, cache.currentBytes())
        assertFalse(cache.contains("ep1|0"))
        assertFalse(cache.contains("ep1|1"))
        assertTrue(cache.contains("ep2|0"))
    }

    @Test
    fun `computeMemoryProfile scales cache and prefetch safely for 32-bit 1-2GB Android TV 12`() {
        val low1gb = HydraxPure.computeMemoryProfile(heapMb = 192L, cpuCores = 4)
        assertEquals(14L * 1024 * 1024, low1gb.cacheMaxBytes)
        assertEquals(1, low1gb.poolMaxSpareBuffers)
        assertEquals(1, low1gb.prefetchMin)
        assertEquals(2, low1gb.prefetchDefault)
        assertEquals(4, low1gb.prefetchMax)
        assertEquals(2, low1gb.prefetchThreads)

        val tv2gb = HydraxPure.computeMemoryProfile(heapMb = 256L, cpuCores = 4)
        assertEquals(26L * 1024 * 1024, tv2gb.cacheMaxBytes)
        assertEquals(2, tv2gb.poolMaxSpareBuffers)
        assertEquals(3, tv2gb.prefetchDefault)
        assertEquals(5, tv2gb.prefetchMax)
        assertEquals(3, tv2gb.prefetchThreads)

        val mid3gb = HydraxPure.computeMemoryProfile(heapMb = 384L, cpuCores = 4)
        assertEquals(44L * 1024 * 1024, mid3gb.cacheMaxBytes)
        assertEquals(8, mid3gb.prefetchMax)
        assertEquals(2, mid3gb.prefetchThreads) // capped by 4 cores / 2

        val high8gb = HydraxPure.computeMemoryProfile(heapMb = 768L, cpuCores = 8)
        assertEquals(72L * 1024 * 1024, high8gb.cacheMaxBytes)
        assertEquals(10, high8gb.prefetchMax)
        assertEquals(4, high8gb.prefetchThreads)
    }

    @Test
    fun `ProgressiveSegment publishCompleted adopts cached array with zero copy`() {
        val cached = ByteArray(1024) { (it and 0xFF).toByte() }
        val seg = ProgressiveSegment(1024, isPrefetch = false)
        assertFalse(seg.isBufferAllocated)
        assertTrue(seg.publishCompleted(cached))
        assertTrue(seg.isComplete)
        assertEquals(1024, seg.availableBytes)
        assertTrue("publishCompleted must reuse cached ByteArray directly without 2 MiB copy", seg.data === cached)
    }

    @Test
    fun `ProgressiveSegment tracks active readers and race-free cancel flag across seek promotion`() {
        val seg = ProgressiveSegment(1024, isPrefetch = true)
        assertEquals(0, seg.activeReaderCount)
        assertFalse(seg.cancelled)

        seg.cancel()
        assertTrue(seg.cancelled)

        // Promoting a segment for an active seek clears cancelled flag cleanly.
        seg.attachReader()
        seg.promoteToUrgent()
        assertEquals(1, seg.activeReaderCount)
        assertFalse(seg.cancelled)
        assertTrue(seg.isUrgent)
        assertFalse(seg.isPrefetch)

        seg.detachReader()
        assertEquals(0, seg.activeReaderCount)
    }

    // ===================== Round 4: Comprehensive HY optimization tests =====================

    @Test
    fun `HostHealthTracker normalizes throughput per MiB and explores untried mirrors when primary is slow`() {
        val tracker = HostHealthTracker()
        val slowTail = "https://s1.slow.com"
        val fastFull = "https://s1.fast.com"
        val untried = "https://s1.untried.com"

        // Tiny 50 KiB tail in 150 ms (~3145 ms/MiB) MUST lose to full 2 MiB in 600 ms (~300 ms/MiB).
        tracker.recordSuccess(slowTail, bytes = 50L * 1024, durationMs = 150L)
        tracker.recordSuccess(fastFull, bytes = 2L * 1024 * 1024, durationMs = 600L)

        // Untried mirror (baseline 2000 ms/MiB) must outrank throttled slowTail (~3145 ms/MiB),
        // while fastFull (~300 ms/MiB) stays first.
        assertEquals(
            listOf(fastFull, untried, slowTail),
            tracker.orderCandidates(listOf(slowTail, fastFull, untried))
        )

        // Adaptive hedge delay bounds: default 1600ms, fast clamped to 1200ms, slow clamped to 2500ms.
        assertEquals(1600L, tracker.computeHedgeDelayMs(untried))
        assertEquals(1200L, tracker.computeHedgeDelayMs(fastFull))
        assertEquals(2500L, tracker.computeHedgeDelayMs(slowTail))
    }

    @Test
    fun `detectCorrectTotalSize finds missing mdat header even when free box precedes moov`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        val free = box("free", ByteArray(24)) // 32B
        val stcoPlaceholder = box("stco", uint32BE(0) + uint32BE(1) + uint32BE(0))
        val trakPlaceholder = box("trak", stcoPlaceholder)
        val moovSize = 8 + trakPlaceholder.size
        val moovEnd = ftyp.size + free.size + moovSize
        val expectedChunkOffset = moovEnd + 8

        val stco = box("stco", uint32BE(0) + uint32BE(1) + uint32BE(expectedChunkOffset))
        val trak = box("trak", stco)
        val moov = box("moov", trak)
        val rawPayload = ByteArray(64) { 0x22 }
        val declaredTotal = (ftyp.size + free.size + moov.size + rawPayload.size).toLong()
        val seg0 = ftyp + free + moov + rawPayload

        val correction = HydraxPure.detectCorrectTotalSize(declaredTotal, seg0)
        assertNotNull("Expected missing mdat header detection past free box", correction)
        assertEquals(declaredTotal + 8L, correction!!.realTotalSize)
        assertEquals(moovEnd.toLong(), correction.mdatInsertOffset)
    }

    @Test
    fun `detectCorrectTotalSize exits immediately without stalling when giant movie moov exceeds 2 MiB seg0`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        // Declare a 3 MiB moov box inside a 2 MiB seg0 where only the first 64 bytes have arrived!
        val giantMoovHeader = uint32BE(3 * 1024 * 1024) + "moov".toByteArray(Charsets.US_ASCII) + ByteArray(32)
        val seg0 = ProgressiveSegment(2 * 1024 * 1024)
        val prefix = ftyp + giantMoovHeader
        seg0.publish(prefix, 0, prefix.size, 0)

        val result = HydraxPure.detectCorrectTotalSize(declaredTotalSize = 100L * 1024 * 1024, seg0 = seg0)
        assertEquals(HydraxPure.DetectionResult.NoCorrection, result)
    }

    @Test
    fun `ProgressiveSegment Dekker lock-free advancePublished never misses reader wakeups`() {
        val total = 16 * 1024
        val expected = ByteArray(total) { (it * 7 and 0xFF).toByte() }
        val seg = ProgressiveSegment(total, isPrefetch = false)
        val readOut = ByteArray(total)
        val done = CountDownLatch(1)
        val failed = AtomicBoolean(false)

        val reader = Thread {
            try {
                var pos = 0
                while (pos < total) {
                    val avail = seg.awaitMoreThan(pos, 5000L)
                    if (avail <= pos) {
                        failed.set(true)
                        return@Thread
                    }
                    System.arraycopy(seg.data, pos, readOut, pos, avail - pos)
                    pos = avail
                }
            } finally {
                done.countDown()
            }
        }
        reader.start()

        // Stream in tiny 128-byte increments exercising lock-free & waiter-wakeup transitions.
        val dst = seg.data
        var written = 0
        while (written < total) {
            val step = minOf(128, total - written)
            System.arraycopy(expected, written, dst, written, step)
            written += step
            seg.advancePublished(written)
            if (written % 1024 == 0) Thread.yield()
        }
        assertTrue(seg.markComplete())
        assertTrue(done.await(3, TimeUnit.SECONDS))
        assertFalse(failed.get())
        assertArrayEquals(expected, readOut)
    }

    // ===================== Round 5: Zero-alloc buffer pool, mirror striping, moov prefix =====================

    @Test
    fun `FragmentBufferPool and RefCountedBuffer recycle exact array without use-after-free`() {
        val pool = FragmentBufferPool(fragmentSize = 1024, maxSpareBuffers = 2)
        val b1 = pool.acquire(1024)
        val raw1 = b1.bytes
        assertEquals(1, b1.refCount())
        assertEquals(0, pool.spareCount())

        // Retain simulates a second owner (e.g. cache + active reader).
        assertTrue(b1.retain())
        assertEquals(2, b1.refCount())

        // Releasing first owner must NOT recycle while second owner still holds it.
        b1.release()
        assertEquals(1, b1.refCount())
        assertEquals(0, pool.spareCount())

        // Releasing last owner recycles array into pool and prevents future retain().
        b1.release()
        assertEquals(0, b1.refCount())
        assertFalse(b1.retain())
        assertEquals(1, pool.spareCount())

        // Next acquire reuses exact same ByteArray instance (zero mmap/GC allocation).
        val b2 = pool.acquire(1024)
        assertTrue("Expected pool to hand back exact recycled ByteArray", b2.bytes === raw1)
        assertEquals(0, pool.spareCount())

        // Non-fragment tail size bypasses pool completely.
        val tail = pool.acquire(500)
        tail.release()
        assertEquals(0, pool.spareCount())

        b2.release()
        assertEquals(1, pool.spareCount())
        pool.clear()
        assertEquals(0, pool.spareCount())
    }

    @Test
    fun `PooledByteLruCache recycles evicted buffers only after active readers detach`() {
        val pool = FragmentBufferPool(fragmentSize = 1024, maxSpareBuffers = 2)
        val cache = PooledByteLruCache(maxBytes = 2048)

        val bufA = pool.acquire(1024)
        val rawA = bufA.bytes
        val bufB = pool.acquire(1024)
        val bufC = pool.acquire(1024)

        // Transfer cache ownership.
        cache.putRetained("v|0", bufA)
        cache.putRetained("v|1", bufB)
        assertEquals(2048L, cache.currentBytes())

        // Reader retains "v|0" before it gets evicted by "v|2".
        val readerRef = cache.getRetained("v|0")!!
        assertEquals(2, readerRef.refCount())
        // Touch "v|1" so "v|0" becomes LRU and gets evicted when "v|2" is inserted.
        val tmpB = cache.getRetained("v|1")!!
        tmpB.release()
        cache.putRetained("v|2", bufC)
        assertFalse(cache.contains("v|0"))
        // Must STILL not be recycled because readerRef holds 1 ref!
        assertEquals(0, pool.spareCount())
        assertEquals(1, readerRef.refCount())

        // Once reader finishes, rawA recycles straight into pool.
        readerRef.release()
        assertEquals(1, pool.spareCount())
        val reused = pool.acquire(1024)
        assertTrue(reused.bytes === rawA)
        reused.release()
        cache.clear()
        assertEquals(2, pool.spareCount()) // capped by maxSpareBuffers = 2
    }

    @Test
    fun `HostHealthTracker pickPrefetchMirror stripes across healthy fast mirrors and skips slow or failed ones`() {
        val tracker = HostHealthTracker()
        val m1 = "https://s1.m1.com"
        val m2 = "https://s1.m2.com"
        val m3Slow = "https://s1.slow.com"
        val m4Dead = "https://s1.dead.com"
        val now = 200_000L

        tracker.recordSuccess(m1, bytes = 2L * 1024 * 1024, durationMs = 400L) // 200 ms/MiB
        tracker.recordSuccess(m2, bytes = 2L * 1024 * 1024, durationMs = 600L) // 300 ms/MiB (within 2x)
        tracker.recordSuccess(m3Slow, bytes = 2L * 1024 * 1024, durationMs = 3000L) // 1500 ms/MiB (>2x!)
        tracker.recordFailure(m4Dead, now)

        val ordered = tracker.orderCandidates(listOf(m1, m2, m3Slow, m4Dead), now + 1000L)
        assertEquals(m1, tracker.pickPrefetchMirror(ordered, prefetchOffset = 1, nowMs = now + 1000L))
        assertEquals(m2, tracker.pickPrefetchMirror(ordered, prefetchOffset = 2, nowMs = now + 1000L))
        assertEquals(m1, tracker.pickPrefetchMirror(ordered, prefetchOffset = 3, nowMs = now + 1000L))
    }

    @Test
    fun `HydraxPure findMoovPrefixEnd locates faststart moov and ignores non-faststart or giant moov`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        val free = box("free", ByteArray(16)) // 24B
        val moov = box("moov", ByteArray(64)) // 72B
        val mdat = box("mdat", ByteArray(128))

        val faststart = ProgressiveSegment.completed(ftyp + free + moov + mdat)
        assertEquals(ftyp.size + free.size + moov.size, HydraxPure.findMoovPrefixEnd(faststart))

        // Non-faststart (mdat before moov) -> null
        val nonFaststart = ProgressiveSegment.completed(ftyp + mdat + moov)
        assertNull(HydraxPure.findMoovPrefixEnd(nonFaststart))

        // Oversized moov exceeding maxPrefixBytes -> null
        assertNull(HydraxPure.findMoovPrefixEnd(faststart, maxPrefixBytes = 64))
    }

    @Test
    fun `MemoryPressureGuard assess classifies NORMAL, ELEVATED, and CRITICAL heap ratios`() {
        val maxMem = 1000L
        assertEquals(MemoryPressureGuard.PressureLevel.NORMAL, MemoryPressureGuard.assess(maxMem, 500L)) // 50% free
        assertEquals(MemoryPressureGuard.PressureLevel.NORMAL, MemoryPressureGuard.assess(maxMem, 780L)) // 22% free
        assertEquals(MemoryPressureGuard.PressureLevel.ELEVATED, MemoryPressureGuard.assess(maxMem, 781L)) // 21.9% free
        assertEquals(MemoryPressureGuard.PressureLevel.ELEVATED, MemoryPressureGuard.assess(maxMem, 860L)) // 14% free
        assertEquals(MemoryPressureGuard.PressureLevel.CRITICAL, MemoryPressureGuard.assess(maxMem, 861L)) // 13.9% free
        assertEquals(MemoryPressureGuard.PressureLevel.CRITICAL, MemoryPressureGuard.assess(maxMem, 1200L)) // clamped
        assertEquals(MemoryPressureGuard.PressureLevel.NORMAL, MemoryPressureGuard.assess(0L, 0L))
    }

    @Test
    fun `isTrickleStalled flags mid-stream throttled sockets while ignoring short warmups and near-EOF`() {
        val expected = 2 * 1024 * 1024
        // Too early (< 3.5s) -> never abort
        assertFalse(isTrickleStalled(elapsedMs = 3_499L, bytesReadInAttempt = 1024L, totalRead = 1024, expectedLen = expected))
        // Near EOF (<= 256 KiB left) -> let finish
        assertFalse(isTrickleStalled(elapsedMs = 5_000L, bytesReadInAttempt = 1024L, totalRead = expected - 256 * 1024, expectedLen = expected))
        // Throttled (< 96 KiB/s after >= 3.5s with > 256 KiB remaining) -> abort & failover!
        assertTrue(isTrickleStalled(elapsedMs = 4_000L, bytesReadInAttempt = 100L * 1024L, totalRead = 100 * 1024, expectedLen = expected))
        // Healthy (>= 96 KiB/s) -> keep downloading
        assertFalse(isTrickleStalled(elapsedMs = 4_000L, bytesReadInAttempt = 512L * 1024L, totalRead = 512 * 1024, expectedLen = expected))
    }

    @Test
    fun `ByteLruCache and PooledByteLruCache trimToMaxBytes shrink gracefully and recycle pooled buffers`() {
        val byteCache = ByteLruCache(maxBytes = 300L)
        byteCache.put("a", ByteArray(100))
        byteCache.put("b", ByteArray(100))
        byteCache.put("c", ByteArray(100))
        assertEquals(300L, byteCache.currentBytes())
        byteCache.trimToMaxBytes(150L)
        assertEquals(100L, byteCache.currentBytes())
        assertFalse(byteCache.contains("a"))
        assertFalse(byteCache.contains("b"))
        assertTrue(byteCache.contains("c"))

        val pool = FragmentBufferPool(fragmentSize = 1024, maxSpareBuffers = 3)
        val pooledCache = PooledByteLruCache(maxBytes = 3072L)
        pooledCache.putRetained("k1", pool.acquire(1024))
        pooledCache.putRetained("k2", pool.acquire(1024))
        pooledCache.putRetained("k3", pool.acquire(1024))
        assertEquals(0, pool.spareCount())

        pooledCache.trimToMaxBytes(1024L)
        assertEquals(1024L, pooledCache.currentBytes())
        assertFalse(pooledCache.contains("k1"))
        assertFalse(pooledCache.contains("k2"))
        assertTrue(pooledCache.contains("k3"))
        assertEquals(2, pool.spareCount())
    }

    // ===================== Round 6: Exact-goal wakeups, TTFB hedging, seek gating, tail moov =====================

    @Test
    fun `ProgressiveSegment exact-goal Dekker wakeup handles staggered multi-reader deep seeks without missed wakeups`() {
        val total = 16 * 1024
        val expected = ByteArray(total) { (it * 29 and 0xFF).toByte() }
        val seg = ProgressiveSegment(total, isPrefetch = false)

        val nearGoal = 1024
        val deepGoal = 14 * 1024
        val nearWoken = CountDownLatch(1)
        val deepWoken = CountDownLatch(1)
        val nearAvail = AtomicInteger(0)
        val deepAvail = AtomicInteger(0)

        val tNear = Thread {
            nearAvail.set(seg.awaitAtLeast(nearGoal, 5_000L))
            nearWoken.countDown()
        }
        val tDeep = Thread {
            deepAvail.set(seg.awaitAtLeast(deepGoal, 5_000L))
            deepWoken.countDown()
        }
        tNear.start()
        tDeep.start()
        Thread.sleep(25)

        val dst = seg.data
        var written = 0
        while (written < total) {
            val step = minOf(64, total - written)
            System.arraycopy(expected, written, dst, written, step)
            written += step
            seg.advancePublished(written)
            if (written == nearGoal) {
                assertTrue("Near reader must wake immediately once 1 KiB arrives", nearWoken.await(2, TimeUnit.SECONDS))
                assertTrue(nearAvail.get() >= nearGoal)
                // Deep reader must still be waiting until 14 KiB arrives.
                assertEquals(1L, deepWoken.count)
            }
        }
        assertTrue(seg.markComplete())
        assertTrue("Deep reader must wake cleanly once 14 KiB arrives", deepWoken.await(2, TimeUnit.SECONDS))
        assertTrue(deepAvail.get() >= deepGoal)
    }

    @Test
    fun `ProgressiveSegment promoteToUrgent returns true strictly once and records promotedAtMs`() {
        val seg = ProgressiveSegment(1024, isPrefetch = true)
        assertEquals(0L, seg.promotedAtMs)
        assertTrue(seg.promoteToUrgent())
        assertTrue(seg.promotedAtMs > 0L)
        assertFalse("Second promotion must be idempotent", seg.promoteToUrgent())

        val alreadyUrgent = ProgressiveSegment(1024, isPrefetch = false)
        assertFalse("Non-prefetch segment must return false on promoteToUrgent", alreadyUrgent.promoteToUrgent())
    }

    @Test
    fun `HostHealthTracker TTFB-aware sub-second hedging scales smoothly while preserving non-TTFB fallback`() {
        val tracker = HostHealthTracker()
        val fastCdn = "https://s1.fastcdn.com"
        val medCdn = "https://s1.medcdn.com"
        val slowCdn = "https://s1.slowcdn.com"
        val legacyCdn = "https://s1.legacycdn.com"

        // 100ms TTFB -> 3x = 300ms, clamped to sub-second floor 550ms!
        tracker.recordSuccess(fastCdn, bytes = 2L * 1024 * 1024, durationMs = 500L, ttfbMs = 100L)
        assertEquals(550L, tracker.computeHedgeDelayMs(fastCdn))

        // 400ms TTFB -> 3x = 1200ms
        tracker.recordSuccess(medCdn, bytes = 2L * 1024 * 1024, durationMs = 1200L, ttfbMs = 400L)
        assertEquals(1200L, tracker.computeHedgeDelayMs(medCdn))

        // 900ms TTFB -> 3x = 2700ms, clamped to 2200ms ceiling
        tracker.recordSuccess(slowCdn, bytes = 2L * 1024 * 1024, durationMs = 3000L, ttfbMs = 900L)
        assertEquals(2200L, tracker.computeHedgeDelayMs(slowCdn))

        // 3-arg call without TTFB keeps throughput-derived [1200, 2500] ms behavior
        tracker.recordSuccess(legacyCdn, bytes = 2L * 1024 * 1024, durationMs = 600L)
        assertEquals(1200L, tracker.computeHedgeDelayMs(legacyCdn))
    }

    @Test
    fun `HydraxPure shouldDeferLookaheadOnMiss grants exclusive bandwidth on seek jumps only`() {
        val frag = HydraxPure.FRAGMENT_SIZE
        // RAM cache hit -> never defer
        assertFalse(HydraxPure.shouldDeferLookaheadOnMiss(isCacheHit = true, isSequentialStep = false, posInSeg = 0, fragmentSize = frag))
        // Sequential continuation -> never defer
        assertFalse(HydraxPure.shouldDeferLookaheadOnMiss(isCacheHit = false, isSequentialStep = true, posInSeg = 0, fragmentSize = frag))
        // Uncached seek jump at start/middle -> defer lookahead for exclusive seek bandwidth!
        assertTrue(HydraxPure.shouldDeferLookaheadOnMiss(isCacheHit = false, isSequentialStep = false, posInSeg = 0, fragmentSize = frag))
        assertTrue(HydraxPure.shouldDeferLookaheadOnMiss(isCacheHit = false, isSequentialStep = false, posInSeg = (frag / 2).toInt(), fragmentSize = frag))
        // Uncached seek landing inside final 25% of 2 MiB segment -> do NOT defer (needs next seg immediately!)
        assertFalse(HydraxPure.shouldDeferLookaheadOnMiss(isCacheHit = false, isSequentialStep = false, posInSeg = ((frag * 3) / 4).toInt(), fragmentSize = frag))
    }

    @Test
    fun `HydraxPure findNonFaststartMoovOffset locates tail moov beyond seg0 and ignores faststart or EOF mdat`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        val mdatSize = 10 * 1024 * 1024 // 10 MiB mdat
        val declaredTotal = ftyp.size.toLong() + mdatSize.toLong() + 200_000L // 200 KiB tail moov
        val mdatHdr = uint32BE(mdatSize) + "mdat".toByteArray(Charsets.US_ASCII) + ByteArray(64)
        val nonFaststart = ProgressiveSegment.completed(ftyp + mdatHdr)
        assertEquals(ftyp.size.toLong() + mdatSize.toLong(), HydraxPure.findNonFaststartMoovOffset(nonFaststart, declaredTotal))

        // Faststart MP4 (moov before mdat) -> null
        val faststart = ProgressiveSegment.completed(ftyp + box("moov", ByteArray(32)) + mdatHdr)
        assertNull(HydraxPure.findNonFaststartMoovOffset(faststart, declaredTotal))

        // mdat size 0 (extends to EOF) -> null
        val mdatEof = ProgressiveSegment.completed(ftyp + uint32BE(0) + "mdat".toByteArray(Charsets.US_ASCII) + ByteArray(32))
        assertNull(HydraxPure.findNonFaststartMoovOffset(mdatEof, declaredTotal))

        // Tiny file <= 2 MiB -> null
        assertNull(HydraxPure.findNonFaststartMoovOffset(nonFaststart, declaredTotalSize = HydraxPure.FRAGMENT_SIZE))
    }

    @Test
    fun `MemoryPressureGuard classifies severe pressure and maps OS ComponentCallbacks2 trim levels`() {
        assertFalse(MemoryPressureGuard.isSevereRatio(1000L, 900L)) // 10% free
        assertFalse(MemoryPressureGuard.isSevereRatio(1000L, 910L)) // 9% free
        assertTrue(MemoryPressureGuard.isSevereRatio(1000L, 911L))  // 8.9% free
        assertFalse(MemoryPressureGuard.isSevereRatio(0L, 0L))

        assertNull(MemoryPressureGuard.trimRatioForSystemLevel(5))       // TRIM_MEMORY_RUNNING_MODERATE
        assertEquals(0.50, MemoryPressureGuard.trimRatioForSystemLevel(10)!!, 0.001) // RUNNING_LOW
        assertEquals(0.25, MemoryPressureGuard.trimRatioForSystemLevel(15)!!, 0.001) // RUNNING_CRITICAL
        assertEquals(0.50, MemoryPressureGuard.trimRatioForSystemLevel(20)!!, 0.001) // UI_HIDDEN
        assertEquals(0.25, MemoryPressureGuard.trimRatioForSystemLevel(40)!!, 0.001) // BACKGROUND
        assertEquals(0.0, MemoryPressureGuard.trimRatioForSystemLevel(80)!!, 0.001)  // COMPLETE
    }

    @Test
    fun `HydraxPure detectCorrectTotalSize safely ignores corrupt box sizes under 8 bytes`() {
        val ftyp = box("ftyp", ByteArray(16)) // 24B
        // Corrupt box claiming size = 4 (< 8B ISO BMFF minimum)
        val corrupt = uint32BE(4) + "free".toByteArray(Charsets.US_ASCII) + ByteArray(64)
        val seg0 = ftyp + corrupt
        assertNull(HydraxPure.detectCorrectTotalSize(10_000_000L, seg0))
    }

    @Test
    fun `ProgressiveSegment copyToSink returns false safely after release without throwing`() {
        val pool = FragmentBufferPool(fragmentSize = 1024, maxSpareBuffers = 2)
        val seg = ProgressiveSegment(expectedLen = 1024, isPrefetch = false, bufferPool = pool)
        val data = seg.data
        for (i in 0 until 1024) data[i] = ((i * 3) and 0xFF).toByte()
        seg.advancePublished(1024)
        assertTrue(seg.markComplete())

        val sink = okio.Buffer()
        assertTrue(seg.copyToSink(100, 256, sink))
        assertEquals(256L, sink.size)

        seg.finishLoader()
        assertEquals(1, pool.spareCount())
        assertFalse(seg.copyToSink(100, 256, sink))
    }

    @Test
    fun `HostHealthTracker bounds tracked hosts under high-cardinality CDN subdomains`() {
        val tracker = HostHealthTracker()
        for (i in 0 until 200) {
            tracker.recordSuccess("https://s$i.example.com", bytes = 1_048_576L, durationMs = 200L + i, ttfbMs = 80L)
        }
        // Ordering still ranks fast known mirrors accurately after internal pruning
        val fast = "https://fast-final.example.com"
        val slow = "https://slow-final.example.com"
        tracker.recordSuccess(fast, bytes = 2_097_152L, durationMs = 300L, ttfbMs = 60L)
        tracker.recordSuccess(slow, bytes = 2_097_152L, durationMs = 4_000L, ttfbMs = 700L)
        assertEquals(listOf(fast, slow), tracker.orderCandidates(listOf(slow, fast)))
    }

    @Test
    fun `MemoryPressureGuard parses real TCL 2_4GB Android TV proc meminfo and classifies RAM plus zRAM pressure accurately`() {
        val tclMemInfo = """
            MemTotal:        2450432 kB
            MemFree:          141312 kB
            MemAvailable:     683460 kB
            Buffers:           12288 kB
            Cached:           757392 kB
            SwapCached:        24576 kB
            SwapTotal:        916480 kB
            SwapFree:         291840 kB
        """.trimIndent()

        val parsed = MemoryPressureGuard.parseProcMemInfo(tclMemInfo)!!
        assertEquals(2_450_432L, parsed.memTotalKb)
        assertEquals(683_460L, parsed.memAvailableKb)
        assertEquals(916_480L, parsed.swapTotalKb)
        assertEquals(291_840L, parsed.swapFreeKb)

        // Real TCL TV steady state (667 MB available, 285/895 MB zRAM free) MUST stay NORMAL!
        assertEquals(MemoryPressureGuard.PressureLevel.NORMAL, MemoryPressureGuard.assessSystemMemory(parsed))
        assertFalse(MemoryPressureGuard.isSevereSystemMemory(parsed))

        // Low MemAvailable (< 320 MB) -> ELEVATED; (< 180 MB) -> CRITICAL; (< 110 MB) -> severe
        val lowAvailElevated = parsed.copy(memAvailableKb = 300L * 1024L)
        assertEquals(MemoryPressureGuard.PressureLevel.ELEVATED, MemoryPressureGuard.assessSystemMemory(lowAvailElevated))
        assertFalse(MemoryPressureGuard.isSevereSystemMemory(lowAvailElevated))

        val lowAvailCritical = parsed.copy(memAvailableKb = 170L * 1024L)
        assertEquals(MemoryPressureGuard.PressureLevel.CRITICAL, MemoryPressureGuard.assessSystemMemory(lowAvailCritical))
        assertFalse(MemoryPressureGuard.isSevereSystemMemory(lowAvailCritical))

        val lowAvailSevere = parsed.copy(memAvailableKb = 100L * 1024L)
        assertEquals(MemoryPressureGuard.PressureLevel.CRITICAL, MemoryPressureGuard.assessSystemMemory(lowAvailSevere))
        assertTrue(MemoryPressureGuard.isSevereSystemMemory(lowAvailSevere))

        // Tight zRAM swap (< 140 MB free with < 450 MB avail -> ELEVATED; < 64 MB free with < 300 MB avail -> CRITICAL)
        val zramElevated = parsed.copy(memAvailableKb = 400L * 1024L, swapFreeKb = 100L * 1024L)
        assertEquals(MemoryPressureGuard.PressureLevel.ELEVATED, MemoryPressureGuard.assessSystemMemory(zramElevated))
        val zramCritical = parsed.copy(memAvailableKb = 250L * 1024L, swapFreeKb = 50L * 1024L)
        assertEquals(MemoryPressureGuard.PressureLevel.CRITICAL, MemoryPressureGuard.assessSystemMemory(zramCritical))
        val zramSevere = parsed.copy(memAvailableKb = 180L * 1024L, swapFreeKb = 20L * 1024L)
        assertTrue(MemoryPressureGuard.isSevereSystemMemory(zramSevere))

        // API 21 kernel without MemAvailable falls back cleanly to MemFree + Buffers + Cached
        val legacyKernel = """
            MemTotal:        1048576 kB
            MemFree:           65536 kB
            Buffers:           16384 kB
            Cached:           131072 kB
            SwapTotal:             0 kB
            SwapFree:              0 kB
        """.trimIndent()
        val legacyParsed = MemoryPressureGuard.parseProcMemInfo(legacyKernel)!!
        assertEquals(212_992L, legacyParsed.memAvailableKb)
        assertEquals(MemoryPressureGuard.PressureLevel.NORMAL, MemoryPressureGuard.assessSystemMemory(legacyParsed))
        assertEquals(
            MemoryPressureGuard.PressureLevel.CRITICAL,
            MemoryPressureGuard.combineLevels(MemoryPressureGuard.PressureLevel.NORMAL, MemoryPressureGuard.PressureLevel.CRITICAL)
        )

        // Vendor kernel with 40 extra lines before SwapTotal/SwapFree still parses swap accurately
        val paddedMemInfo = buildString {
            append("MemTotal:        2450432 kB\n")
            append("MemFree:          141312 kB\n")
            append("MemAvailable:     250000 kB\n")
            for (i in 1..40) append("VendorCustom$i:        1024 kB\n")
            append("SwapTotal:        916480 kB\n")
            append("SwapFree:          50000 kB\n")
        }
        val paddedParsed = MemoryPressureGuard.parseProcMemInfo(paddedMemInfo)!!
        assertEquals(916_480L, paddedParsed.swapTotalKb)
        assertEquals(50_000L, paddedParsed.swapFreeKb)
        assertEquals(MemoryPressureGuard.PressureLevel.CRITICAL, MemoryPressureGuard.assessSystemMemory(paddedParsed))
    }

    @Test
    fun `HydraxPure computeMemoryProfile caps largeHeap TVs using real physical RAM (TCL 2_4GB TV calibration)`() {
        // TCL Android TV: largeHeap=512 MB, real MemTotal=2393 MB -> capped to 288L tier (26 MB)
        val tclTv = HydraxPure.computeMemoryProfile(heapMb = 512L, cpuCores = 4, totalSystemRamMb = 2393L)
        assertEquals(26L * 1024 * 1024, tclTv.cacheMaxBytes)
        assertEquals(2, tclTv.poolMaxSpareBuffers)
        assertEquals(3, tclTv.prefetchDefault)
        assertEquals(5, tclTv.prefetchMax)

        // 1.5 GB TV with largeHeap=512 MB -> capped to 192L tier (14 MB)
        val lowTv = HydraxPure.computeMemoryProfile(heapMb = 512L, cpuCores = 4, totalSystemRamMb = 1536L)
        assertEquals(14L * 1024 * 1024, lowTv.cacheMaxBytes)

        // 8 GB flagship -> uncapped (72 MB)
        val flagship = HydraxPure.computeMemoryProfile(heapMb = 768L, cpuCores = 8, totalSystemRamMb = 8192L)
        assertEquals(72L * 1024 * 1024, flagship.cacheMaxBytes)
    }

    @Test
    fun `HydraxPure normalizeBaseDomain strips optional scheme, path, and subdomain safely`() {
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("https://www.example.com/"))
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("http://cdn.example.com/path?a=1"))
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("www.example.com."))
        assertEquals("example.com", HydraxPure.normalizeBaseDomain("example.com"))
    }

    @Test
    fun `HydraxPure detectCorrectTotalSize returns Incomplete on timeout instead of caching false NoCorrection`() {
        val stalledSeg0 = ProgressiveSegment(expectedLen = 2048, isPrefetch = false)
        // 0 bytes published, never completes or fails -> times out cleanly as Incomplete!
        val result = HydraxPure.detectCorrectTotalSize(
            declaredTotalSize = 10_000_000L,
            seg0 = stalledSeg0,
            timeoutMs = 25L
        )
        assertEquals(HydraxPure.DetectionResult.Incomplete, result)
        stalledSeg0.finishLoader()
    }

    @Test
    fun `ProgressiveSegment promoteToUrgent clears warmUp and tailMoov pins`() {
        val seg = ProgressiveSegment(expectedLen = 1024, isPrefetch = true).apply {
            isWarmUpPrefetch = true
            isTailMoovPrefetch = true
        }
        assertTrue(seg.promoteToUrgent())
        assertFalse(seg.isWarmUpPrefetch)
        assertFalse(seg.isTailMoovPrefetch)
        assertFalse(seg.isPinnedPrefetch)
        seg.finishLoader()
    }
}
