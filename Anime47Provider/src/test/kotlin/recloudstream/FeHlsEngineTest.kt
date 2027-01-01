package recloudstream

import okio.Buffer
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Pure JVM unit tests for [FeHlsPure] playlist parsing, CDN URL matching, 32-bit TV memory
 * scaling, and [FeProgressiveSegment] progressive streaming / pass-through / cancellation.
 */
class FeHlsEngineTest {

    @Test
    fun `parseMediaPlaylistSegments resolves absolute, protocol-relative, root-relative, and relative URIs`() {
        val m3u8 = """
            #EXTM3U
            #EXT-X-VERSION:3
            #EXT-X-TARGETDURATION:6
            #EXTINF:4.000,
            https://cdn2.nonprofitimgs.asia/img/seg0.png
            #EXTINF:4.000,
            //cdn4.nonprofitimgs.asia/img/seg1.png
            #EXTINF:4.000,
            /img/seg2.png?sig=abc
            #EXTINF:4.000,
            seg3.png
            #EXT-X-ENDLIST
        """.trimIndent()

        val segs = FeHlsPure.parseMediaPlaylistSegments(m3u8, "https://pl.vlogphim.net/m3u8/123/tok")
        assertEquals(
            listOf(
                "https://cdn2.nonprofitimgs.asia/img/seg0.png",
                "https://cdn4.nonprofitimgs.asia/img/seg1.png",
                "https://pl.vlogphim.net/img/seg2.png?sig=abc",
                "https://pl.vlogphim.net/m3u8/123/seg3.png"
            ),
            segs
        )
    }

    @Test
    fun `parseMediaPlaylistSegments returns empty for master playlists and HTML error pages`() {
        val master = """
            #EXTM3U
            #EXT-X-STREAM-INF:BANDWIDTH=2500000,RESOLUTION=1920x1080
            /m3u8/123/high?expires=999
        """.trimIndent()
        assertTrue(FeHlsPure.parseMediaPlaylistSegments(master, "https://pl.vlogphim.net/file/abc").isEmpty())
        assertTrue(FeHlsPure.parseMediaPlaylistSegments("<html>Blocked</html>", "https://pl.vlogphim.net/file/abc").isEmpty())
    }

    @Test
    fun `parseMasterPlaylistVariants orders variants highest bandwidth first`() {
        val master = """
            #EXTM3U
            #EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=854x480
            /m3u8/123/480p?sig=a
            #EXT-X-STREAM-INF:BANDWIDTH=3200000,RESOLUTION=1920x1080
            /m3u8/123/1080p?sig=b
            #EXT-X-STREAM-INF:BANDWIDTH=1600000,RESOLUTION=1280x720
            https://pl.vlogphim.net/m3u8/123/720p?sig=c
        """.trimIndent()

        val variants = FeHlsPure.parseMasterPlaylistVariants(master, "https://pl.vlogphim.net/file/abc")
        assertEquals(3, variants.size)
        assertEquals(3200000 to "https://pl.vlogphim.net/m3u8/123/1080p?sig=b", variants[0])
        assertEquals(1600000 to "https://pl.vlogphim.net/m3u8/123/720p?sig=c", variants[1])
        assertEquals(800000 to "https://pl.vlogphim.net/m3u8/123/480p?sig=a", variants[2])
    }

    @Test
    fun `isNonprofitCdnUrl matches both nonprofit and nonprofitimgs shards`() {
        assertTrue(FeHlsPure.isNonprofitCdnUrl("https://cdn2.nonprofitimgs.asia/img/abc"))
        assertTrue(FeHlsPure.isNonprofitCdnUrl("https://cdn7.nonprofitimgs.asia/img/xyz"))
        assertTrue(FeHlsPure.isNonprofitCdnUrl("https://img.nonprofitimgs.asia/img/xyz"))
        assertTrue(FeHlsPure.isNonprofitCdnUrl("https://cdn4.nonprofit.asia/img/abc"))
        assertTrue(FeHlsPure.isNonprofitCdnUrl("https://nonprofit.asia/img/abc"))

        assertFalse(FeHlsPure.isNonprofitCdnUrl("https://pl.vlogphim.net/m3u8/1/tok"))
        assertFalse(FeHlsPure.isNonprofitCdnUrl("https://imgs.anime47.best/imgs/post-poster/a.jpg"))
    }

    @Test
    fun `computeFeMemoryProfile scales cache and per-segment limits safely for 32-bit Android TV 12`() {
        val low1gb = FeHlsPure.computeFeMemoryProfile(heapMb = 192L, cpuCores = 4)
        assertEquals(14L * 1024 * 1024, low1gb.cacheMaxBytes)
        assertEquals(5 * 1024 * 1024, low1gb.maxCacheableSegBytes)
        assertEquals(2, low1gb.prefetchDefault)
        assertEquals(3, low1gb.prefetchMax)

        val tv2gb = FeHlsPure.computeFeMemoryProfile(heapMb = 256L, cpuCores = 4)
        assertEquals(24L * 1024 * 1024, tv2gb.cacheMaxBytes)
        assertEquals(6 * 1024 * 1024, tv2gb.maxCacheableSegBytes)
        assertEquals(2, tv2gb.prefetchDefault)
        assertEquals(4, tv2gb.prefetchMax)
        assertEquals(3, tv2gb.prefetchThreads)

        val mid3gb = FeHlsPure.computeFeMemoryProfile(heapMb = 384L, cpuCores = 4)
        assertEquals(36L * 1024 * 1024, mid3gb.cacheMaxBytes)
        assertEquals(8 * 1024 * 1024, mid3gb.maxCacheableSegBytes)
        assertEquals(3, mid3gb.prefetchDefault)
        assertEquals(5, mid3gb.prefetchMax)

        val high8gb = FeHlsPure.computeFeMemoryProfile(heapMb = 768L, cpuCores = 8)
        assertEquals(56L * 1024 * 1024, high8gb.cacheMaxBytes)
        assertEquals(10 * 1024 * 1024, high8gb.maxCacheableSegBytes)
        assertEquals(4, high8gb.prefetchDefault)
        assertEquals(6, high8gb.prefetchMax)
        assertEquals(4, high8gb.prefetchThreads)
    }

    @Test
    fun `FeProgressiveSegment streams progressively after lazy initHeader and wakes readers immediately`() {
        val seg = FeProgressiveSegment(isPrefetch = true)
        assertFalse("Buffer must not allocate before initHeader", seg.isBufferAllocated)

        val headerStateRef = AtomicReference<FeProgressiveSegment.HeaderState>()
        val headerReady = CountDownLatch(1)
        val readDone = CountDownLatch(1)
        val out = ByteArray(1024)

        val reader = Thread {
            val state = seg.awaitHeader(5000L)
            headerStateRef.set(state)
            headerReady.countDown()
            if (state == FeProgressiveSegment.HeaderState.READY) {
                var pos = 0
                while (pos < seg.expectedLen) {
                    val avail = seg.awaitMoreThan(pos, 5000L)
                    if (avail <= pos) break
                    System.arraycopy(seg.data, pos, out, pos, avail - pos)
                    pos = avail
                }
            }
            readDone.countDown()
        }
        reader.start()

        Thread.sleep(20)
        val expected = ByteArray(1024) { (it * 17 and 0xFF).toByte() }
        val buf = seg.initHeader(1024, null)!!
        assertTrue(seg.isBufferAllocated)
        assertTrue(headerReady.await(2, TimeUnit.SECONDS))
        assertEquals(FeProgressiveSegment.HeaderState.READY, headerStateRef.get())

        System.arraycopy(expected, 0, buf, 0, 256)
        seg.advancePublished(256)
        System.arraycopy(expected, 256, buf, 256, 768)
        seg.advancePublished(1024)
        assertTrue(seg.markComplete())
        assertTrue(readDone.await(2, TimeUnit.SECONDS))
        assertArrayEquals(expected, out)
    }

    @Test
    fun `FeProgressiveSegment markPassThrough wakes awaitHeader without allocating RAM`() {
        val seg = FeProgressiveSegment(isPrefetch = false)
        val stateRef = AtomicReference<FeProgressiveSegment.HeaderState>()
        val latch = CountDownLatch(1)
        Thread {
            stateRef.set(seg.awaitHeader(5000L))
            latch.countDown()
        }.start()

        Thread.sleep(20)
        seg.markPassThrough()
        assertTrue(latch.await(2, TimeUnit.SECONDS))
        assertEquals(FeProgressiveSegment.HeaderState.PASS_THROUGH, stateRef.get())
        assertFalse(seg.isBufferAllocated)
    }

    @Test
    fun `FeProgressiveSegment publishCompleted adopts cached ByteArray with zero copy`() {
        val cached = ByteArray(512) { (it and 0xFF).toByte() }
        val seg = FeProgressiveSegment(isPrefetch = false)
        assertTrue(seg.publishCompleted(cached))
        assertTrue(seg.isComplete)
        assertEquals(512, seg.availableBytes)
        assertTrue("publishCompleted must reuse cached ByteArray directly", seg.data === cached)
    }

    @Test
    fun `FeProgressiveSegment reader ref-count and cancel flag behave cleanly`() {
        val seg = FeProgressiveSegment(isPrefetch = true)
        assertEquals(0, seg.activeReaderCount)
        seg.cancel()
        assertTrue(seg.cancelled)

        seg.attachReader()
        seg.promoteToUrgent()
        assertEquals(1, seg.activeReaderCount)
        assertFalse(seg.cancelled)
        assertTrue(seg.isUrgent)
        assertFalse(seg.isPrefetch)

        seg.detachReader()
        assertEquals(0, seg.activeReaderCount)
    }

    @Test
    fun `FeSegmentSource reads exact Range slice zero-copy and detaches reader idempotently`() {
        val payload = ByteArray(1000) { (it * 13 and 0xFF).toByte() }
        val seg = FeProgressiveSegment.completed(payload)
        seg.attachReader()
        assertEquals(1, seg.activeReaderCount)

        val src = FeHlsEngine.FeSegmentSource(seg, startPos = 250, endInclusive = 499)
        val sink = Buffer()
        var total = 0L
        while (true) {
            val n = src.read(sink, 64L)
            if (n == -1L) break
            total += n
        }
        assertEquals(250L, total)
        assertArrayEquals(payload.copyOfRange(250, 500), sink.readByteArray())

        // Idempotent close must decrement activeReaderCount exactly once.
        src.close()
        src.close()
        assertEquals(0, seg.activeReaderCount)
    }

    // ===================== Round 6: Bucketed pool, exact-goal wakeup, redirect rewrite, quality =====================

    @Test
    fun `FeSegmentBufferPool selects buckets, reuses exact arrays, enforces spare cap, and bypasses oversized`() {
        assertEquals(256 * 1024, FeSegmentBufferPool.selectBucketSize(100_000))
        assertEquals(2 * 1024 * 1024, FeSegmentBufferPool.selectBucketSize(1_800_000))
        assertEquals(6 * 1024 * 1024, FeSegmentBufferPool.selectBucketSize(6 * 1024 * 1024))
        assertEquals(null, FeSegmentBufferPool.selectBucketSize(7 * 1024 * 1024))

        val pool = FeSegmentBufferPool(maxTotalSpareBytes = 1024 * 1024L, maxPerBucket = 2)
        val b1 = pool.acquire(200_000) // 256 KiB bucket
        val raw1 = b1.bytes
        assertEquals(256 * 1024, raw1.size)
        b1.release()
        assertEquals(1, pool.spareCount())
        assertEquals(256 * 1024L, pool.spareBytes())

        // Re-acquiring from same bucket hands back exact recycled array (zero LOS alloc)
        val b2 = pool.acquire(250_000)
        assertTrue("Expected exact recycled bucket array", b2.bytes === raw1)
        assertEquals(0, pool.spareCount())

        // Spare RAM cap (1 MiB) prevents unbounded spare growth across buckets
        val big1 = pool.acquire(700_000) // 768 KiB bucket
        val big2 = pool.acquire(700_000) // 768 KiB bucket
        b2.release()                     // +256 KiB = 256 KiB
        big1.release()                   // +768 KiB = 1024 KiB (at cap)
        big2.release()                   // evicts 256 KiB bucket first, then cannot fit 2nd 768 KiB -> stays <= 1 MiB
        assertTrue("Pool spare bytes must stay <= maxTotalSpareBytes", pool.spareBytes() <= 1024 * 1024L)

        // Oversized (>6 MiB) bypasses pool cleanly
        val huge = pool.acquire(7 * 1024 * 1024)
        assertEquals(7 * 1024 * 1024, huge.bytes.size)
        val beforeHuge = pool.spareBytes()
        huge.release()
        assertEquals(beforeHuge, pool.spareBytes())

        pool.clear()
        assertEquals(0, pool.spareCount())
        assertEquals(0L, pool.spareBytes())
    }

    @Test
    fun `FePooledSliceLruCache accounts capacity bytes and recycles evicted slices after readers release`() {
        val pool = FeSegmentBufferPool(maxTotalSpareBytes = 2 * 1024 * 1024L, maxPerBucket = 2)
        val cache = FePooledSliceLruCache(maxBytes = 512 * 1024L) // holds two 256 KiB buckets

        val s1 = FePooledSlice(pool.acquire(100_000), 100_000) // 256 KiB capacity
        val raw1 = s1.buffer.bytes
        val s2 = FePooledSlice(pool.acquire(120_000), 120_000) // 256 KiB capacity
        val s3 = FePooledSlice(pool.acquire(130_000), 130_000) // 256 KiB capacity

        cache.putRetained("p|0", s1)
        cache.putRetained("p|1", s2)
        assertEquals(512 * 1024L, cache.currentBytes())

        // Reader holds slice 0 while slice 2 evicts slice 0 from cache
        val readerRef = cache.getRetained("p|0")!!
        val touch1 = cache.getRetained("p|1")!!
        touch1.release()
        cache.putRetained("p|2", s3)

        assertFalse(cache.contains("p|0"))
        assertEquals(0, pool.spareCount()) // still held by readerRef!

        readerRef.release()
        assertEquals(1, pool.spareCount())
        val reused = pool.acquire(90_000)
        assertTrue(reused.bytes === raw1)
        reused.release()
        cache.clear()
    }

    @Test
    fun `FeProgressiveSegment exact-goal Dekker wakeup handles staggered readers and idempotent promotion`() {
        val seg = FeProgressiveSegment(isPrefetch = true)
        assertTrue(seg.promoteToUrgent())
        assertTrue(seg.promotedAtMs > 0L)
        assertFalse(seg.promoteToUrgent())

        val total = 8 * 1024
        val buf = seg.initHeader(total, null)!!
        val nearLatch = CountDownLatch(1)
        val farLatch = CountDownLatch(1)
        val nearRes = AtomicReference<Int>()
        val farRes = AtomicReference<Int>()

        Thread {
            nearRes.set(seg.awaitMoreThan(511, 5_000L))
            nearLatch.countDown()
        }.start()
        Thread {
            farRes.set(seg.awaitMoreThan(7000, 5_000L))
            farLatch.countDown()
        }.start()
        Thread.sleep(20)

        var pos = 0
        while (pos < total) {
            val step = minOf(64, total - pos)
            for (i in 0 until step) buf[pos + i] = ((pos + i) and 0xFF).toByte()
            pos += step
            seg.advancePublished(pos)
            if (pos == 512) {
                assertTrue(nearLatch.await(2, TimeUnit.SECONDS))
                assertTrue(nearRes.get() >= 512)
                assertEquals(1L, farLatch.count)
            }
        }
        assertTrue(seg.markComplete())
        assertTrue(farLatch.await(2, TimeUnit.SECONDS))
        assertTrue(farRes.get() > 7000)
    }

    @Test
    fun `FeHlsPure parseMasterMaxHeight extracts highest resolution cleanly`() {
        val master = """
            #EXTM3U
            #EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=854x480
            /m3u8/1/480
            #EXT-X-STREAM-INF:BANDWIDTH=3200000,RESOLUTION=1920x1080
            /m3u8/1/1080
            #EXT-X-STREAM-INF:BANDWIDTH=1600000,RESOLUTION=1280x720
            /m3u8/1/720
        """.trimIndent()
        assertEquals(1080, FeHlsPure.parseMasterMaxHeight(master))
        assertEquals(null, FeHlsPure.parseMasterMaxHeight("#EXTM3U\n#EXTINF:4.0,\nseg0.ts"))
    }

    @Test
    fun `FeHlsPure rewritePlaylistRelativeUris resolves relative URIs and preserves already-absolute playlists`() {
        val base = "https://pl.vlogphim.net/m3u8/42/tok"
        val relative = """
            #EXTM3U
            #EXT-X-KEY:METHOD=AES-128,URI="key.bin"
            #EXT-X-MAP:URI="/init/head.mp4"
            #EXTINF:4.0,
            seg0.png
            #EXTINF:4.0,
            //cdn2.nonprofitimgs.asia/img/seg1.png
            #EXTINF:4.0,
            https://cdn4.nonprofitimgs.asia/img/seg2.png
        """.trimIndent()

        val rewritten = FeHlsPure.rewritePlaylistRelativeUris(relative, base)
        assertTrue(rewritten.contains("""URI="https://pl.vlogphim.net/m3u8/42/key.bin""""))
        assertTrue(rewritten.contains("""URI="https://pl.vlogphim.net/init/head.mp4""""))
        assertTrue(rewritten.contains("https://pl.vlogphim.net/m3u8/42/seg0.png"))
        assertTrue(rewritten.contains("https://cdn2.nonprofitimgs.asia/img/seg1.png"))
        assertTrue(rewritten.contains("https://cdn4.nonprofitimgs.asia/img/seg2.png"))

        // Already-absolute playlist returns exact same String instance (zero copy)
        val alreadyAbs = "#EXTM3U\n#EXTINF:4.0,\nhttps://cdn2.nonprofitimgs.asia/img/a.png\n"
        assertTrue(FeHlsPure.rewritePlaylistRelativeUris(alreadyAbs, base) === alreadyAbs)
    }

    @Test
    fun `FeSegmentSource fires onMidpoint and onNearBoundary callbacks exactly once`() {
        val payload = ByteArray(1000) { (it and 0xFF).toByte() }
        val seg = FeProgressiveSegment.completed(payload)
        seg.attachReader()
        var midCount = 0
        var boundaryCount = 0
        val src = FeHlsEngine.FeSegmentSource(
            seg = seg,
            startPos = 0,
            endInclusive = 999,
            onMidpoint = { midCount++ },
            onNearBoundary = { boundaryCount++ }
        )
        val sink = Buffer()
        while (src.read(sink, 100L) != -1L) {
            // drain
        }
        src.close()
        assertEquals(1, midCount)
        assertEquals(1, boundaryCount)
        assertEquals(0, seg.activeReaderCount)
    }

    @Test
    fun `FeHlsPure mergeCookieHeader merges, deduplicates, and updates cookies cleanly`() {
        val merged1 = FeHlsPure.mergeCookieHeader(
            existingCookie = "a=1; cf_clearance=old_tok; b=2",
            setCookies = listOf(
                "cf_clearance=new_tok; Path=/; HttpOnly",
                "sid=xyz; Secure"
            )
        )
        assertEquals("a=1; cf_clearance=new_tok; b=2; sid=xyz", merged1)

        // Empty setCookies preserves existing unchanged
        assertEquals("x=9", FeHlsPure.mergeCookieHeader("x=9", emptyList()))
        assertEquals("k=v", FeHlsPure.mergeCookieHeader(null, listOf("k=v; Max-Age=3600")))
    }

    @Test
    fun `FeHlsPure detectShortTrailingTsOffset accepts 1- and 2-packet PNG-wrapped TS and rejects corrupt payloads`() {
        val pngMagic = byteArrayOf(0x89.toByte(), 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A)
        val iend = byteArrayOf(0x49, 0x45, 0x4E, 0x44, 0xAE.toByte(), 0x42, 0x60, 0x82.toByte())
        val offset = 128

        fun buildShort(tsPackets: Int, withIend: Boolean, corruptSecondSync: Boolean = false): ByteArray {
            val out = ByteArray(offset + tsPackets * 188) { 0x11 }
            System.arraycopy(pngMagic, 0, out, 0, pngMagic.size)
            if (withIend) System.arraycopy(iend, 0, out, offset - iend.size, iend.size)
            for (p in 0 until tsPackets) {
                out[offset + p * 188] = if (corruptSecondSync && p == 1) 0x00 else 0x47
            }
            return out
        }

        // 1-packet (188B) with PNG IEND on unknown host -> accepted!
        val onePkt = buildShort(1, withIend = true)
        assertEquals(offset, FeHlsPure.detectShortTrailingTsOffset(onePkt, onePkt.size, offset, onePkt.size.toLong(), isKnownHostOffset = false))
        assertTrue(FeHlsPure.hasValidShortPngWrappedTsBuffer(Buffer().write(onePkt), offset, onePkt.size.toLong(), isKnownHostOffset = false))

        // 2-packet (376B) with learned host (no IEND needed) -> accepted!
        val twoPkt = buildShort(2, withIend = false)
        assertEquals(offset, FeHlsPure.detectShortTrailingTsOffset(twoPkt, twoPkt.size, offset, twoPkt.size.toLong(), isKnownHostOffset = true))
        // Without IEND and without learned host -> rejected!
        assertEquals(-1, FeHlsPure.detectShortTrailingTsOffset(twoPkt, twoPkt.size, offset, twoPkt.size.toLong(), isKnownHostOffset = false))

        // Corrupt 2nd packet sync byte -> rejected!
        val badTwo = buildShort(2, withIend = true, corruptSecondSync = true)
        assertEquals(-1, FeHlsPure.detectShortTrailingTsOffset(badTwo, badTwo.size, offset, badTwo.size.toLong(), isKnownHostOffset = true))

        // Non-multiple of 188 -> rejected!
        val nonMultiple = onePkt + byteArrayOf(0x01)
        assertEquals(-1, FeHlsPure.detectShortTrailingTsOffset(nonMultiple, nonMultiple.size, offset, nonMultiple.size.toLong(), isKnownHostOffset = true))
    }

    @Test
    fun `FeProgressiveSegment copyToSink handles released buffer safely without throwing`() {
        val pool = FeSegmentBufferPool(maxTotalSpareBytes = 512 * 1024, maxPerBucket = 2)
        val seg = FeProgressiveSegment(isPrefetch = false, bufferPool = pool)
        val buf = seg.initHeader(1024, null)!!
        for (i in 0 until 1024) buf[i] = (i and 0xFF).toByte()
        seg.advancePublished(1024)
        assertTrue(seg.markComplete())

        val sink = Buffer()
        assertTrue(seg.copyToSink(0, 512, sink))
        assertEquals(512L, sink.size)

        // After loader finishes with 0 readers, buffer is released to pool -> copyToSink returns false safely!
        seg.finishLoader()
        assertEquals(1, pool.spareCount())
        assertFalse(seg.copyToSink(0, 512, sink))
    }
}
