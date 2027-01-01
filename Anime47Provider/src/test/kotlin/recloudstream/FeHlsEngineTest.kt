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
}
