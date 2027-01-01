package recloudstream

import okhttp3.Call
import okhttp3.Connection
import okhttp3.Interceptor
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.BufferedReader
import java.io.InputStreamReader
import java.io.OutputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Real local-TCP HTTP/1.1 fault-injection & adversarial concurrency tests exercising the actual
 * [HydraxInterceptor] and [FeHlsEngine] pipelines end-to-end (no mocked network stubs).
 */
class StreamingFaultInjectionTest {

    private class MiniExchange(
        val method: String,
        val path: String,
        val headers: Map<String, String>,
        private val out: OutputStream,
        private val socket: Socket
    ) {
        fun sendHeaders(code: Int, contentLength: Long, extraHeaders: Map<String, String> = emptyMap()) {
            val sb = StringBuilder()
            sb.append("HTTP/1.1 ").append(code).append(" OK\r\n")
            if (contentLength >= 0L) sb.append("Content-Length: ").append(contentLength).append("\r\n")
            sb.append("Connection: close\r\n")
            extraHeaders.forEach { (k, v) -> sb.append(k).append(": ").append(v).append("\r\n") }
            sb.append("\r\n")
            out.write(sb.toString().toByteArray(Charsets.ISO_8859_1))
            out.flush()
        }

        val body: OutputStream get() = out
        fun close() = runCatching { socket.close() }
    }

    private class MiniHttpServer(private val handler: (MiniExchange) -> Unit) {
        private val serverSocket = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        private val pool: ExecutorService = Executors.newCachedThreadPool()
        private val stopped = AtomicBoolean(false)
        val port: Int get() = serverSocket.localPort
        val baseUrl: String get() = "http://127.0.0.1:$port"

        init {
            pool.execute {
                while (!stopped.get()) {
                    val sock = try {
                        serverSocket.accept()
                    } catch (_: Exception) {
                        break
                    }
                    pool.execute { handleClient(sock) }
                }
            }
        }

        private fun handleClient(sock: Socket) {
            try {
                sock.soTimeout = 10_000
                val reader = BufferedReader(InputStreamReader(sock.getInputStream(), Charsets.ISO_8859_1))
                val requestLine = reader.readLine() ?: return
                val parts = requestLine.split(' ')
                val method = parts.getOrElse(0) { "GET" }
                val path = parts.getOrElse(1) { "/" }
                val headers = LinkedHashMap<String, String>()
                while (true) {
                    val line = reader.readLine() ?: break
                    if (line.isEmpty()) break
                    val colon = line.indexOf(':')
                    if (colon > 0) {
                        headers[line.substring(0, colon).trim().lowercase()] = line.substring(colon + 1).trim()
                    }
                }
                handler(MiniExchange(method, path, headers, sock.getOutputStream(), sock))
            } catch (_: Exception) {
                // Client cancelled/closed socket
            } finally {
                runCatching { sock.close() }
            }
        }

        fun stop() {
            stopped.set(true)
            runCatching { serverSocket.close() }
            pool.shutdownNow()
        }
    }

    private val servers = ArrayList<MiniHttpServer>()

    private fun startServer(handler: (MiniExchange) -> Unit): MiniHttpServer =
        MiniHttpServer(handler).also { servers.add(it) }

    @Before
    fun setUp() {
        HydraxInterceptor.clearCache()
        FeHlsEngine.clearAll()
    }

    @After
    fun tearDown() {
        servers.forEach { it.stop() }
        servers.clear()
        HydraxInterceptor.clearCache()
        FeHlsEngine.clearAll()
    }

    private fun fakeChain(req: Request): Interceptor.Chain = object : Interceptor.Chain {
        override fun request(): Request = req
        override fun proceed(request: Request): Response = Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .code(599)
            .message("Unexpected passthrough")
            .body("".toResponseBody(null))
            .build()
        override fun connection(): Connection? = null
        override fun call(): Call = throw UnsupportedOperationException()
        override fun connectTimeoutMillis(): Int = 4000
        override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
        override fun readTimeoutMillis(): Int = 8000
        override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
        override fun writeTimeoutMillis(): Int = 10000
        override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
    }

    private fun makePngWrappedTs(tsPacketCount: Int, seed: Int = 7): Pair<ByteArray, ByteArray> {
        val pngHeader = ByteArray(1024).apply {
            val magic = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)
            System.arraycopy(magic, 0, this, 0, magic.size)
            for (i in magic.size until size) this[i] = ((i * 13 + 5) and 0xFF).toByte()
        }
        val ts = ByteArray(tsPacketCount * 188) { idx ->
            if (idx % 188 == 0) 0x47.toByte() else ((idx * 31 + seed) and 0xFF).toByte()
        }
        val wrapped = ByteArray(pngHeader.size + ts.size)
        System.arraycopy(pngHeader, 0, wrapped, 0, pngHeader.size)
        System.arraycopy(ts, 0, wrapped, pngHeader.size, ts.size)
        return wrapped to ts
    }

    private fun uint32BE(value: Int): ByteArray = byteArrayOf(
        ((value ushr 24) and 0xFF).toByte(),
        ((value ushr 16) and 0xFF).toByte(),
        ((value ushr 8) and 0xFF).toByte(),
        (value and 0xFF).toByte()
    )

    private fun makeNonFaststartMp4(segmentCount: Int): ByteArray {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val total = segmentCount * frag
        val mp4 = ByteArray(total) { idx -> ((idx * 7 + 3) and 0xFF).toByte() }
        System.arraycopy(uint32BE(24), 0, mp4, 0, 4)
        System.arraycopy("ftyp".toByteArray(Charsets.US_ASCII), 0, mp4, 4, 4)
        val mdatStart = 24
        val moovStart = (segmentCount - 1) * frag
        val mdatSize = moovStart - mdatStart
        System.arraycopy(uint32BE(mdatSize), 0, mp4, mdatStart, 4)
        System.arraycopy("mdat".toByteArray(Charsets.US_ASCII), 0, mp4, mdatStart + 4, 4)
        val moovSize = total - moovStart
        System.arraycopy(uint32BE(moovSize), 0, mp4, moovStart, 4)
        System.arraycopy("moov".toByteArray(Charsets.US_ASCII), 0, mp4, moovStart + 4, 4)
        return mp4
    }

    // ===================== BUG 3: FeSegmentBufferPool destructive wipe =====================

    @Test
    fun `FeSegmentBufferPool must not wipe warm buckets when releasing unrecyclable or over-cap large buffer`() {
        val pool192 = FeSegmentBufferPool(maxTotalSpareBytes = 3_500_000L, maxPerBucket = 2)
        val w1 = pool192.acquire(900_000) // 1 MiB
        val w2 = pool192.acquire(900_000) // 1 MiB
        val w3 = pool192.acquire(400_000) // 512 KiB
        w1.release()
        w2.release()
        w3.release()
        assertEquals(3, pool192.spareCount())
        val warmBefore = pool192.spareBytes()

        val big = pool192.acquire(4_100_000)
        assertEquals("Oversized-for-cap buffer should be exact sized, not over-allocated to 5 MiB", 4_100_000, big.bytes.size)
        big.release()
        assertEquals("Releasing unrecyclable large buffer must NOT wipe existing warm spares", 3, pool192.spareCount())
        assertEquals(warmBefore, pool192.spareBytes())

        val pool256 = FeSegmentBufferPool(maxTotalSpareBytes = 6L * 1024 * 1024, maxPerBucket = 2)
        val fourA = pool256.acquire(3_800_000) // 4 MiB
        val fourB = pool256.acquire(3_800_000) // 4 MiB
        val oneA = pool256.acquire(900_000)    // 1 MiB
        val oneB = pool256.acquire(900_000)    // 1 MiB
        fourA.release()
        oneA.release()
        oneB.release()
        assertEquals(3, pool256.spareCount())
        assertEquals(6L * 1024 * 1024, pool256.spareBytes())

        fourB.release()
        assertEquals("Must not wipe unrelated warm buckets when same-bucket already prevents fit", 3, pool256.spareCount())
        assertEquals(6L * 1024 * 1024, pool256.spareBytes())
    }

    // ===================== BUG 9: HEAD request must not get 200 body from playlist cache =====================

    @Test
    fun `FeHlsEngine getCachedPlaylistResponse ignores HEAD requests`() {
        val url = "https://pl.vlogphim.net/m3u8/head-test/playlist.m3u8"
        FeHlsEngine.cachePlaylist(url, "#EXTM3U\n#EXT-X-ENDLIST\n", "application/vnd.apple.mpegurl")
        val headReq = Request.Builder().url(url).head().build()
        assertNull("HEAD must not receive a cached 200 GET body", FeHlsEngine.getCachedPlaylistResponse(headReq))
    }

    // ===================== BUG 6: Non-faststart MP4 tail moov speculative prefetch =====================

    @Test
    fun `HydraxInterceptor speculatively prefetches tail moov segment beyond prefetch window on non-faststart MP4`() {
        // 10 segments (20 MiB) -> tail moov at idx 9, strictly beyond seg0 + ahead(max 5) + 1 = 6!
        val segCount = 10
        val mp4 = makeNonFaststartMp4(segCount)
        val size = mp4.size.toLong()
        val md5Id = 1001
        val resId = 720
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()

        val tokenToIndex = HashMap<String, Int>()
        for (i in 0 until segCount) {
            val tok = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$size/${HydraxPure.FRAGMENT_SIZE}/$i", size)
            tokenToIndex[tok] = i
        }
        val requestedIndices = ConcurrentHashMap.newKeySet<Int>()
        val tailMoovFetched = CountDownLatch(1)

        val srv = startServer { ex ->
            val tok = ex.path.removePrefix("/sora/$size/")
            val idx = tokenToIndex[tok]
            if (idx == null) {
                ex.sendHeaders(404, 0)
                return@startServer
            }
            requestedIndices.add(idx)
            if (idx == segCount - 1) tailMoovFetched.countDown()
            val start = idx * frag
            val len = minOf(frag, mp4.size - start)
            ex.sendHeaders(200, len.toLong())
            ex.body.write(mp4, start, len)
            ex.body.flush()
        }

        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srv.baseUrl}&md5=$md5Id&res=$resId&size=$size"
        val req = Request.Builder().url(relayUrl).header("Range", "bytes=0-65535").build()
        HydraxInterceptor.intercept(fakeChain(req)).use { resp ->
            assertEquals(206, resp.code)
            val probeBytes = resp.body.bytes()
            assertEquals(65536, probeBytes.size)
            assertArrayEquals(mp4.copyOfRange(0, 65536), probeBytes)
        }

        assertTrue(
            "Tail moov segment (idx=${segCount - 1}) must be speculatively prefetched; requested=$requestedIndices",
            tailMoovFetched.await(3, TimeUnit.SECONDS)
        )
    }

    // ===================== BUG 7 (HY): Next-episode warmUp during active episode playback =====================

    @Test
    fun `HydraxInterceptor warmUp downloads next episode seg0 while current episode is actively playing`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val ep1Size = (frag * 4).toLong()
        val ep2Size = (frag * 4).toLong()
        val ep1Data = ByteArray(frag) { (it and 0xFF).toByte() }
        val ep2Data = ByteArray(frag) { ((it xor 0x5A) and 0xFF).toByte() }

        val ep1Tok0 = HydraxCrypto.segmentToken("/mp4/2001/1080/$ep1Size/${HydraxPure.FRAGMENT_SIZE}/0", ep1Size)
        val ep2Tok0 = HydraxCrypto.segmentToken("/mp4/2002/1080/$ep2Size/${HydraxPure.FRAGMENT_SIZE}/0", ep2Size)
        val ep2Seg0Done = CountDownLatch(1)
        val ep2Seg0Hits = AtomicInteger(0)

        val srv = startServer { ex ->
            when (ex.path) {
                "/sora/$ep1Size/$ep1Tok0" -> {
                    ex.sendHeaders(200, ep1Data.size.toLong())
                    ex.body.write(ep1Data)
                    ex.body.flush()
                }
                "/sora/$ep2Size/$ep2Tok0" -> {
                    ep2Seg0Hits.incrementAndGet()
                    ex.sendHeaders(200, ep2Data.size.toLong())
                    ex.body.write(ep2Data)
                    ex.body.flush()
                    ep2Seg0Done.countDown()
                }
                else -> {
                    ex.sendHeaders(200, ep1Data.size.toLong())
                    ex.body.write(ep1Data)
                    ex.body.flush()
                }
            }
        }

        val ep1Url = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srv.baseUrl}&md5=2001&res=1080&size=$ep1Size"
        HydraxInterceptor.intercept(fakeChain(Request.Builder().url(ep1Url).header("Range", "bytes=0-4095").build())).use { resp ->
            assertEquals(206, resp.code)
            assertEquals(4096, resp.body.bytes().size)
        }

        HydraxInterceptor.warmUp(srv.baseUrl, md5Id = 2002, resId = 1080, size = ep2Size, cancelActiveEpisode = false)

        assertTrue(
            "Next-episode warmUp must actually download Episode 2 seg0 instead of self-killing in isStalePrefetch",
            ep2Seg0Done.await(3, TimeUnit.SECONDS)
        )
        assertEquals(1, ep2Seg0Hits.get())
    }

    // ===================== BUG 7 (FE): Next-episode FE warmUp during active episode playback =====================

    @Test
    fun `FeHlsEngine warmUpFromPlaylist prefetches next episode seg0 while current episode is active`() {
        val (ep1Wrap, ep1Ts) = makePngWrappedTs(100, seed = 1)
        val (ep2Wrap, ep2Ts) = makePngWrappedTs(100, seed = 2)
        val ep2Seg0Done = CountDownLatch(1)
        val ep2Hits = AtomicInteger(0)

        val srv = startServer { ex ->
            when {
                ex.path.endsWith("/ep1_0.png") || ex.path.endsWith("/ep1_1.png") -> {
                    ex.sendHeaders(200, ep1Wrap.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(ep1Wrap)
                    ex.body.flush()
                }
                ex.path.endsWith("/ep2_0.png") -> {
                    ep2Hits.incrementAndGet()
                    ex.sendHeaders(200, ep2Wrap.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(ep2Wrap)
                    ex.body.flush()
                    ep2Seg0Done.countDown()
                }
                else -> {
                    ex.sendHeaders(200, ep2Wrap.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(ep2Wrap)
                    ex.body.flush()
                }
            }
        }

        val ep1Pl = "${srv.baseUrl}/m3u8/ep1/index.m3u8"
        val ep1Seg0 = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/ep1_0.png"
        val ep1Seg1 = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/ep1_1.png"
        FeHlsEngine.registerMediaPlaylist(
            ep1Pl,
            "#EXTM3U\n#EXTINF:4.0,\n$ep1Seg0\n#EXTINF:4.0,\n$ep1Seg1\n#EXT-X-ENDLIST\n",
            emptyMap(),
            warmFirstSegment = false
        )
        FeHlsEngine.serveSegmentOrNull(Request.Builder().url(ep1Seg0).build())!!.use { resp ->
            assertEquals(200, resp.code)
            assertArrayEquals(ep1Ts, resp.body.bytes())
        }

        val ep2Pl = "${srv.baseUrl}/m3u8/ep2/index.m3u8"
        val ep2Seg0 = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/ep2_0.png"
        FeHlsEngine.warmUpFromPlaylist(
            playlistUrl = ep2Pl,
            playlistText = "#EXTM3U\n#EXTINF:4.0,\n$ep2Seg0\n#EXT-X-ENDLIST\n",
            playlistHeaders = emptyMap(),
            warmSegments = true
        )

        assertTrue(
            "Next-episode FE warmUp must prefetch ep2_0.png while ep1 is active",
            ep2Seg0Done.await(3, TimeUnit.SECONDS)
        )
        Thread.sleep(100)
        FeHlsEngine.serveSegmentOrNull(Request.Builder().url(ep2Seg0).build())!!.use { resp ->
            assertEquals(200, resp.code)
            assertArrayEquals(ep2Ts, resp.body.bytes())
        }
        assertEquals("Episode 2 seg0 should be a 0ms RAM cache hit after pre-warm", 1, ep2Hits.get())
    }

    // ===================== BUG 1: FE promoted-prefetch rescue hedge survives primary PASS_THROUGH =====================

    @Test
    fun `FeHlsEngine promoted-prefetch rescue hedge succeeds even when stalled primary later returns 403 PASS_THROUGH`() {
        val (wrapped, cleanTs) = makePngWrappedTs(400, seed = 9)
        val reqNum = AtomicInteger(0)
        val rescueStarted = CountDownLatch(1)
        val primaryMayFail = CountDownLatch(1)
        val releaseRescueBody = CountDownLatch(1)

        val srv = startServer { ex ->
            val n = reqNum.incrementAndGet()
            if (n == 1) {
                rescueStarted.await(5, TimeUnit.SECONDS)
                primaryMayFail.await(5, TimeUnit.SECONDS)
                ex.sendHeaders(403, 0)
            } else {
                rescueStarted.countDown()
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                val half = wrapped.size / 2
                ex.body.write(wrapped, 0, half)
                ex.body.flush()
                primaryMayFail.countDown()
                releaseRescueBody.await(3, TimeUnit.SECONDS)
                ex.body.write(wrapped, half, wrapped.size - half)
                ex.body.flush()
            }
        }

        val plUrl = "${srv.baseUrl}/m3u8/rescue/index.m3u8"
        val segUrl = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/rescue_seg.png"
        FeHlsEngine.registerMediaPlaylist(
            plUrl,
            "#EXTM3U\n#EXTINF:4.0,\n$segUrl\n#EXT-X-ENDLIST\n",
            emptyMap(),
            warmFirstSegment = true
        )
        Thread.sleep(100)

        val resp = FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrl).build())
        assertTrue("Rescue hedge should deliver valid 200 response instead of failing/pass-through", resp != null && resp.code == 200)
        Thread {
            Thread.sleep(150)
            releaseRescueBody.countDown()
        }.start()

        val readBytes = resp!!.use { it.body.bytes() }
        assertArrayEquals("Reader must receive complete uncorrupted TS from rescue hedge", cleanTs, readBytes)
    }

    // ===================== BUG 11: HY promoted-prefetch striped to Mirror B rescues on Mirror A =====================

    @Test
    fun `HydraxInterceptor promoted-prefetch striped to Mirror B rescues on distinct Mirror A`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 4).toLong()
        val segData = ByteArray(frag) { ((it * 19 + 11) and 0xFF).toByte() }
        val md5Id = 3003
        val resId = 1080
        val tok2 = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/2", totalSize)

        val mirrorAHitsOnSeg2 = AtomicInteger(0)
        val mirrorBHitsOnSeg2 = AtomicInteger(0)
        val seg2StallOnB = CountDownLatch(1)
        val releaseB = CountDownLatch(1)

        val srvA = startServer { ex ->
            val tok = ex.path.removePrefix("/sora/$totalSize/")
            if (tok == tok2) mirrorAHitsOnSeg2.incrementAndGet()
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
        }
        val srvB = startServer { ex ->
            val tok = ex.path.removePrefix("/sora/$totalSize/")
            if (tok == tok2) {
                mirrorBHitsOnSeg2.incrementAndGet()
                seg2StallOnB.countDown()
                releaseB.await(5, TimeUnit.SECONDS)
                ex.sendHeaders(503, 0)
                return@startServer
            }
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
        }

        HydraxInterceptor.registerDomainPool(srvA.baseUrl, md5Id, resId, totalSize, listOf(srvA.baseUrl, srvB.baseUrl))

        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srvA.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"
        HydraxInterceptor.intercept(fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-1023").build())).use { resp ->
            assertEquals(206, resp.code)
            assertEquals(1024, resp.body.bytes().size)
        }

        assertTrue("Striped prefetch for seg2 should hit Mirror B", seg2StallOnB.await(3, TimeUnit.SECONDS))

        val seg2Start = 2L * frag
        try {
            HydraxInterceptor.intercept(
                fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=$seg2Start-${seg2Start + 4095}").build())
            ).use { resp ->
                assertEquals(206, resp.code)
                assertEquals(4096, resp.body.bytes().size)
            }
        } finally {
            releaseB.countDown()
        }

        assertTrue(
            "Rescue hedge for seg2 stalled on Mirror B must hit Mirror A (mirrorA=${mirrorAHitsOnSeg2.get()}, mirrorB=${mirrorBHitsOnSeg2.get()})",
            mirrorAHitsOnSeg2.get() >= 1
        )
        assertEquals(
            "Rescue hedge must NOT hit already-stalled Mirror B a second time",
            1,
            mirrorBHitsOnSeg2.get()
        )
    }

    // ===================== BUG 12: Rapid scrub close()-after-open() aborts abandoned urgent download =====================

    @Test
    fun `HydraxInterceptor aborts abandoned urgent segment immediately when old reader closes after new seek opens`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 20).toLong()
        val fastSeg = ByteArray(frag) { (it and 0xFF).toByte() }
        val md5Id = 4004
        val resId = 720
        val tok5 = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/5", totalSize)
        val seg5BytesSent = AtomicInteger(0)
        val seg5FirstChunkSent = CountDownLatch(1)
        val seg5ConnectionClosed = CountDownLatch(1)

        val srv = startServer { ex ->
            val tok = ex.path.removePrefix("/sora/$totalSize/")
            if (tok == tok5) {
                ex.sendHeaders(200, frag.toLong())
                val chunk = ByteArray(16 * 1024) { 0x2A }
                try {
                    var sent = 0
                    while (sent < frag) {
                        val n = minOf(chunk.size, frag - sent)
                        ex.body.write(chunk, 0, n)
                        ex.body.flush()
                        sent += n
                        seg5BytesSent.set(sent)
                        if (sent >= 32 * 1024) seg5FirstChunkSent.countDown()
                        Thread.sleep(60)
                    }
                } catch (_: Exception) {
                    // Expected when client cancels socket immediately!
                } finally {
                    seg5ConnectionClosed.countDown()
                }
                return@startServer
            }
            ex.sendHeaders(200, fastSeg.size.toLong())
            ex.body.write(fastSeg)
            ex.body.flush()
        }

        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srv.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"
        HydraxInterceptor.intercept(fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-1023").build())).use {
            it.body.bytes()
        }

        val seg5Pos = 5L * frag
        val respA = HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=$seg5Pos-${seg5Pos + frag - 1}").build())
        )
        val srcA = respA.body.source()
        val bufA = okio.Buffer()
        assertTrue(srcA.read(bufA, 16 * 1024) > 0)
        assertTrue(seg5FirstChunkSent.await(2, TimeUnit.SECONDS))

        val seg15Pos = 15L * frag
        HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=$seg15Pos-${seg15Pos + 4095}").build())
        ).use { respB ->
            assertEquals(206, respB.code)
            assertEquals(4096, respB.body.bytes().size)
        }

        respA.close()
        assertTrue("Abandoned seg5 HTTP stream should abort quickly after close()", seg5ConnectionClosed.await(1500, TimeUnit.MILLISECONDS))
        assertTrue(
            "Abandoned seg5 should abort well before downloading full 2 MiB (sent=${seg5BytesSent.get()})",
            seg5BytesSent.get() < frag / 2
        )
    }

    // ===================== BUG 2: FE urgent retry must not double-hedge after tryFeUrgentHedged =====================

    @Test
    fun `FeHlsEngine urgent retry after 503 does not double-hedge or send excess requests`() {
        val (wrapped, cleanTs) = makePngWrappedTs(120, seed = 13)
        val hits = AtomicInteger(0)

        val srv = startServer { ex ->
            val n = hits.incrementAndGet()
            if (n == 1) {
                ex.sendHeaders(503, 0)
            } else {
                // Simulate a 1.9s slow TTFB on retry #2: if BUG 2 spawns a second rescue hedge
                // after tryFeUrgentHedged already failed, a 3rd HTTP request will fire!
                Thread.sleep(1900)
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                ex.body.write(wrapped)
                ex.body.flush()
            }
        }

        val segUrl = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/retry_nodouble.png"
        val resp = FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrl).build())
        assertTrue(resp != null && resp.code == 200)
        val got = resp!!.use { it.body.bytes() }
        assertArrayEquals(cleanTs, got)
        assertEquals("Expected 1 failed attempt + 1 clean fresh-socket retry (no double hedge)", 2, hits.get())
    }

    // ===================== BUG 4 & 5: Atomic cancelIfUnused vs attachReader / promoteToUrgent =====================

    @Test
    fun `ProgressiveSegment and FeProgressiveSegment cancelIfUnused is atomic against attachReader and promoteToUrgent`() {
        // Active reader prevents cancellation
        val hyBusy = ProgressiveSegment(1024, isPrefetch = true)
        assertTrue(hyBusy.attachReader())
        assertTrue(!hyBusy.cancelIfUnused())
        assertTrue(!hyBusy.isFailed)
        assertTrue(!hyBusy.cancelled)
        hyBusy.detachReader()

        // Zero-reader cancelIfUnused atomically blocks future attachReader and promoteToUrgent
        assertTrue(hyBusy.cancelIfUnused())
        assertTrue(hyBusy.isFailed)
        assertTrue(hyBusy.cancelled)
        assertTrue(!hyBusy.attachReader())
        assertTrue(!hyBusy.promoteToUrgent())
        hyBusy.finishLoader()

        // Same invariant on FeProgressiveSegment
        val feBusy = FeProgressiveSegment(isPrefetch = true)
        assertTrue(feBusy.attachReader())
        assertTrue(!feBusy.cancelIfUnused())
        assertTrue(!feBusy.isFailed)
        feBusy.detachReader()

        assertTrue(feBusy.cancelIfUnused())
        assertTrue(feBusy.isFailed)
        assertTrue(feBusy.cancelled)
        assertTrue(!feBusy.attachReader())
        assertTrue(!feBusy.promoteToUrgent())
        feBusy.finishLoader()
    }

    // ===================== BUG 9: End-to-end 302 redirect playlist URI rewrite + single-flight join =====================

    @Test
    fun `FeHlsEngine warmUpUrlAsync rewrites relative URIs across 302 redirect and serves single-flight join`() {
        val (wrapped, cleanTs) = makePngWrappedTs(80, seed = 21)
        val playlistHits = AtomicInteger(0)
        val srv = startServer { ex ->
            when (ex.path) {
                "/file/abc" -> {
                    playlistHits.incrementAndGet()
                    ex.sendHeaders(302, 0, mapOf("Location" to "/m3u8/99/playlist.m3u8"))
                }
                "/m3u8/99/playlist.m3u8" -> {
                    // Relative segment path inside redirected directory (hits cdn2.nonprofitimgs.asia segment below)
                    val body = "#EXTM3U\n#EXTINF:4.0,\n../../cdn2.nonprofitimgs.asia/redir_seg0.png\n#EXT-X-ENDLIST\n"
                        .toByteArray(Charsets.UTF_8)
                    ex.sendHeaders(200, body.size.toLong(), mapOf("Content-Type" to "application/vnd.apple.mpegurl"))
                    ex.body.write(body)
                    ex.body.flush()
                }
                "/cdn2.nonprofitimgs.asia/redir_seg0.png" -> {
                    ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped)
                    ex.body.flush()
                }
                else -> ex.sendHeaders(404, 0)
            }
        }

        val origUrl = "${srv.baseUrl}/file/abc"
        FeHlsEngine.warmUpUrlAsync(origUrl, emptyMap(), warmSegments = true)
        // ExoPlayer immediately requests the original URL -> must join single-flight and receive rewritten absolute URI!
        val cachedResp = FeHlsEngine.getCachedPlaylistResponse(Request.Builder().url(origUrl).build())
        assertTrue("Expected single-flight cached playlist response", cachedResp != null && cachedResp.code == 200)
        val playlistText = cachedResp!!.use { it.body.string() }
        val expectedAbsSeg = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/redir_seg0.png"
        assertTrue("Rewritten playlist must contain absolute resolved segment URL: $playlistText", playlistText.contains(expectedAbsSeg))
        assertEquals("Single-flight join must hit origin /file/abc only once", 1, playlistHits.get())

        // Serving the rewritten segment URL must succeed with clean stripped TS
        val segResp = FeHlsEngine.serveSegmentOrNull(Request.Builder().url(expectedAbsSeg).build())
        assertTrue(segResp != null && segResp.code == 200)
        assertArrayEquals(cleanTs, segResp!!.use { it.body.bytes() })
    }

    // ===================== BUG 12 (FE): Rapid scrub close()-after-open() aborts slow FE segment =====================

    @Test
    fun `FeHlsEngine aborts abandoned slow segment immediately when old reader closes after new seek opens`() {
        val (wrapped, cleanTs) = makePngWrappedTs(3000, seed = 5) // ~564 KiB
        val seg0Sent = AtomicInteger(0)
        val seg0Started = CountDownLatch(1)
        val seg0Aborted = CountDownLatch(1)

        val srv = startServer { ex ->
            if (ex.path.endsWith("/slow0.png")) {
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                try {
                    // Send header + first 32 KiB quickly so initHeader passes, then drip slowly
                    val initial = minOf(32 * 1024, wrapped.size)
                    ex.body.write(wrapped, 0, initial)
                    ex.body.flush()
                    seg0Sent.set(initial)
                    seg0Started.countDown()
                    var pos = initial
                    while (pos < wrapped.size) {
                        Thread.sleep(60)
                        val n = minOf(8 * 1024, wrapped.size - pos)
                        ex.body.write(wrapped, pos, n)
                        ex.body.flush()
                        pos += n
                        seg0Sent.set(pos)
                    }
                } catch (_: Exception) {
                    // Expected on immediate socket cancel
                } finally {
                    seg0Aborted.countDown()
                }
            } else {
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                ex.body.write(wrapped)
                ex.body.flush()
            }
        }

        val plUrl = "${srv.baseUrl}/m3u8/scrub/index.m3u8"
        val segUrls = (0..12).map { i ->
            if (i == 0) "${srv.baseUrl}/cdn2.nonprofitimgs.asia/slow0.png"
            else "${srv.baseUrl}/cdn2.nonprofitimgs.asia/fast$i.png"
        }
        val m3u8 = buildString {
            append("#EXTM3U\n")
            for (u in segUrls) append("#EXTINF:4.0,\n").append(u).append('\n')
            append("#EXT-X-ENDLIST\n")
        }
        FeHlsEngine.registerMediaPlaylist(plUrl, m3u8, emptyMap(), warmFirstSegment = false)

        // Reader A opens slow0.png and reads first 4 KiB while keeping Response A open
        val respA = FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrls[0]).build())!!
        val buf = okio.Buffer()
        assertTrue(respA.body.source().read(buf, 4096) > 0)
        assertTrue(seg0Started.await(2, TimeUnit.SECONDS))

        // Reader B jumps to seg 10 BEFORE Response A closes
        FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrls[10]).build())!!.use { respB ->
            assertEquals(200, respB.code)
            assertArrayEquals(cleanTs, respB.body.bytes())
        }

        // Now Reader A closes -> slow0.png must cancel immediately instead of dripping all 564 KiB
        respA.close()
        assertTrue("Abandoned slow0.png should abort quickly after close()", seg0Aborted.await(1500, TimeUnit.MILLISECONDS))
        assertTrue(
            "Abandoned slow0.png should stop well before full download (sent=${seg0Sent.get()}/${wrapped.size})",
            seg0Sent.get() < wrapped.size / 2
        )
    }

    // ===================== Mid-stream truncation retry preserves already-published prefix =====================

    @Test
    fun `FeHlsEngine mid-stream truncation retries on fresh socket without corrupting already-streamed prefix`() {
        val (wrapped, cleanTs) = makePngWrappedTs(500, seed = 31) // ~94 KiB clean TS
        val attempts = AtomicInteger(0)
        val srv = startServer { ex ->
            val n = attempts.incrementAndGet()
            ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
            if (n == 1) {
                // Truncate mid-stream after sending 40% of wrapped payload!
                val cut = (wrapped.size * 4) / 10
                ex.body.write(wrapped, 0, cut)
                ex.body.flush()
                ex.close()
            } else {
                ex.body.write(wrapped)
                ex.body.flush()
            }
        }

        val segUrl = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/trunc_retry.png"
        val resp = FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrl).build())!!
        val received = resp.use { it.body.bytes() }
        assertArrayEquals("Fresh-socket retry must seamlessly resume after truncated attempt", cleanTs, received)
        assertEquals(2, attempts.get())
    }

    // ===================== BUG 16: Seeking directly into >=75% of seg promotes stalled inflight next seg =====================

    @Test
    fun `HydraxInterceptor seek into final 25 percent promotes already-inflight stalled next segment and rescues it`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 4).toLong()
        val segData = ByteArray(frag) { ((it * 13 + 7) and 0xFF).toByte() }
        val md5Id = 5005
        val resId = 1080
        val tok2 = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/2", totalSize)

        val seg2MirrorAHits = AtomicInteger(0)
        val seg2StalledOnB = CountDownLatch(1)
        val releaseB = CountDownLatch(1)

        val srvA = startServer { ex ->
            val tok = ex.path.removePrefix("/sora/$totalSize/")
            if (tok == tok2) seg2MirrorAHits.incrementAndGet()
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
        }
        val srvB = startServer { ex ->
            val tok = ex.path.removePrefix("/sora/$totalSize/")
            if (tok == tok2) {
                seg2StalledOnB.countDown()
                releaseB.await(5, TimeUnit.SECONDS)
                ex.sendHeaders(503, 0)
                return@startServer
            }
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
        }

        HydraxInterceptor.registerDomainPool(srvA.baseUrl, md5Id, resId, totalSize, listOf(srvA.baseUrl, srvB.baseUrl))
        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srvA.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"

        // Read seg0 -> launches seg1 (Mirror A) and striped seg2 (Mirror B -> stalls at 0 bytes)
        HydraxInterceptor.intercept(fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-1023").build())).use {
            it.body.bytes()
        }
        assertTrue(seg2StalledOnB.await(3, TimeUnit.SECONDS))

        // Seek directly into 85% of seg1 -> schedulePrefetch MUST promote & arm rescue for already-inflight seg2!
        val seg1At85 = frag.toLong() + (frag * 85L) / 100L
        try {
            HydraxInterceptor.intercept(
                fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=$seg1At85-${seg1At85 + 1023}").build())
            ).use {
                assertEquals(206, it.code)
                assertEquals(1024, it.body.bytes().size)
            }
            // Wait up to 3s for rescue timer to fire on Mirror A BEFORE we even read seg2!
            val deadline = System.currentTimeMillis() + 3_000L
            while (seg2MirrorAHits.get() == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50)
            }
            assertTrue(
                "Seeking into >=75% of seg1 must promote & rescue stalled inflight seg2 on Mirror A",
                seg2MirrorAHits.get() >= 1
            )
        } finally {
            releaseB.countDown()
        }
    }

    // ===================== ComponentCallbacks2 trimMemory smoke test =====================

    @Test
    fun `HydraxInterceptor and FeHlsEngine trimMemory safely shrink and clear without crashing`() {
        val (wrapped, cleanTs) = makePngWrappedTs(100, seed = 42)
        val srv = startServer { ex ->
            ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
            ex.body.write(wrapped)
            ex.body.flush()
        }
        val segUrl = "${srv.baseUrl}/cdn2.nonprofitimgs.asia/trim_seg.png"
        FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrl).build())!!.use {
            assertArrayEquals(cleanTs, it.body.bytes())
        }
        // Partial trim & full trim must execute cleanly and allow subsequent playback
        FeHlsEngine.trimMemory(0.50)
        FeHlsEngine.trimMemory(0.0)
        HydraxInterceptor.trimMemory(0.25)
        HydraxInterceptor.trimMemory(0.0)

        FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrl).build())!!.use {
            assertEquals(200, it.code)
            assertArrayEquals(cleanTs, it.body.bytes())
        }
    }

    // ===================== Deep-pass: HY permanent 404 fast-fail vs mixed 503/404 =====================

    @Test
    fun `HydraxInterceptor returns HTTP 404 directly on dead video instead of HTTP 200 retry storm`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 2).toLong()
        val md5Id = 6001
        val resId = 1080
        val hits = AtomicInteger(0)

        val srv = startServer { ex ->
            hits.incrementAndGet()
            ex.sendHeaders(404, 0)
        }

        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srv.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"
        HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-1023").build())
        ).use { resp ->
            assertEquals("Permanent 404 on sole mirror must fail fast directly to ExoPlayer", 404, resp.code)
        }
        assertEquals("Should not retry a confirmed 404 on a single mirror", 1, hits.get())
    }

    @Test
    fun `HydraxInterceptor recovers when Mirror A returns transient 503 and Mirror B returns 404`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 2).toLong()
        val segData = ByteArray(frag) { ((it * 11 + 3) and 0xFF).toByte() }
        val md5Id = 6002
        val resId = 1080
        val mirrorAHits = AtomicInteger(0)

        val srvA = startServer { ex ->
            if (mirrorAHits.incrementAndGet() == 1) {
                ex.sendHeaders(503, 0)
            } else {
                ex.sendHeaders(200, segData.size.toLong())
                ex.body.write(segData)
                ex.body.flush()
            }
        }
        val srvB = startServer { ex ->
            ex.sendHeaders(404, 0)
        }

        HydraxInterceptor.registerDomainPool(srvA.baseUrl, md5Id, resId, totalSize, listOf(srvA.baseUrl, srvB.baseUrl))
        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srvA.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"
        HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-4095").build())
        ).use { resp ->
            assertEquals("Must retry Mirror A after transient 503 instead of failing permanently on Mirror B 404", 206, resp.code)
            assertArrayEquals(segData.copyOfRange(0, 4096), resp.body.bytes())
        }
        assertTrue(mirrorAHits.get() >= 2)
    }

    // ===================== Deep-pass: Queued prefetch promoted to urgent escapes saturated prefetch pool =====================

    @Test
    fun `FeHlsEngine queued prefetch promoted to urgent dispatches immediately on urgentExecutor when prefetch pool is saturated`() {
        val (wrapped, cleanTs) = makePngWrappedTs(80, seed = 61)
        val stallRelease = CountDownLatch(1)
        val blockedCount = AtomicInteger(0)
        val fastTargetStarted = CountDownLatch(1)

        val srv = startServer { ex ->
            if (ex.path.contains("/block_")) {
                blockedCount.incrementAndGet()
                stallRelease.await(5, TimeUnit.SECONDS)
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                ex.body.write(wrapped)
                ex.body.flush()
            } else {
                if (ex.path.endsWith("/target_promoted.png")) fastTargetStarted.countDown()
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                ex.body.write(wrapped)
                ex.body.flush()
            }
        }

        val plUrl = "${srv.baseUrl}/m3u8/queue_starve/index.m3u8"
        // Seg 0 fast, segs 1..4 saturate prefetchExecutor, seg 5 is queued behind them (or seek target)
        val segUrls = listOf(
            "${srv.baseUrl}/cdn2.nonprofitimgs.asia/start0.png",
            "${srv.baseUrl}/cdn2.nonprofitimgs.asia/block_1.png",
            "${srv.baseUrl}/cdn2.nonprofitimgs.asia/block_2.png",
            "${srv.baseUrl}/cdn2.nonprofitimgs.asia/block_3.png",
            "${srv.baseUrl}/cdn2.nonprofitimgs.asia/block_4.png",
            "${srv.baseUrl}/cdn2.nonprofitimgs.asia/target_promoted.png"
        )
        val m3u8 = buildString {
            append("#EXTM3U\n")
            for (u in segUrls) append("#EXTINF:4.0,\n").append(u).append('\n')
            append("#EXT-X-ENDLIST\n")
        }
        FeHlsEngine.registerMediaPlaylist(plUrl, m3u8, emptyMap(), warmFirstSegment = false)

        try {
            // Request seg 0 -> schedules lookahead prefetches for segs 1..5 (saturating prefetchExecutor with block_1..4)
            FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrls[0]).build())!!.use {
                assertArrayEquals(cleanTs, it.body.bytes())
            }
            // Give prefetchExecutor a moment to pick up blocking tasks
            val waitDeadline = System.currentTimeMillis() + 1_000L
            while (blockedCount.get() < 2 && System.currentTimeMillis() < waitDeadline) {
                Thread.sleep(25)
            }

            // Seek to seg 5 while prefetchExecutor threads are 100% blocked on block_*!
            val t0 = System.currentTimeMillis()
            FeHlsEngine.serveSegmentOrNull(Request.Builder().url(segUrls[5]).build())!!.use { resp ->
                assertEquals(200, resp.code)
                assertArrayEquals(cleanTs, resp.body.bytes())
            }
            val elapsedMs = System.currentTimeMillis() - t0
            assertTrue("Promoted queued segment must finish via urgentExecutor without waiting 5s for prefetch pool (took ${elapsedMs}ms)", elapsedMs < 2_500L)
        } finally {
            stallRelease.countDown()
        }
    }

    // ===================== Deep-pass: Short trailing 1-packet & 2-packet PNG-wrapped TS on FE =====================

    @Test
    fun `FeHlsEngine strips PNG wrapper cleanly on 1-packet and 2-packet trailing MPEG-TS segments`() {
        val pngHeader = ByteArray(FeStreamHealth.EXPECTED_TS_OFFSET) { 0x22 }
        val pngMagic = byteArrayOf(0x89.toByte(), 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A)
        val iend = byteArrayOf(0x49, 0x45, 0x4E, 0x44, 0xAE.toByte(), 0x42, 0x60, 0x82.toByte())
        System.arraycopy(pngMagic, 0, pngHeader, 0, pngMagic.size)
        System.arraycopy(iend, 0, pngHeader, pngHeader.size - iend.size, iend.size)

        fun buildTs(packets: Int): ByteArray = ByteArray(packets * 188) { idx ->
            if (idx % 188 == 0) 0x47 else ((idx * 17 + packets) and 0xFF).toByte()
        }

        val ts1 = buildTs(1)
        val ts2 = buildTs(2)
        val wrapped1 = pngHeader + ts1
        val wrapped2 = pngHeader + ts2

        val srv = startServer { ex ->
            val payload = if (ex.path.endsWith("/tail1.png")) wrapped1 else wrapped2
            ex.sendHeaders(200, payload.size.toLong(), mapOf("Content-Type" to "image/png"))
            ex.body.write(payload)
            ex.body.flush()
        }

        FeHlsEngine.serveSegmentOrNull(Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/tail1.png").build())!!.use {
            assertEquals(200, it.code)
            assertArrayEquals(ts1, it.body.bytes())
        }
        FeHlsEngine.serveSegmentOrNull(Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/tail2.png").build())!!.use {
            assertEquals(200, it.code)
            assertArrayEquals(ts2, it.body.bytes())
        }
    }

    // ===================== Deep-pass: Variant cache dedup & 302 redirect Set-Cookie propagation =====================

    @Test
    fun `FeHlsEngine warmUpFromPlaylist skips redundant variant fetches and propagates 302 Set-Cookie`() {
        val (wrapped, cleanTs) = makePngWrappedTs(50, seed = 77)
        val variantHits = AtomicInteger(0)
        val seenCookieOnVariant = AtomicReference<String?>(null)
        val seenCookieOnSeg = AtomicReference<String?>(null)
        val segReady = CountDownLatch(1)

        lateinit var srv: MiniHttpServer
        srv = startServer { ex ->
            when (ex.path) {
                "/master_redir" -> {
                    ex.sendHeaders(
                        302, 0,
                        mapOf(
                            "Location" to "/hls/master.m3u8",
                            "Set-Cookie" to "edge_tok=fresh42; Path=/"
                        )
                    )
                }
                "/hls/master.m3u8" -> {
                    val master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=3200000,RESOLUTION=1920x1080\n1080p.m3u8\n"
                        .toByteArray(Charsets.UTF_8)
                    ex.sendHeaders(200, master.size.toLong(), mapOf("Content-Type" to "application/vnd.apple.mpegurl"))
                    ex.body.write(master)
                    ex.body.flush()
                }
                "/hls/1080p.m3u8" -> {
                    variantHits.incrementAndGet()
                    seenCookieOnVariant.set(ex.headers["cookie"])
                    val media = "#EXTM3U\n#EXTINF:4.0,\n${srv.baseUrl}/cdn2.nonprofitimgs.asia/cookie_seg0.png\n#EXT-X-ENDLIST\n"
                        .toByteArray(Charsets.UTF_8)
                    ex.sendHeaders(200, media.size.toLong(), mapOf("Content-Type" to "application/vnd.apple.mpegurl"))
                    ex.body.write(media)
                    ex.body.flush()
                }
                "/cdn2.nonprofitimgs.asia/cookie_seg0.png" -> {
                    seenCookieOnSeg.set(ex.headers["cookie"])
                    ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped)
                    ex.body.flush()
                    segReady.countDown()
                }
                else -> ex.sendHeaders(404, 0)
            }
        }

        val masterUrl = "${srv.baseUrl}/master_redir"
        FeHlsEngine.warmUpUrlAsync(masterUrl, mapOf("Cookie" to "edge_tok=stale0; keep=1"), warmSegments = true)
        assertTrue("Expected seg0 warm-up via 302 master -> variant", segReady.await(4, TimeUnit.SECONDS))

        // Verify Set-Cookie from 302 hop overrode stale edge_tok while preserving keep=1
        assertEquals("edge_tok=fresh42; keep=1", seenCookieOnVariant.get())
        assertEquals("edge_tok=fresh42; keep=1", seenCookieOnSeg.get())

        // Verify getCachedPlaylistText exposes master playlist for 0ms quality badge
        val cachedMaster = FeHlsEngine.getCachedPlaylistText(masterUrl)
        assertTrue(cachedMaster != null && FeHlsPure.parseMasterMaxHeight(cachedMaster) == 1080)

        // Calling warmUpFromPlaylist again must NOT re-fetch already-fresh variant 1080p.m3u8!
        FeHlsEngine.warmUpFromPlaylist(masterUrl, cachedMaster!!, emptyMap(), warmSegments = false)
        Thread.sleep(200)
        assertEquals("Variant 1080p.m3u8 must be fetched only once while fresh in cache", 1, variantHits.get())

        // Segment serves cleanly
        FeHlsEngine.serveSegmentOrNull(
            Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/cookie_seg0.png").build()
        )!!.use {
            assertArrayEquals(cleanTs, it.body.bytes())
        }
    }

    // ===================== Deep-pass: HY queued prefetch promoted to urgent escapes saturated fetchExecutor =====================

    @Test
    fun `HydraxInterceptor queued prefetch promoted to urgent dispatches immediately on urgentExecutor when prefetch pool is saturated`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 8).toLong()
        val segData = ByteArray(frag) { ((it * 19 + 5) and 0xFF).toByte() }
        val md5Id = 6003
        val resId = 1080
        fun tok(idx: Int) = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/$idx", totalSize)
        val blockingTokens = setOf(tok(1), tok(2), tok(3), tok(4))
        val targetToken = tok(5)

        val releaseBlockers = CountDownLatch(1)
        val blockedCount = AtomicInteger(0)

        val srv = startServer { ex ->
            val t = ex.path.removePrefix("/sora/$totalSize/")
            if (t in blockingTokens) {
                blockedCount.incrementAndGet()
                releaseBlockers.await(5, TimeUnit.SECONDS)
            }
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
        }

        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srv.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"
        try {
            // Read seg0 -> launches lookahead prefetches for seg1..5 (saturating fetchExecutor with seg1..4)
            HydraxInterceptor.intercept(
                fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-1023").build())
            ).use { it.body.bytes() }

            val waitDeadline = System.currentTimeMillis() + 1_000L
            while (blockedCount.get() < 2 && System.currentTimeMillis() < waitDeadline) {
                Thread.sleep(25)
            }

            // Seek to seg5 while fetchExecutor is 100% blocked on seg1..4 -> must escape onto urgentExecutor!
            val seg5Start = frag.toLong() * 5L
            val t0 = System.currentTimeMillis()
            HydraxInterceptor.intercept(
                fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=$seg5Start-${seg5Start + 4095}").build())
            ).use { resp ->
                assertEquals(206, resp.code)
                assertArrayEquals(segData.copyOfRange(0, 4096), resp.body.bytes())
            }
            val elapsedMs = System.currentTimeMillis() - t0
            assertTrue("Promoted queued HY segment must bypass saturated fetchExecutor (took ${elapsedMs}ms)", elapsedMs < 2_500L)
            assertTrue(targetToken.isNotEmpty())
        } finally {
            releaseBlockers.countDown()
        }
    }

    // ===================== Deep-pass: HY warmUp re-warms evicted seg0 even when correction is already cached =====================

    @Test
    fun `HydraxInterceptor warmUp re-warms evicted seg0 even when totalSizeCorrectionCache already has entry`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 2).toLong()
        val segData = ByteArray(frag) { ((it * 23 + 1) and 0xFF).toByte() }
        val md5Id = 6004
        val resId = 1080
        val seg0Tok = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/0", totalSize)
        val seg0Hits = AtomicInteger(0)
        val secondWarmDone = CountDownLatch(2)

        val srv = startServer { ex ->
            val t = ex.path.removePrefix("/sora/$totalSize/")
            if (t == seg0Tok) seg0Hits.incrementAndGet()
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
            if (t == seg0Tok) secondWarmDone.countDown()
        }

        // First warmUp populates both totalSizeCorrectionCache AND segmentCache[seg0]
        HydraxInterceptor.warmUp(srv.baseUrl, md5Id, resId, totalSize, cancelActiveEpisode = false)
        val d1 = System.currentTimeMillis() + 3_000L
        while (seg0Hits.get() < 1 && System.currentTimeMillis() < d1) Thread.sleep(25)
        assertEquals(1, seg0Hits.get())

        // Simulate LRU eviction of seg0 during ending playback while totalSizeCorrectionCache stays warm
        HydraxInterceptor.clearCache()

        // Second warmUp (94% refresh!) must re-warm evicted seg0 even though correction is already cached!
        HydraxInterceptor.warmUp(srv.baseUrl, md5Id, resId, totalSize, cancelActiveEpisode = false)
        assertTrue("Second warmUp must re-fetch evicted seg0 for 0ms next-ep start", secondWarmDone.await(3, TimeUnit.SECONDS))
        assertEquals(2, seg0Hits.get())
    }
}
