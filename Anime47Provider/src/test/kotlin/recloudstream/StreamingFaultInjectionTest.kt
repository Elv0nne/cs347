package recloudstream

import okhttp3.Call
import okhttp3.Connection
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
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.BufferedReader
import java.io.IOException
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

    // ===================== Deep-audit fixes: feVideoInterceptor mid-skip IOException cleanup =====================

    @Test
    fun `executeFeVideoInterceptor closes response body and rethrows IOException on mid-skip failure instead of returning corrupted 200`() {
        val (wrapped, _) = makePngWrappedTs(tsPacketCount = 10, seed = 3)
        val bodyClosed = AtomicBoolean(false)
        val readCount = AtomicInteger(0)

        // Custom Okio Source that delivers PNG magic bytes then throws IOException mid-peek/skip
        // (simulating mid-skip TCP reset).
        val failingSource = object : Source {
            private var pos = 0
            override fun read(sink: Buffer, byteCount: Long): Long {
                val nCall = readCount.incrementAndGet()
                if (nCall == 1) {
                    val chunk = minOf(16, wrapped.size - pos)
                    sink.write(wrapped, pos, chunk)
                    pos += chunk
                    return chunk.toLong()
                }
                throw IOException("Simulated mid-peek TCP RST")
            }
            override fun timeout(): Timeout = Timeout.NONE
            override fun close() {
                bodyClosed.set(true)
            }
        }

        // URL uses chunked/unknown length (contentLength = -1) so FeHlsEngine.serveSegmentOrNull falls through
        // cleanly to executeFeVideoInterceptor's pass-through stripping path.
        val req = Request.Builder()
            .url("http://127.0.0.1:9/cdn2.nonprofitimgs.asia/mid_skip_fail.png")
            .build()
        val failingChain = object : Interceptor.Chain {
            override fun request(): Request = req
            override fun proceed(request: Request): Response {
                val body = object : ResponseBody() {
                    override fun contentType() = "image/png".toMediaTypeOrNull()
                    override fun contentLength() = wrapped.size.toLong()
                    override fun source() = failingSource.buffer()
                    override fun close() {
                        bodyClosed.set(true)
                        super.close()
                    }
                }
                return Response.Builder()
                    .request(request)
                    .protocol(Protocol.HTTP_1_1)
                    .code(200)
                    .message("OK")
                    .header("Content-Length", wrapped.size.toString())
                    .body(body)
                    .build()
            }
            override fun connection(): Connection? = null
            override fun call(): Call = throw UnsupportedOperationException()
            override fun connectTimeoutMillis(): Int = 5000
            override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            override fun readTimeoutMillis(): Int = 5000
            override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            override fun writeTimeoutMillis(): Int = 5000
            override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
        }

        // Pre-seed FeHlsEngine with no matching server so serveSegmentOrNull fails & passes through to chain.proceed!
        var thrown: IOException? = null
        try {
            executeFeVideoInterceptor(failingChain, "FeTest") { OkHttpClient() }
        } catch (e: IOException) {
            thrown = e
        }
        assertNotNull("Mid-peek/skip IOException MUST propagate instead of returning half-consumed HTTP 200", thrown)
        assertTrue("Original response body MUST be closed on IOException cleanup", bodyClosed.get())
    }

    // ===================== Deep-audit fixes: FE fetchPlaylistSync single-flight + redirect finalUrl + quality split =====================

    @Test
    fun `FeHlsEngine fetchPlaylistSync deduplicates concurrent callers, preserves redirect finalUrl, and splits FE qualities`() {
        val masterHits = AtomicInteger(0)
        val masterBody = """
            #EXTM3U
            #EXT-X-VERSION:3
            #EXT-X-STREAM-INF:BANDWIDTH=3200000,RESOLUTION=1920x1080
            1080p.m3u8
            #EXT-X-STREAM-INF:BANDWIDTH=1600000,RESOLUTION=1280x720
            720p.m3u8
            #EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=854x480
            480p.m3u8
        """.trimIndent().toByteArray(Charsets.UTF_8)

        val srv = startServer { ex ->
            when (ex.path) {
                "/file/hash99" -> {
                    masterHits.incrementAndGet()
                    Thread.sleep(120)
                    ex.sendHeaders(302, 0, mapOf("Location" to "/hls/ep99/master.m3u8"))
                }
                "/hls/ep99/master.m3u8" -> {
                    ex.sendHeaders(200, masterBody.size.toLong(), mapOf("Content-Type" to "application/vnd.apple.mpegurl"))
                    ex.body.write(masterBody)
                    ex.body.flush()
                }
                else -> ex.sendHeaders(404, 0)
            }
        }

        val masterUrl = "${srv.baseUrl}/file/hash99"
        val results = arrayOfNulls<FeHlsEngine.CachedPlaylist>(4)
        val start = CountDownLatch(1)
        val done = CountDownLatch(4)
        for (i in 0 until 4) {
            Thread {
                start.await(2, TimeUnit.SECONDS)
                results[i] = FeHlsEngine.fetchPlaylistSync(masterUrl, emptyMap())
                done.countDown()
            }.start()
        }
        start.countDown()
        assertTrue(done.await(4, TimeUnit.SECONDS))
        assertEquals("Single-flight fetchPlaylistSync must issue strictly 1 HTTP request", 1, masterHits.get())

        val entry = results[0]!!
        assertEquals("${srv.baseUrl}/hls/ep99/master.m3u8", entry.finalUrl)
        val variants = FeHlsPure.parseMasterPlaylistVariantInfos(entry.text, entry.finalUrl)
        assertEquals(listOf(1080, 720, 480), variants.map { it.height })
        assertEquals("${srv.baseUrl}/hls/ep99/1080p.m3u8", variants[0].url)
        assertEquals("${srv.baseUrl}/hls/ep99/720p.m3u8", variants[1].url)
        assertEquals("${srv.baseUrl}/hls/ep99/480p.m3u8", variants[2].url)
    }

    // ===================== Deep-audit fixes: Prefetch IOException fails over to backup mirror instead of ABORTED_STALE =====================

    @Test
    fun `HydraxInterceptor background prefetch retries on backup mirror after primary IOException instead of aborting`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = (frag * 3).toLong()
        val seg0Data = ByteArray(frag) { ((it * 7 + 3) and 0xFF).toByte() }
        val seg1Data = ByteArray(frag) { ((it * 11 + 9) and 0xFF).toByte() }
        val md5Id = 7001
        val resId = 1080
        val seg0Tok = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/0", totalSize)
        val seg1Tok = HydraxCrypto.segmentToken("/mp4/$md5Id/$resId/$totalSize/${HydraxPure.FRAGMENT_SIZE}/1", totalSize)
        val backupSeg1Delivered = CountDownLatch(1)
        val backupSeg1Hits = AtomicInteger(0)

        // Primary serves seg0 cleanly, then abruptly closes socket (IOException!) on seg1 prefetch
        val primarySrv = startServer { ex ->
            val t = ex.path.removePrefix("/sora/$totalSize/")
            if (t == seg0Tok) {
                ex.sendHeaders(200, seg0Data.size.toLong())
                ex.body.write(seg0Data)
                ex.body.flush()
            } else {
                // Abrupt socket drop without headers -> OkHttp throws EOFException (IOException)!
                ex.close()
            }
        }
        // Backup serves seg1 cleanly
        val backupSrv = startServer { ex ->
            val t = ex.path.removePrefix("/sora/$totalSize/")
            if (t == seg1Tok) {
                backupSeg1Hits.incrementAndGet()
                ex.sendHeaders(200, seg1Data.size.toLong())
                ex.body.write(seg1Data)
                ex.body.flush()
                backupSeg1Delivered.countDown()
            } else {
                ex.sendHeaders(200, seg0Data.size.toLong())
                ex.body.write(seg0Data)
                ex.body.flush()
            }
        }

        HydraxInterceptor.registerDomainPool(
            primarySrv.baseUrl, md5Id, resId, totalSize,
            listOf(primarySrv.baseUrl, backupSrv.baseUrl)
        )
        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${primarySrv.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"

        // Read seg0 -> triggers background prefetch of seg1; primary drops TCP -> MUST fail over to backupSrv!
        HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-1023").build())
        ).use { resp ->
            assertEquals(206, resp.code)
            assertArrayEquals(seg0Data.copyOfRange(0, 1024), resp.body.bytes())
        }

        assertTrue("Background prefetch must fail over to backup mirror on primary IOException", backupSeg1Delivered.await(4, TimeUnit.SECONDS))
        assertTrue(backupSeg1Hits.get() >= 1)

        // Reading seg1 now hits warm RAM cache cleanly!
        val seg1Start = frag.toLong()
        HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=$seg1Start-${seg1Start + 2047}").build())
        ).use { resp ->
            assertEquals(206, resp.code)
            assertArrayEquals(seg1Data.copyOfRange(0, 2048), resp.body.bytes())
        }
    }

    // ===================== Deep-audit fixes: FE background prefetch retries after transient IOException =====================

    @Test
    fun `FeHlsEngine background prefetch retries on fresh socket after transient IOException instead of aborting`() {
        val (wrapped0, clean0) = makePngWrappedTs(tsPacketCount = 16, seed = 3)
        val (wrapped1, clean1) = makePngWrappedTs(tsPacketCount = 16, seed = 7)
        val seg1Attempts = AtomicInteger(0)
        val seg1Succeeded = CountDownLatch(1)

        val srv = startServer { ex ->
            when (ex.path) {
                "/cdn2.nonprofitimgs.asia/p_seg0.png" -> {
                    ex.sendHeaders(200, wrapped0.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped0)
                    ex.body.flush()
                }
                "/cdn2.nonprofitimgs.asia/p_seg1.png" -> {
                    if (seg1Attempts.incrementAndGet() == 1) {
                        // First prefetch attempt hits abrupt TCP drop (IOException)
                        ex.close()
                    } else {
                        ex.sendHeaders(200, wrapped1.size.toLong(), mapOf("Content-Type" to "image/png"))
                        ex.body.write(wrapped1)
                        ex.body.flush()
                        seg1Succeeded.countDown()
                    }
                }
                else -> ex.sendHeaders(404, 0)
            }
        }

        val playlistUrl = "${srv.baseUrl}/m3u8/prefetch_retry.m3u8"
        val playlistText = """
            #EXTM3U
            #EXT-X-VERSION:3
            #EXTINF:4.0,
            ${srv.baseUrl}/cdn2.nonprofitimgs.asia/p_seg0.png
            #EXTINF:4.0,
            ${srv.baseUrl}/cdn2.nonprofitimgs.asia/p_seg1.png
            #EXT-X-ENDLIST
        """.trimIndent()
        FeHlsEngine.registerMediaPlaylist(playlistUrl, playlistText, emptyMap(), warmFirstSegment = false)

        // Serving seg0 triggers background prefetch for seg1 -> attempt 1 drops -> MUST retry on attempt 2!
        FeHlsEngine.serveSegmentOrNull(
            Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/p_seg0.png").build()
        )!!.use {
            assertArrayEquals(clean0, it.body.bytes())
        }

        assertTrue("FE background prefetch must retry after transient IOException", seg1Succeeded.await(4, TimeUnit.SECONDS))
        assertTrue(seg1Attempts.get() >= 2)

        // Now seg1 serves straight from RAM cache without hitting network again!
        val beforeHits = seg1Attempts.get()
        FeHlsEngine.serveSegmentOrNull(
            Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/p_seg1.png").build()
        )!!.use {
            assertArrayEquals(clean1, it.body.bytes())
        }
        assertEquals("Prefetched seg1 must be served from RAM cache", beforeHits, seg1Attempts.get())
    }

    // ===================== Deep-audit fixes: Same-playlist warmUp seg0 cancelled on mid-episode resume seek =====================

    @Test
    fun `FeHlsEngine cancels stale same-playlist warmUp seg0 on mid-episode seek while protecting next-episode warmUp`() {
        val (wrapped, cleanTs) = makePngWrappedTs(tsPacketCount = 16, seed = 9)
        val seg0Started = CountDownLatch(1)
        val seg0Aborted = CountDownLatch(1)
        val releaseNextEp = CountDownLatch(1)
        val nextEpCompleted = CountDownLatch(1)

        val srv = startServer { ex ->
            when {
                ex.path == "/cdn2.nonprofitimgs.asia/ep1_seg0.png" -> {
                    seg0Started.countDown()
                    try {
                        // Slowly trickle headers/body until client cancels stale warm-up
                        ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                        ex.body.write(wrapped, 0, 16)
                        ex.body.flush()
                        for (i in 0 until 80) {
                            Thread.sleep(50)
                            ex.body.write(0)
                            ex.body.flush()
                        }
                    } catch (_: Exception) {
                        seg0Aborted.countDown()
                    }
                }
                ex.path == "/cdn2.nonprofitimgs.asia/ep2_seg0.png" -> {
                    releaseNextEp.await(3, TimeUnit.SECONDS)
                    ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped)
                    ex.body.flush()
                    nextEpCompleted.countDown()
                }
                else -> {
                    ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped)
                    ex.body.flush()
                }
            }
        }

        val ep1Url = "${srv.baseUrl}/m3u8/ep1.m3u8"
        val ep1Text = buildString {
            append("#EXTM3U\n#EXT-X-VERSION:3\n")
            for (i in 0..10) {
                append("#EXTINF:4.0,\n${srv.baseUrl}/cdn2.nonprofitimgs.asia/ep1_seg$i.png\n")
            }
            append("#EXT-X-ENDLIST\n")
        }
        val ep2Url = "${srv.baseUrl}/m3u8/ep2.m3u8"
        val ep2Text = "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\n${srv.baseUrl}/cdn2.nonprofitimgs.asia/ep2_seg0.png\n#EXT-X-ENDLIST\n"

        // Start ep1 warm-up (starts slow ep1_seg0 with isWarmUpPrefetch=true) and cross-ep ep2 warm-up
        FeHlsEngine.registerMediaPlaylist(ep1Url, ep1Text, emptyMap(), warmFirstSegment = true)
        assertTrue("Expected ep1_seg0 warm-up to start", seg0Started.await(3, TimeUnit.SECONDS))
        FeHlsEngine.registerMediaPlaylist(ep2Url, ep2Text, emptyMap(), warmFirstSegment = true)

        // User resumes ep1 at seg 8 -> MUST cancel stale same-playlist ep1_seg0 while keeping ep2_seg0 alive!
        FeHlsEngine.serveSegmentOrNull(
            Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/ep1_seg8.png").build()
        )!!.use {
            assertArrayEquals(cleanTs, it.body.bytes())
        }
        assertTrue("Stale same-playlist warmUp ep1_seg0 MUST be cancelled on resume seek", seg0Aborted.await(3, TimeUnit.SECONDS))

        // Cross-episode ep2_seg0 warm-up MUST still complete unharmed!
        releaseNextEp.countDown()
        assertTrue("Cross-episode warmUp ep2_seg0 must NOT be cancelled", nextEpCompleted.await(3, TimeUnit.SECONDS))
    }

    // ===================== Deep-audit fixes: Hydrax SegmentSource concurrent read + close never corrupts pool =====================

    @Test
    fun `HydraxInterceptor SegmentSource handles concurrent multi-threaded close cleanly without double detach`() {
        val frag = HydraxPure.FRAGMENT_SIZE.toInt()
        val totalSize = frag.toLong()
        val segData = ByteArray(frag) { ((it * 29 + 11) and 0xFF).toByte() }
        val md5Id = 7002
        val resId = 1080
        val srv = startServer { ex ->
            ex.sendHeaders(200, segData.size.toLong())
            ex.body.write(segData)
            ex.body.flush()
        }
        val relayUrl = "https://${HydraxExtractor.RELAY_HOST}/video.mp4?base=${srv.baseUrl}&md5=$md5Id&res=$resId&size=$totalSize"

        val resp = HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-65535").build())
        )
        val body = resp.body
        val src = body.source()
        // Read first 4 KiB then concurrently close from 6 threads
        val prefix = src.readByteArray(4096)
        assertArrayEquals(segData.copyOfRange(0, 4096), prefix)

        val go = CountDownLatch(1)
        val done = CountDownLatch(6)
        repeat(6) {
            Thread {
                go.await(2, TimeUnit.SECONDS)
                runCatching { resp.close() }
                done.countDown()
            }.start()
        }
        go.countDown()
        assertTrue(done.await(3, TimeUnit.SECONDS))

        // Subsequent full read must still return uncorrupted bytes
        HydraxInterceptor.intercept(
            fakeChain(Request.Builder().url(relayUrl).header("Range", "bytes=0-8191").build())
        ).use { r2 ->
            assertEquals(206, r2.code)
            assertArrayEquals(segData.copyOfRange(0, 8192), r2.body.bytes())
        }
    }

    // ===================== Adversarial review regressions =====================

    @Test
    fun `executeFeVideoInterceptor closes response and rethrows IOException on multi-chunk header TCP RST and handles 206 Content-Range plus BOM file playlist`() {
        // Case 1: Realistic 22610-byte PNG wrapper fails with TCP RST at byte 16384 (mid-header)
        val fullPngHeader = ByteArray(FeStreamHealth.EXPECTED_TS_OFFSET).apply {
            val magic = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)
            System.arraycopy(magic, 0, this, 0, magic.size)
        }
        val tsPayload = ByteArray(10 * 188) { idx ->
            if (idx % 188 == 0) 0x47.toByte() else ((idx * 17 + 3) and 0xFF).toByte()
        }
        val fullWrapped = ByteArray(fullPngHeader.size + tsPayload.size)
        System.arraycopy(fullPngHeader, 0, fullWrapped, 0, fullPngHeader.size)
        System.arraycopy(tsPayload, 0, fullWrapped, fullPngHeader.size, tsPayload.size)

        run {
            val bodyClosed = AtomicBoolean(false)
            val rstSource = object : Source {
                private var pos = 0
                override fun read(sink: Buffer, byteCount: Long): Long {
                    if (pos >= 16384) throw IOException("Simulated TCP RST at byte $pos")
                    val chunk = minOf(byteCount.toInt(), 4096, 16384 - pos)
                    sink.write(fullWrapped, pos, chunk)
                    pos += chunk
                    return chunk.toLong()
                }
                override fun timeout(): Timeout = Timeout.NONE
                override fun close() {
                    bodyClosed.set(true)
                }
            }
            val req = Request.Builder()
                .url("http://127.0.0.1:9/cdn2.nonprofitimgs.asia/mid_header_rst.png")
                .build()
            val chain = object : Interceptor.Chain {
                override fun request(): Request = req
                override fun proceed(request: Request): Response {
                    val body = object : ResponseBody() {
                        override fun contentType() = "image/png".toMediaTypeOrNull()
                        override fun contentLength() = fullWrapped.size.toLong()
                        override fun source() = rstSource.buffer()
                        override fun close() {
                            bodyClosed.set(true)
                            super.close()
                        }
                    }
                    return Response.Builder()
                        .request(request)
                        .protocol(Protocol.HTTP_1_1)
                        .code(200)
                        .message("OK")
                        .header("Content-Length", fullWrapped.size.toString())
                        .body(body)
                        .build()
                }
                override fun connection(): Connection? = null
                override fun call(): Call = throw UnsupportedOperationException()
                override fun connectTimeoutMillis(): Int = 5000
                override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
                override fun readTimeoutMillis(): Int = 5000
                override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
                override fun writeTimeoutMillis(): Int = 5000
                override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            }

            var thrown: IOException? = null
            try {
                executeFeVideoInterceptor(chain, "FeTest") { OkHttpClient() }
            } catch (e: IOException) {
                thrown = e
            }
            assertNotNull("Multi-chunk mid-header IOException MUST propagate", thrown)
            assertTrue("Response body MUST be closed on IOException cleanup", bodyClosed.get())
        }

        // Case 2: Pass-through 206 Partial Content updates Content-Range cleanly after stripping PNG wrapper
        run {
            val req = Request.Builder()
                .url("http://127.0.0.1:9/cdn2.nonprofitimgs.asia/passthrough_206.png")
                .header("Range", "bytes=0-")
                .build()
            val chain = object : Interceptor.Chain {
                override fun request(): Request = req
                override fun proceed(request: Request): Response =
                    Response.Builder()
                        .request(request)
                        .protocol(Protocol.HTTP_1_1)
                        .code(206)
                        .message("Partial Content")
                        .header("Content-Length", fullWrapped.size.toString())
                        .header("Content-Range", "bytes 0-${fullWrapped.size - 1}/${fullWrapped.size}")
                        .body(fullWrapped.toResponseBody("image/png".toMediaTypeOrNull()))
                        .build()
                override fun connection(): Connection? = null
                override fun call(): Call = throw UnsupportedOperationException()
                override fun connectTimeoutMillis(): Int = 5000
                override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
                override fun readTimeoutMillis(): Int = 5000
                override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
                override fun writeTimeoutMillis(): Int = 5000
                override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            }
            executeFeVideoInterceptor(chain, "FeTest") { OkHttpClient() }.use { resp ->
                assertEquals(206, resp.code)
                assertEquals("bytes 0-${tsPayload.size - 1}/${tsPayload.size}", resp.header("Content-Range"))
                assertArrayEquals(tsPayload, resp.body.bytes())
            }
        }

        // Case 3: Pass-through /file/ playlist with UTF-8 BOM + text/plain + Set-Cookie gets indexed & cached!
        run {
            val bomPlaylist = "\uFEFF#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nhttp://127.0.0.1:9/cdn2.nonprofitimgs.asia/bom_seg0.png\n#EXT-X-ENDLIST\n"
            val req = Request.Builder()
                .url("https://pl.vlogphim.net/file/bom_hash_77")
                .build()
            val chain = object : Interceptor.Chain {
                override fun request(): Request = req
                override fun proceed(request: Request): Response =
                    Response.Builder()
                        .request(request)
                        .protocol(Protocol.HTTP_1_1)
                        .code(200)
                        .message("OK")
                        .header("Content-Type", "text/plain")
                        .header("Set-Cookie", "bom_ck=ok42; Path=/")
                        .body(bomPlaylist.toResponseBody("text/plain".toMediaTypeOrNull()))
                        .build()
                override fun connection(): Connection? = null
                override fun call(): Call = throw UnsupportedOperationException()
                override fun connectTimeoutMillis(): Int = 5000
                override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
                override fun readTimeoutMillis(): Int = 5000
                override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
                override fun writeTimeoutMillis(): Int = 5000
                override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            }
            executeFeVideoInterceptor(chain, "FeTest") { OkHttpClient() }.use { resp ->
                assertEquals(200, resp.code)
                assertEquals(bomPlaylist, resp.body.source().readUtf8())
            }
            val cached = FeHlsEngine.getCachedPlaylistEntry("https://pl.vlogphim.net/file/bom_hash_77")
            assertNotNull("Pass-through /file/ playlist with UTF-8 BOM must be indexed & cached", cached)
            assertEquals("bom_ck=ok42", cached!!.mergedCookies)
        }
    }

    @Test
    fun `executeFeVideoInterceptor preserves Origin on pl_vlogphim when stripping mismatched authority`() {
        var seenAuthority: String? = "unset"
        var seenOrigin: String? = "unset"
        val req = Request.Builder()
            .url("https://pl.vlogphim.net/file/test123")
            .header("authority", "old.example.com")
            .header("Origin", "https://anime47.best")
            .build()
        val chain = object : Interceptor.Chain {
            override fun request(): Request = req
            override fun proceed(request: Request): Response {
                seenAuthority = request.header("authority")
                seenOrigin = request.header("Origin")
                return Response.Builder()
                    .request(request)
                    .protocol(Protocol.HTTP_1_1)
                    .code(200)
                    .message("OK")
                    .body("ok".toResponseBody("text/plain".toMediaTypeOrNull()))
                    .build()
            }
            override fun connection(): Connection? = null
            override fun call(): Call = throw UnsupportedOperationException()
            override fun connectTimeoutMillis(): Int = 5000
            override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            override fun readTimeoutMillis(): Int = 5000
            override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            override fun writeTimeoutMillis(): Int = 5000
            override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
        }
        executeFeVideoInterceptor(chain, "FeTest") { OkHttpClient() }.use {
            assertEquals(200, it.code)
        }
        assertNull("Mismatched authority header must be stripped", seenAuthority)
        assertEquals("Origin header on pl.vlogphim.net MUST be preserved", "https://anime47.best", seenOrigin)
    }

    @Test
    fun `FeHlsEngine warmUpFromPlaylist preserves mergedCookies and upgrades inflight warmSegments=false to true`() {
        val (wrapped0, clean0) = makePngWrappedTs(tsPacketCount = 12, seed = 17)
        val masterLatch = CountDownLatch(1)
        val seg0Fetched = CountDownLatch(1)
        val variantBody = """
            #EXTM3U
            #EXT-X-VERSION:3
            #EXTINF:4.0,
            __BASE__/cdn2.nonprofitimgs.asia/upgrade_seg0.png
            #EXT-X-ENDLIST
        """.trimIndent()
        val masterBody = """
            #EXTM3U
            #EXT-X-STREAM-INF:BANDWIDTH=3000000,RESOLUTION=1920x1080
            /m3u8/upgrade/1080.m3u8
        """.trimIndent().toByteArray(Charsets.UTF_8)

        lateinit var srv: MiniHttpServer
        srv = startServer { ex ->
            when (ex.path) {
                "/file/cookie_master" -> {
                    ex.sendHeaders(
                        200,
                        masterBody.size.toLong(),
                        mapOf(
                            "Content-Type" to "application/vnd.apple.mpegurl",
                            "Set-Cookie" to "cf_clearance=fresh_tok_99; Path=/"
                        )
                    )
                    ex.body.write(masterBody)
                    ex.body.flush()
                }
                "/file/upgrade_master" -> {
                    masterLatch.await(3, TimeUnit.SECONDS)
                    ex.sendHeaders(200, masterBody.size.toLong(), mapOf("Content-Type" to "application/vnd.apple.mpegurl"))
                    ex.body.write(masterBody)
                    ex.body.flush()
                }
                "/m3u8/upgrade/1080.m3u8" -> {
                    val vBytes = variantBody.replace("__BASE__", srv.baseUrl).toByteArray(Charsets.UTF_8)
                    ex.sendHeaders(200, vBytes.size.toLong(), mapOf("Content-Type" to "application/vnd.apple.mpegurl"))
                    ex.body.write(vBytes)
                    ex.body.flush()
                }
                "/cdn2.nonprofitimgs.asia/upgrade_seg0.png" -> {
                    ex.sendHeaders(200, wrapped0.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped0)
                    ex.body.flush()
                    seg0Fetched.countDown()
                }
                else -> ex.sendHeaders(404, 0)
            }
        }

        // Part 1: fetchPlaylistSync captures mergedCookies; warmUpFromPlaylist MUST NOT wipe it!
        val cookieUrl = "${srv.baseUrl}/file/cookie_master"
        val fetched = FeHlsEngine.fetchPlaylistSync(cookieUrl, emptyMap())!!
        assertEquals("cf_clearance=fresh_tok_99", fetched.mergedCookies)
        FeHlsEngine.warmUpFromPlaylist(cookieUrl, fetched.text, mapOf("Cookie" to fetched.mergedCookies!!), warmSegments = false, finalUrl = fetched.finalUrl)
        val afterWarm = FeHlsEngine.getCachedPlaylistEntry(cookieUrl)!!
        assertEquals("warmUpFromPlaylist must NOT wipe mergedCookies from playlistCache", "cf_clearance=fresh_tok_99", afterWarm.mergedCookies)

        // Part 2: warmUpUrlAsync(warmSegments=false) starts inflight fetch; before it finishes,
        // HY fails and warmUpUrlAsync(warmSegments=true) arrives -> MUST upgrade inflight & warm seg0!
        val upgradeUrl = "${srv.baseUrl}/file/upgrade_master"
        FeHlsEngine.warmUpUrlAsync(upgradeUrl, emptyMap(), warmSegments = false)
        Thread.sleep(60)
        FeHlsEngine.warmUpUrlAsync(upgradeUrl, emptyMap(), warmSegments = true)
        masterLatch.countDown()

        assertTrue("Upgraded warmUpUrlAsync(warmSegments=true) must warm seg0 once inflight master finishes", seg0Fetched.await(4, TimeUnit.SECONDS))
        FeHlsEngine.serveSegmentOrNull(
            Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/upgrade_seg0.png").build()
        )!!.use {
            assertArrayEquals(clean0, it.body.bytes())
        }
    }

    @Test
    fun `FeHlsEngine getCachedPlaylistResponse warms seg0 immediately after switching from HY within 25s`() {
        val (wrapped0, clean0) = makePngWrappedTs(tsPacketCount = 12, seed = 23)
        val seg0Warmed = CountDownLatch(1)

        lateinit var srv: MiniHttpServer
        srv = startServer { ex ->
            when (ex.path) {
                "/cdn2.nonprofitimgs.asia/switch_seg0.png" -> {
                    ex.sendHeaders(200, wrapped0.size.toLong(), mapOf("Content-Type" to "image/png"))
                    ex.body.write(wrapped0)
                    ex.body.flush()
                    seg0Warmed.countDown()
                }
                else -> ex.sendHeaders(404, 0)
            }
        }

        // Simulate HY actively streaming 1 second ago while FE variant playlist was pre-cached with warmSegments=false
        HydraxInterceptor.lastActiveAtMs = System.currentTimeMillis()
        FeHlsEngine.lastActiveAtMs = 0L
        val variantUrl = "${srv.baseUrl}/m3u8/switch/720.m3u8"
        val variantText = "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\n${srv.baseUrl}/cdn2.nonprofitimgs.asia/switch_seg0.png\n#EXT-X-ENDLIST\n"
        FeHlsEngine.warmUpFromPlaylist(variantUrl, variantText, emptyMap(), warmSegments = false)
        assertFalse("Seg0 must stay cold while HY is preferred and warmSegments=false", seg0Warmed.await(150, TimeUnit.MILLISECONDS))

        // User manually switches to FE 720p -> ExoPlayer fetches cached variant playlist -> seg0 MUST warm immediately!
        val resp = FeHlsEngine.getCachedPlaylistResponse(Request.Builder().url(variantUrl).build())
        assertNotNull(resp)
        resp!!.use { assertEquals(200, it.code) }
        assertTrue("Switching to FE cached playlist must immediately warm seg0 despite recent HY activity", seg0Warmed.await(4, TimeUnit.SECONDS))

        FeHlsEngine.serveSegmentOrNull(
            Request.Builder().url("${srv.baseUrl}/cdn2.nonprofitimgs.asia/switch_seg0.png").build()
        )!!.use {
            assertArrayEquals(clean0, it.body.bytes())
        }
    }

    @Test
    fun `FeHlsEngine fetchPlaylistSync caps chunked oversized responses at 512 KiB without buffering entire stream`() {
        val srv = startServer { ex ->
            val sb = StringBuilder()
            sb.append("HTTP/1.1 200 OK\r\n")
            sb.append("Transfer-Encoding: chunked\r\n")
            sb.append("Content-Type: application/vnd.apple.mpegurl\r\n")
            sb.append("Connection: close\r\n\r\n")
            ex.body.write(sb.toString().toByteArray(Charsets.ISO_8859_1))
            val chunk = ByteArray(64 * 1024) { 'A'.code.toByte() }
            val chunkHdr = "${chunk.size.toString(16)}\r\n".toByteArray(Charsets.ISO_8859_1)
            val crlf = "\r\n".toByteArray(Charsets.ISO_8859_1)
            try {
                // Stream 2 MiB chunked (> 512 KiB cap)
                repeat(32) {
                    ex.body.write(chunkHdr)
                    ex.body.write(chunk)
                    ex.body.write(crlf)
                    ex.body.flush()
                }
                ex.body.write("0\r\n\r\n".toByteArray(Charsets.ISO_8859_1))
                ex.body.flush()
            } catch (_: Exception) {
                // Expected when client closes early after hitting 512 KiB cap
            }
        }

        val entry = FeHlsEngine.fetchPlaylistSync("${srv.baseUrl}/file/giant_chunked", emptyMap())
        assertNull("Chunked response exceeding 512 KiB cap MUST return null safely", entry)
    }

    @Test
    fun `executeFeVideoInterceptor fallback strips stale Content-Encoding and slices Range cleanly`() {
        val (wrapped, cleanTs) = makePngWrappedTs(tsPacketCount = 10, seed = 31)
        val garbage = ByteArray(1024) { 0x55 }
        val hits = AtomicInteger(0)
        // Request #1 goes to FeHlsEngine.serveSegmentOrNull -> receives garbage -> PASS_THROUGH;
        // fallback OkHttpClient hits request #2 -> receives valid PNG-wrapped MPEG-TS!
        val srv2 = startServer { ex ->
            if (hits.incrementAndGet() == 1) {
                ex.sendHeaders(200, garbage.size.toLong(), mapOf("Content-Type" to "image/png"))
                ex.body.write(garbage)
                ex.body.flush()
            } else {
                ex.sendHeaders(200, wrapped.size.toLong(), mapOf("Content-Type" to "image/png"))
                ex.body.write(wrapped)
                ex.body.flush()
            }
        }
        val segUrl2 = "${srv2.baseUrl}/cdn2.nonprofitimgs.asia/fallback_range2.png"
        val req2 = Request.Builder().url(segUrl2).header("Range", "bytes=188-563").build()
        val chain2 = object : Interceptor.Chain {
            override fun request(): Request = req2
            override fun proceed(request: Request): Response =
                Response.Builder()
                    .request(request)
                    .protocol(Protocol.HTTP_1_1)
                    .code(200)
                    .message("OK")
                    .header("Content-Encoding", "gzip")
                    .header("Content-Length", garbage.size.toString())
                    .body(garbage.toResponseBody("image/png".toMediaTypeOrNull()))
                    .build()
            override fun connection(): Connection? = null
            override fun call(): Call = throw UnsupportedOperationException()
            override fun connectTimeoutMillis(): Int = 5000
            override fun withConnectTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            override fun readTimeoutMillis(): Int = 5000
            override fun withReadTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
            override fun writeTimeoutMillis(): Int = 5000
            override fun withWriteTimeout(timeout: Int, unit: TimeUnit): Interceptor.Chain = this
        }

        executeFeVideoInterceptor(chain2, "FeTest") { OkHttpClient() }.use { resp ->
            assertEquals(206, resp.code)
            assertNull("Stale Content-Encoding header must be stripped on fallback", resp.header("Content-Encoding"))
            assertEquals("bytes 188-563/${cleanTs.size}", resp.header("Content-Range"))
            assertArrayEquals(cleanTs.copyOfRange(188, 564), resp.body.bytes())
        }
    }
}
