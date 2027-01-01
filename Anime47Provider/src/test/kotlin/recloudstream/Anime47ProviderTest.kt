package recloudstream

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * Pure JVM unit tests for Anime47Provider's Android-free helper logic.
 * Runs via `./gradlew :Anime47Provider:testDebugUnitTest` without Robolectric.
 */
class Anime47ProviderTest {

    private fun buildValidTsAt(offset: Int, packetCount: Int = 3, totalSize: Int = offset + 188 * packetCount): ByteArray {
        val data = ByteArray(totalSize) { 0x00 }
        for (p in 0 until packetCount) {
            val pos = offset + p * 188
            if (pos < totalSize) data[pos] = 0x47
        }
        return data
    }

    @Test
    fun `offset 0 khi TS bat dau ngay tu dau, khong co vo boc`() {
        val data = buildValidTsAt(offset = 0)
        assertEquals(0, findMpegTsOffset(data))
    }

    @Test
    fun `tim dung offset 22610 - gia tri thuc te da quan sat tren CDN nonprofit-asia`() {
        val data = buildValidTsAt(offset = 22610, totalSize = 22610 + 188 * 5)
        assertEquals(22610, findMpegTsOffset(data))
    }

    @Test
    fun `tra ve -1 khi khong co byte dong bo 0x47 lien tiep 3 lan`() {
        val data = ByteArray(65536) { 0x00 }
        assertEquals(-1, findMpegTsOffset(data))
    }

    @Test
    fun `tra ve -1 khi co byte 0x47 don le nhung khong lap lai dung 188 byte`() {
        val data = ByteArray(1000) { 0x00 }
        data[100] = 0x47
        data[150] = 0x47
        assertEquals(-1, findMpegTsOffset(data))
    }

    @Test
    fun `du lieu qua ngan hon 3 goi TS luon tra ve -1`() {
        val data = ByteArray(188 * 3 - 1) { 0x47 }
        assertEquals(-1, findMpegTsOffset(data))
    }

    @Test
    fun `khong bi off-by-one o vi tri cuoi cung con du cho 3 goi`() {
        val minLen = 188 * 3
        val data = buildValidTsAt(offset = 0, totalSize = minLen)
        assertEquals(0, findMpegTsOffset(data))
    }

    @Test
    fun `khong bi off-by-one khi offset hop le duy nhat nam o cuoi buffer`() {
        val offset = 50
        val data = buildValidTsAt(offset = offset, totalSize = offset + 188 * 3)
        assertEquals(offset, findMpegTsOffset(data))
    }

    @Test
    fun `chon offset dau tien tim thay neu co nhieu vi tri hop le`() {
        val data = ByteArray(188 * 6) { 0x00 }
        for (p in 0 until 6) data[p * 188] = 0x47
        assertEquals(0, findMpegTsOffset(data))
    }

    @Test
    fun `EXPECTED_TS_OFFSET hang so khop voi gia tri da quan sat thuc te`() {
        assertEquals(22610, Anime47Provider.EXPECTED_TS_OFFSET)
    }

    @Test
    fun `khong bao offset dung neu chi 1 goi dau tien co 0x47 con 2 goi sau bi hong`() {
        val data = ByteArray(188 * 5) { 0x00 }
        data[10] = 0x47
        data[10 + 188] = 0x00
        assertEquals(-1, findMpegTsOffset(data))
    }

    @Test
    fun `firstIntOrNull parses episode strings accurately including fractions`() {
        assertEquals(12, firstIntOrNull("12/24"))
        assertEquals(5, firstIntOrNull("Tập 5"))
        assertEquals(100, firstIntOrNull("100"))
        assertEquals(1, firstIntOrNull("EP 01 HD"))
        assertNull(firstIntOrNull(""))
        assertNull(firstIntOrNull("Full"))
        assertNull(firstIntOrNull(null))
    }

    @Test
    fun `hasValidTsSyncAt validates O(1) sync bytes accurately with bounds checks`() {
        val data = buildValidTsAt(offset = 22610, totalSize = 22610 + 188 * 3)
        assertTrue(hasValidTsSyncAt(data, data.size, 22610))
        assertTrue(hasValidTsSyncAt(data, 22610 + 188 * 2 + 1, 22610))
        assertFalse(hasValidTsSyncAt(data, 22610 + 188 * 2, 22610))
        assertFalse(hasValidTsSyncAt(data, data.size, 22609))
        assertFalse(hasValidTsSyncAt(data, data.size, -1))
        assertFalse(hasValidTsSyncAt(data, 100, 0))
    }

    @Test
    fun `isTransientHttpCode identifies retryable CDN edge errors only`() {
        assertTrue(isTransientHttpCode(429))
        assertTrue(isTransientHttpCode(502))
        assertTrue(isTransientHttpCode(503))
        assertTrue(isTransientHttpCode(504))

        assertFalse(isTransientHttpCode(200))
        assertFalse(isTransientHttpCode(206))
        assertFalse(isTransientHttpCode(400))
        assertFalse(isTransientHttpCode(403))
        assertFalse(isTransientHttpCode(404))
        assertFalse(isTransientHttpCode(416))
        assertFalse(isTransientHttpCode(500))
    }

    @Test
    fun `parseEpisodeIds and parseFirstEpisodeId handle single, array, whitespace, and invalid inputs`() {
        assertEquals(listOf(42), parseEpisodeIds("42"))
        assertEquals(listOf(42), parseEpisodeIds(" 42 "))
        assertEquals(listOf(10, 20, 30), parseEpisodeIds("[10,20,30]"))
        assertEquals(listOf(10, 20), parseEpisodeIds("[ 10 , 20 ]"))
        assertEquals(emptyList<Int>(), parseEpisodeIds("[]"))
        assertNull(parseEpisodeIds(""))
        assertNull(parseEpisodeIds("[10,abc]"))
        assertNull(parseEpisodeIds("[10"))

        assertEquals(42, parseFirstEpisodeId("42"))
        assertEquals(10, parseFirstEpisodeId("[10,20,30]"))
        assertEquals(10, parseFirstEpisodeId("[ 10, 20 ]"))
        assertNull(parseFirstEpisodeId("[]"))
        assertNull(parseFirstEpisodeId(""))
        assertNull(parseFirstEpisodeId("[abc]"))
        assertNull(parseFirstEpisodeId("[123abc]"))
    }

    @Test
    fun `resolveEpisodeCount suppresses Sub 0 and avoids false fallback when current_episode is 0`() {
        assertEquals(12, resolveEpisodeCount("12", "24"))
        assertEquals(1, resolveEpisodeCount("1", "00"))
        assertEquals(5, resolveEpisodeCount("Tập 5", null))
        assertEquals(13, resolveEpisodeCount(null, "13"))
        assertEquals(24, resolveEpisodeCount("", "24"))
        // Explicit 0 uploaded episodes must NOT render "Sub 0" or falsely show totalEpisodes.
        assertNull(resolveEpisodeCount("0", "13"))
        assertNull(resolveEpisodeCount("00", "1"))
        assertNull(resolveEpisodeCount(null, "00"))
        assertNull(resolveEpisodeCount("", "0"))
        assertNull(resolveEpisodeCount(null, null))
    }

    @Test
    fun `parseYear extracts release year from year field or ISO aired_from fallback`() {
        assertEquals(2026, parseYear("2026", null))
        assertEquals(2026, parseYear(null, "2026-10-10T17:00:00.000000Z"))
        assertEquals(1987, parseYear("", "1987-03-13T17:00:00.000000Z"))
        assertEquals(2025, parseYear(" 2025 ", "2024-01-01"))
        assertNull(parseYear("999", null))
        assertNull(parseYear("invalid", "unknown"))
        assertNull(parseYear(null, null))
    }

    @Test
    fun `parseStreamQuality maps numeric and text labels accurately`() {
        assertEquals(1080, parseStreamQuality("1080p"))
        assertEquals(720, parseStreamQuality("720p HD"))
        assertEquals(480, parseStreamQuality("480p"))
        assertEquals(2160, parseStreamQuality("4K"))
        assertEquals(1080, parseStreamQuality("FHD"))
        assertEquals(720, parseStreamQuality("HD"))
        assertEquals(480, parseStreamQuality("SD"))
        assertNull(parseStreamQuality(null))
        assertNull(parseStreamQuality(""))
    }

    @Test
    fun `normalizeShowStatus maps Ongoing and Completed while leaving Upcoming null`() {
        assertEquals("ongoing", normalizeShowStatus("Ongoing"))
        assertEquals("ongoing", normalizeShowStatus("Currently Airing"))
        assertEquals("completed", normalizeShowStatus("Completed"))
        assertEquals("completed", normalizeShowStatus("Finished Airing"))
        assertNull(normalizeShowStatus("Upcoming"))
        assertNull(normalizeShowStatus(null))
    }

    @Test
    fun `shouldPreloadNextEpisode triggers at 85 percent for real episodes and ignores short clips`() {
        // 24-minute episode (1,440,000 ms): 85% = 1,224,000 ms
        assertFalse(shouldPreloadNextEpisode(positionMs = 0L, durationMs = 1_440_000L))
        assertFalse(shouldPreloadNextEpisode(positionMs = 1_223_999L, durationMs = 1_440_000L))
        assertTrue(shouldPreloadNextEpisode(positionMs = 1_224_000L, durationMs = 1_440_000L))
        assertTrue(shouldPreloadNextEpisode(positionMs = 1_380_000L, durationMs = 1_440_000L))

        // Minimum valid 60s episode
        assertFalse(shouldPreloadNextEpisode(positionMs = 50_999L, durationMs = 60_000L))
        assertTrue(shouldPreloadNextEpisode(positionMs = 51_000L, durationMs = 60_000L))

        // Short clips (<60s) or invalid durations must not trigger preload
        assertFalse(shouldPreloadNextEpisode(positionMs = 55_000L, durationMs = 59_999L))
        assertFalse(shouldPreloadNextEpisode(positionMs = 10_000L, durationMs = 0L))
        assertFalse(shouldPreloadNextEpisode(positionMs = -5_000L, durationMs = 1_440_000L))
    }

    @Test
    fun `computeTokenExpiryMs and shouldProactivelyRefreshToken handle fresh, near-expiry, expired, and unknown TTLs`() {
        val now = 1_000_000L
        assertEquals(0L, computeTokenExpiryMs(now, null))
        assertEquals(0L, computeTokenExpiryMs(now, 0L))
        assertEquals(0L, computeTokenExpiryMs(now, -30L))
        assertEquals(now + 900_000L, computeTokenExpiryMs(now, 900L))

        val expiresAt = now + 900_000L
        // Unknown expiry (0L) never triggers proactive refresh
        assertFalse(shouldProactivelyRefreshToken(now, 0L))
        // Fresh token (> 90s remaining) does not refresh yet
        assertFalse(shouldProactivelyRefreshToken(expiresAt - 90_001L, expiresAt))
        // At exact 90s lead threshold -> triggers background proactive refresh
        assertTrue(shouldProactivelyRefreshToken(expiresAt - 90_000L, expiresAt))
        // Already expired -> triggers refresh
        assertTrue(shouldProactivelyRefreshToken(expiresAt + 1_000L, expiresAt))
    }

    @Test
    fun `shouldRefreshNextEpisodeSegment triggers at 94 percent for real episodes and ignores short clips`() {
        // 24-minute episode (1,440,000 ms): 94% = 1,353,600 ms
        assertFalse(shouldRefreshNextEpisodeSegment(positionMs = 1_353_599L, durationMs = 1_440_000L))
        assertTrue(shouldRefreshNextEpisodeSegment(positionMs = 1_353_600L, durationMs = 1_440_000L))
        assertTrue(shouldRefreshNextEpisodeSegment(positionMs = 1_400_000L, durationMs = 1_440_000L))

        // Short clips (< 60s) or invalid inputs must never trigger
        assertFalse(shouldRefreshNextEpisodeSegment(positionMs = 58_000L, durationMs = 59_999L))
        assertFalse(shouldRefreshNextEpisodeSegment(positionMs = 0L, durationMs = 1_440_000L))
        assertFalse(shouldRefreshNextEpisodeSegment(positionMs = 10_000L, durationMs = 0L))
    }

    @Test
    fun `extractHostFast matches URI host across standard, port, userinfo, ipv6, and invalid URLs`() {
        assertEquals("cdn2.nonprofitimgs.asia", extractHostFast("https://cdn2.nonprofitimgs.asia/img/seg0.png?a=1"))
        assertEquals("127.0.0.1", extractHostFast("http://127.0.0.1:8080/m3u8/test"))
        assertEquals("abysscdn.com", extractHostFast("https://abysscdn.com?v=abc"))
        assertEquals("abysscdn.com", extractHostFast("https://abysscdn.com#frag"))
        assertEquals("example.com", extractHostFast("https://user:pass@example.com:8443/path"))
        assertEquals("[::1]", extractHostFast("http://[::1]:8080/path"))
        assertNull(extractHostFast(""))
        assertNull(extractHostFast("https:///no-host"))
    }
}
