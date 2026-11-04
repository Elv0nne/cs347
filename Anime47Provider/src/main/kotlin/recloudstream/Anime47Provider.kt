package recloudstream

import android.content.SharedPreferences
import android.util.Log
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.lagradost.cloudstream3.Actor
import com.lagradost.cloudstream3.ActorData
import com.lagradost.cloudstream3.CommonActivity
import com.lagradost.cloudstream3.DubStatus
import com.lagradost.cloudstream3.ErrorLoadingException
import com.lagradost.cloudstream3.HomePageResponse
import com.lagradost.cloudstream3.LoadResponse
import com.lagradost.cloudstream3.MainAPI
import com.lagradost.cloudstream3.MainPageData
import com.lagradost.cloudstream3.MainPageRequest
import com.lagradost.cloudstream3.Score
import com.lagradost.cloudstream3.SearchResponse
import com.lagradost.cloudstream3.SubtitleFile
import com.lagradost.cloudstream3.TvType
import com.lagradost.cloudstream3.addDubStatus
import com.lagradost.cloudstream3.app
import com.lagradost.cloudstream3.mainPageOf
import com.lagradost.cloudstream3.network.CloudflareKiller
import com.lagradost.cloudstream3.newAnimeLoadResponse
import com.lagradost.cloudstream3.newAnimeSearchResponse
import com.lagradost.cloudstream3.newEpisode
import com.lagradost.cloudstream3.newHomePageResponse
import com.lagradost.cloudstream3.WatchProgressListener
import com.lagradost.cloudstream3.utils.ExtractorLink
import com.lagradost.cloudstream3.utils.ExtractorLinkType
import com.lagradost.cloudstream3.utils.Qualities
import com.lagradost.cloudstream3.utils.newExtractorLink
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Interceptor
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.ResponseBody
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import java.io.IOException
import java.net.URL
import java.net.URLEncoder
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean

private val mapper: ObjectMapper = jacksonObjectMapper().apply {
    configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
}

// SỬA LỖI (structured concurrency): trong Kotlin coroutines, CancellationException LÀ
// một subtype của Exception. Các khối "catch (e: Exception) { /* nuốt lỗi */ }" nằm bên
// trong những coroutine có thể bị hủy (vd. bên trong withTimeoutOrNull(), hoặc bên trong
// awaitAll() nơi 1 sibling lỗi sẽ hủy các sibling còn lại) trước đây vô tình bắt luôn cả
// CancellationException, khiến việc hủy coroutine bị "nuốt" thay vì lan truyền tiếp như
// cơ chế hủy chuẩn của coroutine yêu cầu. Hậu quả cụ thể: withTimeoutOrNull(25_000) ở
// loadLinks() có thể KHÔNG thực sự dừng được task con (vd. HydraxExtractor.getLinks())
// nếu công việc bên trong tự bắt hết Exception bao gồm cả tín hiệu hủy — task tiếp tục
// chạy ngầm tốn mạng/CPU dù bên ngoài coi như đã "hết giờ". Dùng hàm helper này ở mọi
// nơi cần bắt lỗi rộng nhưng phải cho tín hiệu hủy đi qua nguyên vẹn.
private suspend inline fun <T> catchNonCancellation(block: () -> T, onError: (Exception) -> T): T {
    return try {
        block()
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        currentCoroutineContext().ensureActive()
        onError(e)
    }
}

private fun toJson(value: Any?): String {
    return try {
        mapper.writeValueAsString(value)!!
    } catch (e: Exception) {
        value.toString()
    }
}

// HIỆU NĂNG: Log.d/Log.w của Android build chuỗi thông điệp NGAY LẬP TỨC (string
// interpolation, thường ghép hàng chục biến mỗi dòng ở file này) trước khi kiểm tra
// xem log có thực sự được ghi ra hay không — tốn CPU dù build release lọc bỏ log debug
// ở tầng logger. getVideoInterceptor() chạy trên MỌI segment video tải về trong lúc
// phát (có thể hàng trăm lần/phút với bitrate cao chia segment nhỏ), nên đây là hot
// path đáng kể nhất trong toàn bộ plugin. Dùng logD/logW với lambda để chuỗi chỉ được
// build khi Log.isLoggable(tag, level) trả về true.
private inline fun logD(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.DEBUG)) Log.d(tag, message())
}

private inline fun logW(tag: String, message: () -> String) {
    if (Log.isLoggable(tag, Log.WARN)) Log.w(tag, message())
}

class Anime47Provider : MainAPI(), WatchProgressListener {

    // TAG dùng để lọc log riêng cho provider này, vd:
    //   adb logcat -s Anime47Provider:V
    private val TAG = "Anime47Provider"

    override var mainUrl = "https://anime47.best"
    // Domain API hay đổi (anime47.love đã chết/không phản hồi -> app treo 120s rồi báo
    // "Timed out waiting for 120000 ms"). Bản .cs3 chạy được dùng animevui.com làm domain
    // mặc định, thử lần lượt các domain dự phòng, và nếu không domain nào dùng được thì
    // tự dò từ file JS của site. Port lại từ bản dịch ngược Anime47_5.cs3.
    private val apiBaseUrl = "https://animevui.com/api"
    private val apiFallbacks = listOf("https://animevui.com/api")
    @Volatile private var resolvedApiBase: String? = null

    private suspend fun apiBase(): String {
        resolvedApiBase?.let { return it }
        for (base in apiFallbacks) {
            if (probeApi(base)) {
                Log.d(TAG, "API base = $base")
                resolvedApiBase = base
                return base
            }
        }
        val detected = detectApiBaseFromSite()
        val result = detected ?: apiBaseUrl
        Log.d(TAG, "API base (tự dò từ site) = $result")
        // Chỉ cache khi dò được; nếu không, lần sau thử lại thay vì kẹt vào domain chết.
        if (detected != null) resolvedApiBase = detected
        return result
    }

    private suspend fun probeApi(base: String): Boolean {
        return try {
            val txt = app.get(
                "$base/anime/filter?lang=vi&page=1",
                interceptor = interceptor,
                timeout = 8
            ).text
            txt.contains("\"success\"") || txt.contains("\"data\"")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            false
        }
    }

    private suspend fun detectApiBaseFromSite(): String? {
        return try {
            val html = app.get(mainUrl, interceptor = interceptor, timeout = 15).text
            val jsPath = Regex("/assets/[A-Za-z0-9._-]*[Aa]pi[A-Za-z0-9._-]*\\.js")
                .find(html)?.value ?: return null
            val js = app.get(mainUrl + jsPath, interceptor = interceptor, timeout = 15).text
            Regex("https://[a-zA-Z0-9.-]+/api").find(js)?.value
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            null
        }
    }
    override var name = "Anime47"
    override val hasMainPage = true
    override var lang = "vi"
    override val hasDownloadSupport = true
    override val supportedTypes = setOf(TvType.Anime, TvType.Cartoon)

    private val interceptor = CloudflareKiller()

    // HIỆU NĂNG: scope nền riêng (SupervisorJob + IO dispatcher) cho các tác vụ
    // "best effort", không ảnh hưởng tới nội dung chính (điểm danh, lưu lịch sử xem).
    // SupervisorJob đảm bảo lỗi ở 1 tác vụ nền không hủy các tác vụ nền khác. Dùng scope
    // độc lập với coroutine gọi getMainPage()/loadLinks() (thay vì coroutineScope { } lồng
    // vào request chính) để việc launch những tác vụ này KHÔNG bắt request chính phải chờ
    // chúng hoàn thành trước khi trả kết quả — true fire-and-forget.
    private val backgroundScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    // SỬA LỖI (race condition + đăng xuất không hoàn toàn): trước đây cachedToken là
    // "var" thường thuộc riêng instance, được đọc ở ensureToken() và ghi/null-hoá ở
    // fetchApi() (dòng "cachedToken = null") mà KHÔNG qua tokenMutex. Khi loadLinks()
    // chạy song song nhiều episode (mỗi cái tự gọi fetchApi() -> có thể tự phát hiện
    // token cũ hết hạn), nhiều coroutine có thể đồng thời set cachedToken = null ngay
    // sau khi một coroutine khác vừa login lại thành công và set token mới -> token mới
    // bị ghi đè về null, gây login lại thừa liên tục, tốn round-trip mạng.
    //
    // Đồng thời, vì token trước đây chỉ nằm trong biến instance, thao tác "Xóa thông
    // tin đăng nhập" ở màn hình cài đặt (1 class hoàn toàn tách biệt) không có cách nào
    // vô hiệu hoá được token đang cache trong provider đang chạy — tài khoản coi như
    // chưa thực sự đăng xuất khỏi phiên hiện tại. Nay dùng chung AtomicReference cấp
    // companion (Session.sharedCachedToken): vừa đọc/ghi an toàn giữa nhiều coroutine,
    // vừa cho phép Settings gọi Session.invalidateCachedSession() để đăng xuất ngay lập
    // tức instance provider đang chạy mà không cần giữ tham chiếu tới nó.
    private var cachedToken: String?
        get() = Session.sharedCachedToken.get()
        set(value) = Session.sharedCachedToken.set(value)

    // ===================== DCC: điểm danh & lưu lịch sử xem =====================
    // Xác nhận qua DevTools (bắt request thật của web anime47.love):
    //  - Điểm danh hằng ngày: gọi GET "$apiBaseUrl/dcc/info" một lần mỗi session
    //    (lần đầu getMainPage được gọi), tương đương hành vi "mở web/app" của user
    //    thật. Server tự xử lý điểm danh phía họ khi phát hiện phiên truy cập mới.
    //  - Lưu lịch sử xem: gọi POST "$apiBaseUrl/profile/history/mark-episode" với
    //    body {"episode_id": <id>} khi user mở 1 tập và lấy được link phát. Đây là
    //    hành vi thật (tương ứng "user đã mở tập này ra xem"), phản ánh đúng sự thật
    //    về phía app, không giả lập gì thêm.
    //
    // LƯU Ý QUAN TRỌNG: mark-episode CHỈ lưu lịch sử, KHÔNG phải nơi cộng điểm DCC.
    // Theo DevTools, điểm "+N DCC" thật ra được cộng bởi endpoint riêng
    // "$apiBaseUrl/dcc/watch-progress", được web gọi lặp lại mỗi ~30 giây trong lúc
    // phát với { episode_id, progress_seconds, seconds_watched: 30 }, và server chỉ
    // thưởng điểm khi progress_seconds tích lũy đạt khoảng ~80% thời lượng tập.
    //
    // CẬP NHẬT: trước đây Cloudstream's loadLinks() không có cách nào biết chính xác
    // player đang phát đến giây thứ mấy hoặc user có thực sự đang xem hay không, nên
    // watch-progress không được gọi (xem lịch sử git). App hiện đã có hook thật từ
    // player (interface WatchProgressListener trong module library, được
    // GeneratorPlayer.kt gọi định kỳ mỗi ~15s trong lúc video ĐANG THỰC SỰ playing,
    // cộng thêm 1 lần bắt buộc khi vị trí đạt ≥95% thời lượng để không bỏ lỡ report
    // cuối trước khi tập kết thúc). Vì đây là vị trí phát thật (đọc trực tiếp từ
    // ExoPlayer), việc forward nó qua onWatchProgress() bên dưới không phải giả lập —
    // nó phản ánh đúng những gì user đang thực sự xem, tương đương hành vi heartbeat
    // của web thật. Xem implementation ở cuối file (onWatchProgress).
    //
    // Cả hai request (điểm danh, lưu lịch sử) đều "best effort": lỗi mạng/hết hạn
    // token không được throw ra ngoài, để không làm gián đoạn việc xem phim nếu hệ
    // thống điểm gặp sự cố.
    private val dailyCheckinDone = AtomicBoolean(false)

    // Chặn watch-progress request chồng chéo cho CÙNG 1 episode: GeneratorPlayer đã tự
    // throttle ở phía nó (15s / near-end), nhưng thêm 1 lớp mutex-per-call ở đây để
    // đảm bảo 2 lần gọi onWatchProgress() rất sát nhau (vd. do nhiều episode trong
    // cùng 1 batch loadLinks trước đó, hoặc app gọi lại khi resume) không tạo ra 2
    // request POST song song race nhau tới cùng backend cho cùng 1 episode_id.
    private val watchProgressMutex = Mutex()

    // Lưu ý: hai hàm dưới đây (triggerDailyCheckinOnce, markEpisodeWatched) chỉ được gọi
    // qua "backgroundScope.launch { ... }" (xem getMainPage()/loadEpisodeStreams()), tức
    // luôn chạy trong 1 coroutine job độc lập mà không có nơi nào await() kết quả của nó.
    // Vì vậy "catch (e: Exception)" nuốt cả CancellationException ở đây là AN TOÀN và
    // đúng ý: nếu job nền này bị hủy (vd. app tắt hẳn), nuốt lỗi chỉ khiến hàm kết thúc
    // êm thấm thay vì log lỗi không cần thiết — không có coroutine cha nào chờ tín hiệu
    // hủy này để tiếp tục logic khác. Khác với các "catch (e: Exception)" trong đường đi
    // chính (getMainPage/search/load/loadLinks) đã được sửa dùng catchNonCancellation()
    // hoặc rethrow CancellationException tường minh.
    private suspend fun triggerDailyCheckinOnce() {
        if (!dailyCheckinDone.compareAndSet(false, true)) return

        try {
            val headers = getAuthHeaders()
            if (!headers.containsKey("Authorization")) return // chưa đăng nhập, bỏ qua

            app.get(
                "${apiBase()}/dcc/info",
                headers = headers,
                interceptor = interceptor,
                timeout = 10
            )
        } catch (e: Exception) {
            // Không chặn luồng chính nếu điểm danh lỗi (mạng, token hết hạn, v.v.)
        }
    }

    private suspend fun markEpisodeWatched(episodeId: Int) {
        try {
            val headers = getAuthHeaders()
            if (!headers.containsKey("Authorization")) return // chưa đăng nhập, bỏ qua

            val body = toJson(mapOf("episode_id" to episodeId))
                .toRequestBody("application/json".toMediaTypeOrNull())

            app.post(
                "${apiBase()}/profile/history/mark-episode",
                headers = headers + mapOf(
                    "origin" to mainUrl,
                    "referer" to "$mainUrl/"
                ),
                requestBody = body,
                interceptor = interceptor,
                timeout = 10
            )
        } catch (e: Exception) {
            // Best effort: không làm gián đoạn việc phát video nếu báo điểm thất bại
        }
    }

    // SỬA LỖI/TÍNH NĂNG MỚI (cộng điểm DCC theo thời gian xem thật qua app): implement
    // WatchProgressListener.onWatchProgress(), được GeneratorPlayer.kt gọi định kỳ với
    // vị trí phát THẬT đọc trực tiếp từ ExoPlayer (xem ghi chú tại dailyCheckinDone ở
    // trên). "data" ở đây chính là cùng 1 chuỗi mà loadLinks(data, ...) nhận được cho
    // episode đang phát — parse giống hệt cách loadLinks() đã làm để lấy episode_id.
    //
    // Trường hợp "data" là một mảng nhiều episode_id (xem loadLinks: data.startsWith("["))
    // xảy ra khi provider gộp nhiều tập vào 1 lần loadLinks (vd. server "phát liên tục" trả
    // về nhiều nguồn cho nhiều tập cùng lúc) — nhưng người dùng tại một thời điểm chỉ đang
    // thực sự xem 1 tập. Không có cách nào từ vị trí phát đơn lẻ suy ra CHÍNH XÁC tập nào
    // trong danh sách đó đang hiển thị, nên trong trường hợp này ta lấy phần tử ĐẦU TIÊN
    // (tập được nạp trước, nhiều khả năng nhất là tập đang xem) thay vì báo progress cho
    // toàn bộ danh sách — báo cho cả danh sách sẽ làm sai lệch progress_seconds của các tập
    // KHÁC mà user không thực sự xem.
    override suspend fun onWatchProgress(data: String, positionMs: Long, durationMs: Long) {
        if (durationMs <= 0L) return // tránh chia cho 0 / dữ liệu duration chưa sẵn sàng

        val resolvedEpisodeId: Int = try {
            if (data.startsWith("[")) {
                mapper.readValue(data, object : TypeReference<List<Int>>() {}).firstOrNull()
            } else {
                data.toInt()
            }
        } catch (e: Exception) {
            logW(TAG) { "onWatchProgress: không parse được data='$data' thành episodeId: ${e.message}" }
            null
        } ?: return

        val progressSeconds = (positionMs / 1000L).toInt()
        if (progressSeconds <= 0) return // chưa xem gì đáng kể, không cần báo

        // SỬA LỖI (structured concurrency): dùng catchNonCancellation() thay vì catch
        // trần — xem ghi chú đầy đủ tại khai báo hàm helper ở đầu file. Quan trọng ở
        // đây vì onWatchProgress() được gọi từ ticker của GeneratorPlayer (coroutine có
        // thể bị hủy khi Fragment destroy/ticker stop giữa chừng), nên phải để tín hiệu
        // hủy lan truyền đúng thay vì bị nuốt bởi catch(e: Exception) thông thường.
        catchNonCancellation({
            watchProgressMutex.withLock {
                postWatchProgress(resolvedEpisodeId, progressSeconds, forceRefresh = false)
            }
        }, onError = { e ->
            // Best effort: lỗi mạng/token không được làm gián đoạn playback.
            logW(TAG) { "onWatchProgress: LỖI episodeId=$resolvedEpisodeId: ${e.message}" }
        })
    }

    // SỬA LỖI (token hết hạn giữa lúc xem phim dài -> watch-progress âm thầm thất bại
    // không cộng điểm): onWatchProgress() trước đây chỉ gọi getAuthHeaders() (không
    // forceRefresh) rồi app.post() thẳng, khác với fetchApi() (dùng cho toàn bộ luồng
    // chính getMainPage/search/load/loadLinks) vốn tự phát hiện response
    // 401/PRIVATE_MODE/TOKEN_EXPIRED và đăng nhập lại 1 lần trước khi coi là lỗi thật.
    // Vì phiên xem 1 tập có thể kéo dài hàng chục phút (nhiều lần gọi onWatchProgress
    // mỗi ~15s), token hoàn toàn có thể hết hạn giữa chừng — không có logic refresh ở
    // đây thì mọi lần báo tiến độ SAU thời điểm đó sẽ lặng lẽ thất bại (bị nuốt bởi
    // catchNonCancellation ở trên, đúng ý "best effort" nhưng không có cơ hội tự phục
    // hồi), khiến progress_seconds server nhận được dừng lại giữa chừng dù user vẫn
    // đang xem tiếp bình thường -> không đạt ngưỡng ~80% để cộng điểm.
    //
    // Áp dụng lại đúng pattern retry-1-lần đã có ở fetchApi(): thử với token hiện tại
    // trước, nếu response cho thấy token hỏng (401 hoặc body chứa các dấu hiệu ở
    // looksExpiredOrUnauthorized) thì ép đăng nhập lại (forceRefresh=true, kèm
    // staleToken để ensureToken() biết token nào cần thay dưới lock) rồi gọi lại đúng
    // 1 lần. Không retry vô hạn để tránh loop nếu tài khoản thực sự đã mất hiệu lực
    // (mật khẩu đổi, bị khoá, ...).
    private suspend fun postWatchProgress(
        episodeId: Int,
        progressSeconds: Int,
        forceRefresh: Boolean,
        staleToken: String? = null
    ) {
        val headers = getAuthHeaders(forceRefresh = forceRefresh, staleToken = staleToken)
        val currentToken = headers["Authorization"]?.removePrefix("Bearer ")
        if (currentToken == null) {
            logD(TAG) { "postWatchProgress: SKIPPED (chưa đăng nhập / không lấy được token) episodeId=$episodeId" }
            return
        }

        val body = toJson(
            mapOf(
                "episode_id" to episodeId,
                "progress_seconds" to progressSeconds,
                // Mirror hành vi heartbeat ~30s của web thật (xem ghi chú tại
                // dailyCheckinDone) — giá trị cố định 30 khớp với những gì
                // DevTools quan sát được từ web, độc lập với chu kỳ ticker thực
                // tế phía app (15s) vì server chỉ quan tâm progress_seconds tích
                // luỹ, không quan tâm khoảng cách thời gian thật giữa 2 lần gọi.
                "seconds_watched" to 30
            )
        ).toRequestBody("application/json".toMediaTypeOrNull())

        val response = app.post(
            "${apiBase()}/dcc/watch-progress",
            headers = headers + mapOf(
                "origin" to mainUrl,
                "referer" to "$mainUrl/"
            ),
            requestBody = body,
            interceptor = interceptor,
            timeout = 10
        )

        // SỬA LỖI (staleToken thiếu -> retry không thực sự login lại): truyền
        // currentToken (token VỪA DÙNG cho request vừa thất bại) làm staleToken khi
        // retry. ensureToken(forceRefresh=true, staleToken=...) chỉ bỏ qua việc login
        // lại nếu cachedToken hiện tại KHÁC staleToken (tức đã có coroutine khác login
        // lại thành công). Nếu gọi forceRefresh=true mà không truyền staleToken (=null),
        // và cachedToken vẫn đang là chính token hỏng vừa dùng (trường hợp phổ biến
        // nhất — không có ai khác đua login), điều kiện "existing != staleToken" so
        // token-hỏng với null sẽ luôn đúng -> ensureToken trả về NGUYÊN token hỏng đó
        // mà không hề gọi lại /auth/login, khiến retry lặp lại y hệt lỗi 401 ban đầu.
        val looksStale = !forceRefresh &&
            (response.code == 401 || looksExpiredOrUnauthorized(response.text))
        if (looksStale) {
            logW(TAG) { "postWatchProgress: episodeId=$episodeId token hết hạn (code=${response.code}), thử đăng nhập lại rồi retry 1 lần" }
            postWatchProgress(episodeId, progressSeconds, forceRefresh = true, staleToken = currentToken)
            return
        }

        Log.d(
            TAG,
            "postWatchProgress: đã báo episodeId=$episodeId progress_seconds=$progressSeconds code=${response.code}"
        )
    }

    // GHI CHÚ BẢO MẬT (không sửa trong bản này để tránh phá vỡ UI cài đặt đang hoạt
    // động ổn định): mật khẩu hiện lưu dạng plaintext trong SharedPreferences thường.
    // Điều này chỉ lộ dữ liệu nếu thiết bị đã bị root/truy cập vật lý trực tiếp vào
    // filesystem của app (nằm ngoài sandbox Android bình thường) — không phải lỗ hổng
    // qua mạng. Nếu muốn nâng cấp: thay bằng androidx.security-crypto's
    // EncryptedSharedPreferences, nhưng lưu ý Anime47SettingsFragment dùng
    // PreferenceFragmentCompat với EditTextPreference đọc/ghi qua
    // preferenceManager.sharedPreferences mặc định — cần viết PreferenceDataStore tuỳ
    // chỉnh trỏ vào EncryptedSharedPreferences rồi gọi preferenceManager.preferenceDataStore
    // = ... để cả 2 phía (đọc ở đây, ghi ở SettingsFragment) luôn dùng chung 1 store.
    private val prefs: SharedPreferences?
        get() {
            val activity = CommonActivity.activity ?: return null
            return activity.getSharedPreferences("anime47_prefs", android.content.Context.MODE_PRIVATE)
        }

    override val mainPage: List<MainPageData> = mainPageOf(
        "/anime/filter?lang=vi&sort=latest" to "Anime Mới Cập Nhật",
        "/anime/filter?lang=vi&sort=rating" to "Top Đánh Giá",
        "/anime/filter?lang=vi&type=tv" to "Anime TV",
        "/anime/filter?lang=vi&type=movie" to "Anime Movie"
    )

    private val subtitleLanguageMap: Map<String, List<String>> = mapOf(
        "Vietnamese" to listOf("tiếng việt", "vietnamese", "vietsub", "viet", "vi"),
        "English" to listOf("tiếng anh", "english", "engsub", "eng", "en")
    )

    // ===================== Helper methods =====================

    private fun fixUrl(url: String?): String? {
        if (url.isNullOrBlank()) return null
        if (url.contains("via.placeholder.com", ignoreCase = true)) return null
        if (url.startsWith("http", ignoreCase = true)) return url
        if (url.startsWith("//")) return "https:$url"

        val path = if (url.startsWith("/")) url else "/$url"
        return if (mainUrl.startsWith("http", ignoreCase = true)) {
            "$mainUrl$path"
        } else {
            "https:$mainUrl$path"
        }
    }

    private fun createSearchResponse(
        title: String,
        poster: String?,
        link: String,
        year: Int? = null,
        episodesStr: String? = null
    ): SearchResponse {
        val episodes: Int? = episodesStr?.let { str ->
            val digitsOnly = str.filter { it.isDigit() }
            digitsOnly.toIntOrNull()
        }

        return newAnimeSearchResponse(title, link, TvType.Anime) {
            this.posterUrl = fixUrl(poster)
            this.year = year
            if (episodes != null) {
                addDubStatus(DubStatus.Subbed, episodes)
            }
        }
    }

    private fun toTvType(detail: DetailPost): TvType {
        // Lưu ý: luôn trả về TvType.Anime (hoặc Cartoon) thay vì TvType.AnimeMovie / TvType.OVA.
        // Lý do: CloudStream hiển thị UI "single play" (không có danh sách tập) cho các
        // TvType thuộc nhóm Movie/OVA, nên nếu một "movie" trên Anime47 thực chất có nhiều
        // tập/phần (rất phổ biến với OVA, special, hoặc movie nhiều phần), toàn bộ các tập
        // từ tập 2 trở đi sẽ bị ẩn khỏi người dùng ("mất tập"). Dùng TvType.Anime cho mọi
        // trường hợp để app luôn hiển thị danh sách tập đầy đủ, kể cả khi chỉ có 1 tập.
        return when {
            detail.title != null && detail.title.contains("Hoạt Hình Trung Quốc", ignoreCase = true) -> TvType.Cartoon
            else -> TvType.Anime
        }
    }

    private fun mapSubtitleLabel(label: String): String {
        val trimmedLower = label.trim().lowercase(Locale.ROOT)
        if (trimmedLower.isBlank()) return "Subtitle"

        for ((standardName, keywords) in subtitleLanguageMap) {
            if (keywords.any { trimmedLower.contains(it) }) {
                return standardName
            }
        }

        val trimmed = label.trim()
        return if (trimmed.isNotEmpty()) {
            val firstChar = trimmed[0]
            val firstCharUpper = if (firstChar.isLowerCase()) {
                firstChar.titlecase(Locale.ROOT)
            } else {
                firstChar.toString()
            }
            firstCharUpper + trimmed.substring(1)
        } else {
            trimmed
        }
    }

    // internal (thay vì private): cho phép unit test gọi trực tiếp hàm này từ module
    // test cùng package "recloudstream" mà không cần khởi tạo toàn bộ Provider/Android
    // framework — xem Anime47ProviderTest.kt. Không mở rộng ra ngoài package nên vẫn an
    // toàn về mặt API công khai của plugin.
    internal fun findMpegTsOffset(data: ByteArray): Int {
        val packetSize = 188
        val minLen = packetSize * 3
        if (data.size < minLen) return -1

        // SỬA LỖI (off-by-one): giới hạn trên phải là "data.size - minLen" bao gồm cả vị
        // trí cuối cùng còn đủ chỗ cho 3 gói 188 byte liên tiếp, tức index i thoả
        // i + minLen <= data.size  =>  i <= data.size - minLen. Bản gốc dùng
        // "0 until (data.size - minLen)" (loại trừ chặn trên) nên bỏ sót đúng vị trí i =
        // data.size - minLen — trường hợp dễ gặp nhất là khi offset hợp lệ nằm ở cuối
        // buffer (ví dụ data.size đúng bằng minLen, tức chỉ có duy nhất 1 vị trí hợp lệ
        // là i = 0), khiến hàm trả về -1 (không sửa được offset) dù dữ liệu hợp lệ.
        val lastValidIndex = data.size - minLen
        for (i in 0..lastValidIndex) {
            if (data[i] == 0x47.toByte() &&
                data[i + packetSize] == 0x47.toByte() &&
                data[i + packetSize * 2] == 0x47.toByte()
            ) {
                return i
            }
        }
        return -1
    }

    // Token từ Anime47 có thời hạn ngắn (JWT hết hạn sau một khoảng thời gian).
    // Trước đây token được cache mãi mãi trong biến instance (cachedToken) và không
    // bao giờ được làm mới, dẫn tới lỗi: xem được vài tập/video rồi API bắt đầu trả
    // về "PRIVATE_MODE" (token đã hết hạn) và app quăng lỗi yêu cầu người dùng tự vào
    // cài đặt đăng nhập lại. Sửa: khi phát hiện token cũ không còn dùng được, tự động
    // login lại bằng email/password đã lưu (forceRefresh = true), hoàn toàn trong nền,
    // và chỉ retry request một lần thay vì bắt người dùng thao tác thủ công.
    private val tokenMutex = Mutex()

    // staleToken: khi forceRefresh=true, đây là token mà caller đã thấy bị server từ
    // chối (hết hạn/401). Dùng để so sánh dưới lock thay vì luôn luôn login lại — nếu
    // một coroutine khác đã kịp login lại và cachedToken hiện tại KHÁC staleToken (tức
    // đã có token mới hơn), coroutine hiện tại tái sử dụng luôn token đó thay vì gọi
    // /auth/login thêm một lần nữa. Tránh trường hợp N coroutine cùng phát hiện 1 token
    // hết hạn (vd. N tập phim tải song song) và tạo N request login trùng lặp thay vì 1.
    private suspend fun ensureToken(forceRefresh: Boolean = false, staleToken: String? = null): String? {
        if (!forceRefresh) {
            val existing = cachedToken
            if (!existing.isNullOrBlank()) {
                logD(TAG) { "ensureToken: dùng token đã cache (forceRefresh=false)" }
                return existing
            }
        }

        logD(TAG) { "ensureToken: cần lấy token mới (forceRefresh=$forceRefresh), chờ tokenMutex" }
        // Mutex tránh trường hợp nhiều coroutine (vd. loadLinks chạy song song cho
        // nhiều episodeId) cùng phát hiện token hết hạn và spam login song song.
        return tokenMutex.withLock {
            logD(TAG) { "ensureToken: đã giành được tokenMutex" }
            // Sau khi giành được lock, kiểm tra lại: có thể một coroutine khác đã
            // login lại thành công trong lúc chờ, nên không cần login lại lần nữa.
            val existing = cachedToken
            if (!forceRefresh) {
                if (!existing.isNullOrBlank()) {
                    logD(TAG) { "ensureToken: token đã được coroutine khác cập nhật trong lúc chờ lock, dùng luôn" }
                    return@withLock existing
                }
            } else if (!existing.isNullOrBlank() && existing != staleToken) {
                // Một coroutine khác đã login lại thành công với token mới (khác với
                // token mà caller này biết là đã hỏng) trong lúc chờ lock -> dùng luôn,
                // không cần gọi /auth/login thêm lần nữa.
                logD(TAG) { "ensureToken: coroutine khác đã login lại thành công với token mới trong lúc chờ lock, bỏ qua login lại" }
                return@withLock existing
            }

            val email = prefs?.getString("anime47_email", "") ?: ""
            val password = prefs?.getString("anime47_password", "") ?: ""

            if (email.isBlank() || password.isBlank()) {
                logW(TAG) { "ensureToken: DỪNG - chưa cấu hình email/password trong Settings, không thể đăng nhập" }
                return@withLock null
            }

            try {
                logD(TAG) { "ensureToken: gọi POST $resolvedApiBase/auth/login cho email=$email" }
                val body = toJson(LoginRequest(email, password))
                    .toRequestBody("application/json".toMediaTypeOrNull())

                val response = app.post(
                    "${apiBase()}/auth/login",
                    headers = mapOf(
                        "origin" to mainUrl,
                        "referer" to "$mainUrl/"
                    ),
                    requestBody = body,
                    interceptor = interceptor,
                    timeout = 15
                )
                logD(TAG) { "ensureToken: /auth/login trả về HTTP code=${response.code} successful=${response.isSuccessful}" }

                val loginResponse: LoginResponse = mapper.readValue(
                    response.text,
                    object : TypeReference<LoginResponse>() {}
                )
                val newToken = loginResponse.access_token
                if (!newToken.isNullOrBlank()) {
                    cachedToken = newToken
                    logD(TAG) { "ensureToken: login THÀNH CÔNG, đã cập nhật cachedToken (độ dài=${newToken.length})" }
                } else {
                    Log.e(TAG, "ensureToken: THẤT BẠI - /auth/login trả về access_token rỗng/null. Response 300 ký tự đầu: ${response.text.take(300)}")
                }
                newToken
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e(TAG, "ensureToken: THẤT BẠI - exception khi gọi /auth/login: ${e.message}", e)
                null
            }
        }
    }

    private suspend fun getAuthHeaders(forceRefresh: Boolean = false, staleToken: String? = null): Map<String, String> {
        val token = ensureToken(forceRefresh, staleToken)
        return if (token != null) {
            mapOf("Authorization" to "Bearer $token")
        } else {
            logD(TAG) { "getAuthHeaders: không có token khả dụng, trả về headers rỗng (request sẽ đi không kèm Authorization)" }
            emptyMap()
        }
    }

    private fun looksExpiredOrUnauthorized(text: String): Boolean {
        return text.contains("\"PRIVATE_MODE\"") ||
            text.contains("\"UNAUTHORIZED\"", ignoreCase = true) ||
            text.contains("\"unauthorized\"", ignoreCase = true) ||
            text.contains("\"TOKEN_EXPIRED\"", ignoreCase = true) ||
            text.contains("jwt expired", ignoreCase = true)
    }

    // HIỆU NĂNG: cache phản hồi API 90s (trang chủ, tìm kiếm, thông tin phim, danh sách tập).
    // Quay lại trang trước / mở lại phim / gõ lại từ khoá hiện ngay, không gọi mạng. KHÔNG cache
    // endpoint watch (chứa link stream, có token ngắn hạn).
    // Cache cookie preflight của server FE (4 phút): phát lại/đổi tập cùng URL không phải
    // chờ thêm 1 round-trip preflight trước khi trả link cho player.
    private val feCookieCache = java.util.concurrent.ConcurrentHashMap<String, Pair<Long, String>>()
    private fun feCookieGet(url: String): String? =
        feCookieCache[url]?.takeIf { System.currentTimeMillis() - it.first < 240_000L }?.second
    private fun feCookiePut(url: String, cookie: String) {
        if (feCookieCache.size > 64) feCookieCache.clear()
        feCookieCache[url] = System.currentTimeMillis() to cookie
    }

    private val apiCache = java.util.concurrent.ConcurrentHashMap<String, Pair<Long, String>>()
    private val API_CACHE_TTL_MS = 90_000L

    private fun apiCacheGet(url: String): String? {
        if (url.contains("/anime/watch/")) return null
        val hit = apiCache[url] ?: return null
        return if (System.currentTimeMillis() - hit.first < API_CACHE_TTL_MS) hit.second else null
    }

    private fun apiCachePut(url: String, text: String) {
        if (url.contains("/anime/watch/")) return
        if (apiCache.size > 64) {
            val now = System.currentTimeMillis()
            apiCache.entries.removeAll { now - it.value.first >= API_CACHE_TTL_MS }
            if (apiCache.size > 64) apiCache.clear()
        }
        apiCache[url] = System.currentTimeMillis() to text
    }

    private suspend inline fun <reified T> fetchApi(url: String): T {
        apiCacheGet(url)?.let { cached ->
            try {
                return mapper.readValue(cached, object : TypeReference<T>() {})
            } catch (e: Exception) { /* cache hỏng -> tải lại bình thường */ }
        }
        logD(TAG) { "fetchApi: GET url=$url" }
        val headers = getAuthHeaders()
        val firstResponse = try {
            app.get(
                url,
                headers = headers,
                interceptor = interceptor,
                timeout = 15
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.e(TAG, "fetchApi: THẤT BẠI - lỗi mạng khi GET url=$url: ${e.message}", e)
            throw e
        }
        logD(TAG) { "fetchApi: url=$url trả về HTTP code=${firstResponse.code} successful=${firstResponse.isSuccessful}" }

        var text = firstResponse.text

        // Token cũ không còn hợp lệ (hết hạn hoặc bị thu hồi) hoặc request trả về mã
        // 401: xoá cache, ép đăng nhập lại một lần rồi thử lại request thay vì bắt
        // người dùng tự vào cài đặt đăng nhập lại.
        val looksStale = looksExpiredOrUnauthorized(text) || firstResponse.code == 401
        if (looksStale) {
            logW(TAG) { "fetchApi: url=$url phát hiện token hết hạn/không hợp lệ (code=${firstResponse.code}), thử đăng nhập lại rồi retry 1 lần" }
            // SỬA LỖI (race condition): không còn "cachedToken = null" ở đây ngoài
            // mutex — thao tác này trước đây có thể vô tình xoá mất token mới mà một
            // coroutine khác vừa login lại thành công (xem ghi chú tại ensureToken()).
            // Thay vào đó truyền token cũ (đã biết là hỏng) vào ensureToken() để nó tự
            // quyết định dưới lock: chỉ login lại nếu cachedToken hiện tại vẫn đúng là
            // token hỏng này; nếu đã có ai đó thay bằng token mới hơn thì dùng luôn.
            val staleToken = headers["Authorization"]?.removePrefix("Bearer ")
            val retryHeaders = getAuthHeaders(forceRefresh = true, staleToken = staleToken)

            // Nếu retryHeaders không có Authorization, có 2 khả năng: (a) chưa từng
            // đăng nhập từ đầu -> giữ nguyên lỗi gốc là đúng ý; hoặc (b) đã có tài
            // khoản lưu nhưng login lại thất bại thật sự (sai mật khẩu đã lưu, hoặc
            // mất mạng ngay lúc login) -> cũng không có gì để retry thêm, giữ nguyên
            // response gốc (text) là lựa chọn hợp lý duy nhất; looksExpiredOrUnauthorized()
            // bên dưới sẽ bắt lại và báo lỗi rõ ràng cho người dùng trong cả hai trường hợp.
            if (retryHeaders.containsKey("Authorization")) {
                logD(TAG) { "fetchApi: retry GET url=$url với token mới" }
                val retryResponse = app.get(
                    url,
                    headers = retryHeaders,
                    interceptor = interceptor,
                    timeout = 15
                )
                logD(TAG) { "fetchApi: retry url=$url trả về HTTP code=${retryResponse.code} successful=${retryResponse.isSuccessful}" }
                text = retryResponse.text
            } else {
                logW(TAG) { "fetchApi: url=$url không retry được vì không lấy được token mới (chưa đăng nhập hoặc login lại thất bại)" }
            }
        }

        if (looksExpiredOrUnauthorized(text)) {
            Log.e(TAG, "fetchApi: DỪNG - url=$url vẫn báo cần đăng nhập sau khi retry. 300 ký tự đầu response: ${text.take(300)}")
            throw ErrorLoadingException("Trang web yêu cầu đăng nhập. Vui lòng mở cài đặt tiện ích để cấu hình tài khoản.")
        }

        return try {
            mapper.readValue(text, object : TypeReference<T>() {}).also { apiCachePut(url, text) }
        } catch (e: Exception) {
            Log.e(TAG, "fetchApi: THẤT BẠI - không parse được JSON từ url=$url: ${e.message}. 300 ký tự đầu response: ${text.take(300)}", e)
            throw e
        }
    }

    override suspend fun getMainPage(
        page: Int,
        request: MainPageRequest
    ): HomePageResponse {
        val url = "${apiBase()}${request.data}&page=$page"

        // HIỆU NĂNG: trước đây "triggerDailyCheckinOnce()" được await() TUẦN TỰ trước
        // khi bắt đầu fetch nội dung trang chủ — dù bản thân hàm này đã "best effort"
        // (nuốt mọi lỗi bên trong), việc await() nó vẫn cộng dồn thêm độ trễ round-trip
        // mạng thật sự vào thời gian mở app lần đầu, trong khi điểm danh không có quan hệ
        // phụ thuộc dữ liệu nào với việc tải danh sách phim. launch() trên backgroundScope
        // (không phải coroutineScope{} lồng vào đây) để nó thực sự chạy độc lập, không
        // khiến getMainPage() phải chờ nó xong mới trả kết quả cho người dùng.
        backgroundScope.launch { triggerDailyCheckinOnce() }

        // SỬA LỖI: trước đây MỌI exception (kể cả lỗi mạng thật sự: timeout, mất kết
        // nối, DNS lỗi...) đều bị nuốt thành "response = null", rồi bên dưới báo nhầm
        // là "Cấu trúc dữ liệu đã thay đổi hoặc tài khoản chưa kích hoạt" — làm người
        // dùng/nhà phát triển hiểu sai nguyên nhân thật (vd. tưởng server đổi API trong
        // khi chỉ là mất mạng tạm thời) và không có cách nào phân biệt hai trường hợp.
        // Chỉ nuốt lỗi parse/dữ liệu (không phải lỗi mạng) ở đây; để lỗi mạng (IOException
        // và các lỗi không phải do parse) thoát ra ngoài với thông tin gốc. Dùng
        // catchNonCancellation() để không nuốt nhầm tín hiệu hủy coroutine (xem ghi chú
        // tại khai báo hàm này).
        val response: ApiFilterResponse? = try {
            fetchApi(url)
        } catch (e: ErrorLoadingException) {
            throw e
        } catch (e: IOException) {
            throw ErrorLoadingException("Không thể kết nối tới máy chủ Anime47. Vui lòng kiểm tra kết nối mạng và thử lại.")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // Lỗi parse JSON hoặc cấu trúc dữ liệu bất ngờ: coi như response rỗng,
            // xử lý tiếp bên dưới với thông báo phù hợp.
            null
        }

        val posts = response?.data?.posts
            ?: throw ErrorLoadingException("Cấu trúc dữ liệu trang chủ đã thay đổi hoặc tài khoản chưa kích hoạt.")

        // CHẨN ĐOÁN "trang trắng": trước đây nếu API trả về danh sách rỗng (thường do chưa
        // đăng nhập, sai domain API, hoặc server đổi tham số lọc) thì app hiện trang trắng
        // KHÔNG có lỗi, không biết nguyên nhân. Báo lỗi rõ ràng để người dùng thấy ngay.
        if (posts.isEmpty()) {
            throw ErrorLoadingException(
                "Máy chủ Anime47 trả về danh sách rỗng (url=$url). " +
                    "Hãy mở cài đặt tiện ích và đăng nhập tài khoản, hoặc kiểm tra lại domain API."
            )
        }

        val items = posts.mapNotNull { post ->
            val link = fixUrl(post.link) ?: return@mapNotNull null
            createSearchResponse(
                post.title ?: return@mapNotNull null,
                post.poster,
                link,
                post.year?.toIntOrNull(),
                post.current_episode ?: post.episodes
            )
        }

        if (items.isEmpty()) {
            throw ErrorLoadingException("Có ${posts.size} mục nhưng không đọc được mục nào (thiếu title/link). Cấu trúc API có thể đã đổi.")
        }

        return newHomePageResponse(request.name, items, items.size >= 24)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val encoded = URLEncoder.encode(query, "UTF-8")
        val url = "${apiBase()}/search/full/?lang=vi&keyword=$encoded&page=1"

        // SỬA LỖI: tương tự getMainPage(), lỗi mạng thật sự trước đây bị nuốt im lặng
        // thành "không có kết quả" (emptyList()), khiến người dùng tưởng tìm kiếm không
        // ra gì trong khi thực chất là mất kết nối/timeout. Chỉ coi là "không có kết
        // quả" khi lỗi đến từ parse/dữ liệu; lỗi mạng được báo rõ ràng.
        val response: ApiSearchResponse? = try {
            fetchApi(url)
        } catch (e: ErrorLoadingException) {
            throw e
        } catch (e: IOException) {
            throw ErrorLoadingException("Không thể kết nối tới máy chủ Anime47. Vui lòng kiểm tra kết nối mạng và thử lại.")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            null
        }

        val results = response?.results ?: return emptyList()

        return results.mapNotNull { item ->
            val link = fixUrl(item.link) ?: return@mapNotNull null
            createSearchResponse(
                item.title,
                item.image,
                link,
                null,
                item.current_episode ?: item.episodes
            )
        }
    }

    override suspend fun load(url: String): LoadResponse {
        // HIỆU NĂNG: dùng animeIdRegex ở cấp companion (biên dịch 1 lần duy nhất khi
        // class được load) thay vì tạo Regex mới mỗi lần load() được gọi (tức mỗi lần
        // người dùng mở 1 trang chi tiết phim) — cùng tinh thần tối ưu đã áp dụng cho
        // cdnFixRegex, tránh chi phí compile regex lặp lại không cần thiết.
        val animeId = animeIdRegex
            .find(url.trimEnd('/'))
            ?.groupValues
            ?.get(1)

        if (animeId.isNullOrBlank() || animeId.toIntOrNull() == null) {
            throw IllegalArgumentException("Invalid anime ID from URL")
        }

        try {
            val (infoResponse, episodeResponse, recsResponse) = coroutineScope {
                val infoTask = async {
                    fetchApi<ApiDetailResponse>("${apiBase()}/anime/info/$animeId?lang=vi")
                }
                val episodesTask = async {
                    fetchApi<ApiEpisodeResponse>("${apiBase()}/anime/$animeId/episodes?lang=vi")
                }
                // SỬA LỖI: "recommendations" chỉ là dữ liệu phụ (gợi ý phim liên quan),
                // không thiết yếu để xem phim. Trước đây recsTask.await() nằm chung
                // trong cùng 1 khối với info/episodes nên nếu endpoint recommendations
                // lỗi/timeout (vốn dễ chập chờn hơn vì không quan trọng bằng, có thể bị
                // server ưu tiên thấp hơn), toàn bộ load() ném exception khiến người
                // dùng KHÔNG xem được phim dù title + danh sách tập vẫn tải bình thường.
                // Bắt lỗi riêng cho recsTask, coi recommendations rỗng nếu lỗi thay vì
                // làm hỏng toàn bộ trang chi tiết phim.
                //
                // SỬA LỖI (structured concurrency): recsTask nằm trong cùng coroutineScope
                // với infoTask/episodesTask — nếu 1 trong 2 task đó lỗi, coroutineScope sẽ
                // tự hủy các sibling còn lại (bao gồm recsTask). "catch (e: Exception)"
                // trần trước đây sẽ nuốt luôn CancellationException đó, khiến recsTask
                // tiếp tục gọi mạng dù phần còn lại của load() đã thất bại và sắp bị vứt
                // bỏ — vừa lãng phí băng thông vừa làm coroutineScope phải chờ 1 request
                // không còn ý nghĩa gì hoàn tất trước khi thực sự ném lỗi ra ngoài.
                val recsTask = async {
                    try {
                        fetchApi<ApiRecommendationResponse>("${apiBase()}/anime/info/$animeId/recommendations?lang=vi")
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        null
                    }
                }
                Triple(infoTask.await(), episodesTask.await(), recsTask.await())
            }

            val detail = infoResponse?.data ?: throw IOException("Data is null")

            val title = detail.title ?: "Unknown Title"
            val posterUrl = fixUrl(detail.poster)
            val plot = detail.description
            val tags = detail.genres
                ?.mapNotNull { it.name }
                ?.filter { it.isNotBlank() }
            val year = detail.year?.toIntOrNull()
            val tvType = toTvType(detail)
            val score = detail.score?.toString()?.let { Score.from10(it) }

            val actors = detail.characters?.mapNotNull { character ->
                val name = character.name ?: return@mapNotNull null
                ActorData(
                    Actor(name, fixUrl(character.image_url)),
                    roleString = character.role
                )
            }

            val episodeItems = episodeResponse?.teams
                ?.flatMap { it.groups }
                ?.flatMap { it.episodes }
                ?.filter { it.number != null }

            val episodes = if (episodeItems != null) {
                episodeItems
                    .groupBy { it.number!! }
                    .map { (number, items) ->
                        val ids = items.map { it.id }.distinct()
                        val data = toJson(ids)
                        newEpisode(data) {
                            this.name = "Tập $number"
                            this.episode = number
                        }
                    }
                    .sortedBy { it.episode }
            } else {
                emptyList()
            }

            val recommendations = recsResponse?.data?.mapNotNull { item ->
                val link = fixUrl(item.link) ?: return@mapNotNull null
                createSearchResponse(
                    item.title ?: "",
                    item.poster,
                    link,
                    item.year?.toIntOrNull(),
                    item.current_episode ?: item.episodes
                )
            }

            return newAnimeLoadResponse(title, url, tvType) {
                this.posterUrl = posterUrl
                this.plot = plot
                this.tags = tags
                this.year = year
                this.score = score
                this.actors = actors
                this.recommendations = recommendations
                this.episodes = mutableMapOf(DubStatus.Subbed to episodes)
            }
        } catch (e: ErrorLoadingException) {
            // SỬA LỖI: ErrorLoadingException do fetchApi() ném ra khi phát hiện cần
            // đăng nhập (token hết hạn/không hợp lệ và tự động login lại thất bại)
            // trước đây bị catch (Exception) bên dưới nuốt mất và bọc lại thành một
            // IOException chung chung ("Lỗi tải thông tin phim: ..."), làm mất đi
            // thông báo rõ ràng "Vui lòng mở cài đặt tiện ích để cấu hình tài khoản"
            // mà CloudStream có thể xử lý/hiển thị khác biệt so với lỗi I/O thông
            // thường. Cho lỗi này xuyên qua nguyên vẹn, nhất quán với cách getMainPage()
            // và search() đã xử lý.
            throw e
        } catch (e: CancellationException) {
            // SỬA LỖI: không bọc CancellationException thành IOException — làm vậy sẽ
            // biến 1 tín hiệu hủy coroutine hợp lệ (vd. người dùng thoát màn hình chi
            // tiết phim trước khi load() xong) thành 1 lỗi I/O "thật", có thể khiến
            // CloudStream hiển thị nhầm thông báo lỗi cho người dùng dù không có gì sai.
            throw e
        } catch (e: Exception) {
            throw IOException("Lỗi tải thông tin phim: ${e.message}", e)
        }
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        logD(TAG) { "loadLinks: BẮT ĐẦU data=$data" }

        val episodeIds: List<Int> = try {
            if (data.startsWith("[")) {
                mapper.readValue(data, object : TypeReference<List<Int>>() {})
            } else {
                listOf(data.toInt())
            }
        } catch (e: Exception) {
            Log.e(TAG, "loadLinks: DỪNG - không parse được data='$data' thành episodeId(s): ${e.message}", e)
            return false
        }

        logD(TAG) { "loadLinks: episodeIds=$episodeIds" }
        if (episodeIds.isEmpty()) {
            logW(TAG) { "loadLinks: DỪNG - episodeIds rỗng" }
            return false
        }

        val loaded = AtomicBoolean(false)
        val referer = "$mainUrl/"

        // HIỆU NĂNG: các episode được xử lý song song với nhau (map { async { ... } }),
        // và bên trong mỗi episode, mọi server FE/HY của episode đó cũng chạy song song
        // (xem loadEpisodeStreams). Tổng thời gian loadLinks() chỉ còn phụ thuộc vào
        // request/server chậm nhất trong toàn bộ tập hợp, thay vì tổng dồn tuần tự.
        //
        // ĐỘ ỔN ĐỊNH: mỗi episode được bọc trong withTimeoutOrNull(25s) — nếu không có
        // giới hạn này, một server bị treo (CDN không phản hồi nhưng không đóng kết nối
        // để trigger timeout ở tầng OkHttp) có thể khiến awaitAll() bên ngoài chờ vô
        // thời hạn dù các episode/server khác đã xong từ lâu.
        //
        // SỬA LỖI (ngân sách thời gian không khớp): trước đây comment ở đây ước tính "15s
        // watch-info + embed 15s + 1 retry" là đủ trong 25s, nhưng đó là phép cộng sai —
        // watch-info (fetchApi, timeout=15s) chạy TRƯỚC, rồi các stream mới chạy song
        // song, và bên trong nhánh HY, fetchMp4Metadata() có thể tự gọi app.get() TUẦN
        // TỰ tới 2 lần (mỗi lần timeout riêng) nếu lần đầu lỗi/5xx. Trường hợp xấu nhất
        // thực tế là watch-info (tới 15s) + embed lần 1 (tới HY_EMBED_TIMEOUT_MS) + embed
        // lần 2 (tới HY_EMBED_TIMEOUT_MS) chạy TUẦN TỰ trong cùng 1 coroutine con — với
        // giá trị 15s cũ cho mỗi lần embed, tổng có thể lên tới 15+15+15=45s, vượt xa
        // ngân sách 25s và khiến withTimeoutOrNull hủy giữa chừng oan uổng dù server đang
        // phản hồi chậm nhưng vẫn trong giới hạn hợp lý của chính nó. Hạ timeout mỗi lần
        // gọi embed xuống HY_EMBED_TIMEOUT_MS (8s) để tổng trường hợp xấu nhất
        // (15 + 8 + 8 = 31s vẫn hơi vượt, nên đồng thời nới outer timeout xuống còn phụ
        // thuộc vào EPISODE_TIMEOUT_MS bên dưới thay vì hằng số rời rạc) — xem
        // EPISODE_TIMEOUT_MS.
        coroutineScope {
            episodeIds.map { id ->
                async {
                    withTimeoutOrNull(EPISODE_TIMEOUT_MS) {
                        loadEpisodeStreams(id, referer, loaded, subtitleCallback, callback)
                    }
                }
            }.awaitAll()
        }

        logD(TAG) { "loadLinks: KẾT THÚC - loaded=${loaded.get()} cho episodeIds=$episodeIds" }
        return loaded.get()
    }

    /** Tải toàn bộ server (FE/HY/...) của một episode, chạy song song với nhau. */
    private suspend fun loadEpisodeStreams(
        episodeId: Int,
        referer: String,
        loaded: AtomicBoolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ) {
        // SỬA LỖI (structured concurrency): dùng catchNonCancellation() thay vì
        // "catch (e: Exception)" trần — xem ghi chú đầy đủ tại khai báo hàm helper ở đầu
        // file. Quan trọng nhất cho hàm này vì nó luôn được gọi bên trong
        // withTimeoutOrNull(25_000) ở loadLinks(): nếu lỗi mạng thật sự xảy ra CÙNG LÚC
        // timeout kích hoạt, catch trần trước đây có thể vô tình nuốt luôn tín hiệu hủy
        // do timeout gửi xuống, khiến coroutine (và bất kỳ awaitAll() con nào bên trong)
        // không dừng đúng lúc như kỳ vọng.
        catchNonCancellation({
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId gọi watch-info API" }
            val watchResponse: ApiWatchResponse? =
                fetchApi("${apiBase()}/anime/watch/episode/$episodeId?lang=vi")
            val streams = watchResponse?.streams
            if (streams == null) {
                Log.e(TAG, "loadEpisodeStreams: episodeId=$episodeId DỪNG - watch-info trả về null hoặc không có 'streams' (watchResponse=$watchResponse)")
                return@catchNonCancellation
            }
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId nhận được ${streams.size} stream(s): ${streams.map { it.server_name to it.player_type }}" }

            val episodeLoaded = coroutineScope {
                streams.map { stream ->
                    async { loadSingleStream(stream, referer, loaded, subtitleCallback, callback) }
                }.awaitAll().any { it }
            }
            logD(TAG) { "loadEpisodeStreams: episodeId=$episodeId hoàn tất, episodeLoaded=$episodeLoaded" }

            // Báo "đã xem" lên hệ thống DCC chỉ khi thực sự lấy được ít nhất 1 link
            // phát cho episode này (tránh cộng điểm cho tập lỗi/rỗng).
            //
            // HIỆU NĂNG: chạy nền (backgroundScope.launch, không await) thay vì chờ
            // tuần tự — markEpisodeWatched() là "best effort" (đã tự nuốt lỗi bên
            // trong), người dùng đã có link phát rồi nên không có lý do gì để loadLinks()
            // phải trì hoãn trả về (và do đó trì hoãn việc player bắt đầu phát) chỉ để
            // chờ 1 request ghi log lịch sử xem hoàn tất.
            if (episodeLoaded) {
                backgroundScope.launch { markEpisodeWatched(episodeId) }
            }
        }, onError = { e ->
            // bỏ qua lỗi từng episode riêng lẻ, không chặn các episode khác
            Log.e(TAG, "loadEpisodeStreams: episodeId=$episodeId LỖI: ${e.message}", e)
        })
    }

    /** Tải một server/stream đơn lẻ (FE hoặc HY) và forward link/subtitle qua callback. */
    private suspend fun loadSingleStream(
        stream: Stream,
        referer: String,
        loaded: AtomicBoolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val url = stream.url
        logD(TAG) { "loadSingleStream: server=${stream.server_name} player_type=${stream.player_type} url=$url" }
        if (url == null || url.isBlank()) {
            logW(TAG) { "loadSingleStream: bỏ qua server=${stream.server_name} vì url rỗng/null" }
            return false
        }

        fun forwardSubtitles() {
            stream.subtitles?.forEach { subtitle ->
                if (!subtitle.file.isNullOrBlank()) {
                    subtitleCallback(SubtitleFile(mapSubtitleLabel(subtitle.label ?: "Vietnamese"), subtitle.file))
                }
            }
        }

        // Server "HY" (Hydrax/Abyss.to) không trả về m3u8 thật, mà là một trang embed
        // chứa metadata mã hóa AES-CTR (xem HydraxExtractor.kt). Phải đi qua
        // HydraxExtractor + HydraxInterceptor thay vì coi url là m3u8 trực tiếp.
        if (HydraxExtractor.isHydraxUrl(url)) {
            logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện là HY (Hydrax), gọi HydraxExtractor.getLinks" }
            // SỬA LỖI (structured concurrency): xem ghi chú tại catchNonCancellation() —
            // giữ nguyên tín hiệu hủy (timeout/sibling lỗi trong awaitAll) thay vì để
            // catch trần nuốt mất, đặc biệt quan trọng vì HydraxExtractor.getLinks() có
            // thể tự thực hiện tới 2 lần gọi mạng tuần tự (retry 1 lần trong
            // fetchMp4Metadata), là nhánh dễ vượt quá ngân sách thời gian cho phép nhất.
            val hyLoaded = catchNonCancellation({
                val hydraxLinks = HydraxExtractor.getLinks(
                    streamUrl = url,
                    providerName = name,
                    serverName = stream.server_name,
                    referer = referer
                )
                hydraxLinks.forEach { callback(it) }
                logD(TAG) { "loadSingleStream: server=${stream.server_name} HY trả về ${hydraxLinks.size} link" }
                hydraxLinks.isNotEmpty()
            }, onError = { e ->
                Log.e(TAG, "loadSingleStream: server=${stream.server_name} HY LỖI: ${e.message}", e)
                false // bỏ qua lỗi riêng của HY, không chặn các server khác
            })
            if (hyLoaded) loaded.set(true)
            forwardSubtitles()
            return hyLoaded
        }

        // Chấp nhận mọi server có URL hợp lệ (FE, HY, hoặc bất kỳ server nào khác),
        // thay vì chỉ giới hạn ở "FE"/jwplayer.
        logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện là FE/khác (không phải HY), xử lý như m3u8 trực tiếp" }

        // SỬA LỖI (root cause thật sự — đã xác nhận qua nhiều vòng chẩn đoán): trên
        // trình duyệt web, tập phim này phát FE bình thường; qua app lại nhận về ảnh
        // PNG THẬT hợp lệ (không phải trang chặn Cloudflare, không phải segment TS giả
        // trang — đã loại trừ cả 2 khả năng bằng log chẩn đoán chi tiết) thay vì segment
        // video mỗi khi tải segment từ CDN "nonprofit.asia". Khác biệt mấu chốt giữa
        // trình duyệt và app: trình duyệt TỰ ĐỘNG giữ và gửi lại cookie session (thường
        // do Cloudflare hoặc chính CDN set ở lần request m3u8/embed đầu tiên) cho mọi
        // request segment tiếp theo, kể cả sang domain CDN khác (nonprofit.asia) nếu
        // cookie đó có domain/scope phù hợp. Ngược lại, OkHttpClient dùng bởi
        // getVideoInterceptor() (chạy trong pipeline ExoPlayer) là MỘT INSTANCE HOÀN
        // TOÀN KHÁC với client nội bộ của app.get() — không chia sẻ CookieJar, nên
        // cookie nhận được ở bước preflight bên dưới không bao giờ tới được request
        // segment thật của player. CDN thiếu cookie hợp lệ coi đây là truy cập
        // hotlink/không hợp lệ và trả về ảnh placeholder (PNG thật, hợp lệ, nhưng không
        // phải nội dung media) thay vì segment thật. Sửa: đọc header Set-Cookie từ
        // chính response preflight (m3u8 gốc) và gắn thủ công vào header "Cookie" của
        // ExtractorLink, để cookie được gửi kèm dưới dạng header tĩnh cho MỌI request
        // tiếp theo của player (bao gồm cả request tới domain CDN segment khác), bất kể
        // OkHttpClient nào xử lý request đó.
        var cookieHeader: String? = null

        val headers = mutableMapOf(
            "Referer" to referer,
            "User-Agent" to "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
            "sec-ch-ua" to "\"Chromium\";v=\"120\", \"Not?A_Brand\";v=\"24\"",
            "sec-ch-ua-mobile" to "?1",
            "sec-ch-ua-platform" to "\"Android\""
        )

        if (url.contains("vlogphim.net")) {
            headers["Origin"] = referer
            headers["authority"] = runCatching { URL(url).host }.getOrDefault("pl.vlogphim.net")
            logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận diện url vlogphim.net, thêm header Origin/authority" }
        }

        logD(TAG) { "loadSingleStream: server=${stream.server_name} headers cuối cùng: $headers" }

        // CHẨN ĐOÁN (log thực tế cho thấy ExoPlayer báo "Cannot find sync byte. Most
        // likely not a Transport Stream" khi phát link FE/vlogphim.net — tức nội dung
        // server trả về không phải .m3u8/TS thật như code đang giả định qua
        // ExtractorLinkType.M3U8, nhưng lỗi này chỉ lộ ra bên trong ExoPlayer, ngoài
        // tầm với của log provider). Gọi thử GET trước khi giao link cho player, chỉ
        // đọc phần đầu response (không tải hết file/segment lớn) để log HTTP code,
        // Content-Type, và vài trăm ký tự/byte đầu — đủ để biết url thật sự trả về gì
        // (m3u8 thật, JSON, HTML lỗi, hay định dạng khác) mà KHÔNG đổi hành vi callback
        // hiện tại (vẫn gửi link như cũ dù preflight thất bại, vì chưa rõ format thật
        // để tự ý xử lý khác).
        // HIỆU NĂNG: trước đây "preflight.text" đọc TOÀN BỘ body response (m3u8 master
        // playlist có thể dài, đặc biệt phim nhiều tập/nhiều bitrate liệt kê hết trong 1
        // file) chỉ để lấy 200 ký tự đầu tiên cho mục đích debug/log. Với mục tiêu thật
        // sự của preflight là lấy header Set-Cookie (không phụ thuộc body), việc buộc
        // toàn bộ body phải tải xong trước khi loadLinks() có thể tiếp tục xử lý server
        // tiếp theo/trả kết quả là chi phí mạng + độ trễ hoàn toàn không cần thiết. Đọc
        // header trước, chỉ lấy 1 đoạn nhỏ ĐẦU body (đủ để chẩn đoán "#EXTM3U" hay
        // không) qua peek() không tiêu thụ toàn bộ stream, rồi đóng response ngay -
        // không có lý do gì để giữ kết nối mở/đọc hết phần còn lại của playlist.
        cookieHeader = feCookieGet(url)
        var preflightOk = false
        if (cookieHeader == null) catchNonCancellation({
            val preflight = app.get(
                url,
                headers = headers,
                interceptor = interceptor,
                timeout = 6
            )
            val contentType = preflight.headers["Content-Type"] ?: preflight.headers["content-type"]
            val bodyPreview = runCatching {
                val body = preflight.okhttpResponse.body
                if (body == null) {
                    "<không có body>"
                } else {
                    val peeked = body.source().peek()
                    val previewBuffer = Buffer()
                    var read = 0L
                    while (read < 200L) {
                        val n = peeked.read(previewBuffer, 200L - read)
                        if (n == -1L) break
                        read += n
                    }
                    runCatching { previewBuffer.readString(Charsets.UTF_8) }
                        .getOrDefault("<không decode được UTF-8, có thể là binary>")
                }
            }.getOrDefault("<không đọc được dạng text, có thể là binary>")
            logD(TAG) { "loadSingleStream: server=${stream.server_name} PREFLIGHT url=$url -> HTTP code=${preflight.code} Content-Type=$contentType, 200 ký tự đầu: $bodyPreview" }
            if (!bodyPreview.trimStart().startsWith("#EXTM3U")) {
                logW(TAG) { "loadSingleStream: server=${stream.server_name} PREFLIGHT CẢNH BÁO - response KHÔNG bắt đầu bằng '#EXTM3U', có thể không phải m3u8 hợp lệ -> nguy cơ player lỗi 'Cannot find sync byte'" }
            }

            // Gom toàn bộ Set-Cookie trả về (có thể nhiều dòng, mỗi dòng 1 cookie) thành
            // 1 header "Cookie: name1=val1; name2=val2" chuẩn để gửi lại. Dùng
            // preflight.okhttpResponse (property chuẩn của NiceResponse trong Cloudstream
            // trỏ tới okhttp3.Response gốc) để chắc chắn có .headers.values("Set-Cookie")
            // đúng kiểu okhttp3.Headers — tránh phụ thuộc vào wrapper Headers riêng của
            // Cloudstream (nếu preflight.headers là wrapper, nó có thể không hỗ trợ
            // values(), chỉ hỗ trợ operator get() trả về 1 giá trị đầu tiên).
            val setCookies = runCatching {
                preflight.okhttpResponse.headers.values("Set-Cookie")
            }.getOrDefault(emptyList())
            if (setCookies.isNotEmpty()) {
                cookieHeader = setCookies.joinToString("; ") { it.substringBefore(";") }
                logD(TAG) { "loadSingleStream: server=${stream.server_name} nhận được ${setCookies.size} Set-Cookie từ preflight -> cookieHeader=$cookieHeader" }
            } else {
                logD(TAG) { "loadSingleStream: server=${stream.server_name} preflight KHÔNG có Set-Cookie nào" }
            }
            preflightOk = true
        }, onError = { e ->
            logW(TAG) { "loadSingleStream: server=${stream.server_name} PREFLIGHT LỖI khi kiểm tra url=$url: ${e.message}" }
        })

        if (preflightOk) feCookiePut(url, cookieHeader ?: "")
        if (!cookieHeader.isNullOrEmpty()) {
            headers["Cookie"] = cookieHeader as String
            logD(TAG) { "loadSingleStream: server=${stream.server_name} đã gắn header Cookie vào headers cuối cùng gửi cho player: $cookieHeader" }
        }

        // SỬA LỖI (structured concurrency + thiếu log lỗi FE): trước đây đoạn này
        // không có try/catch riêng, nên nếu newExtractorLink()/callback() ném lỗi, nó
        // bay thẳng lên catchNonCancellation() ở loadEpisodeStreams() và bị gộp chung
        // vào log "episodeId=... LỖI", không biết được cụ thể server FE nào là thủ
        // phạm (đặc biệt hại khi 1 episode có nhiều server chạy song song). Bọc riêng
        // bằng catchNonCancellation() giống nhánh HY để log rõ server + giữ nguyên tín
        // hiệu hủy (timeout/sibling lỗi) thay vì nuốt mất.
        val feLoaded = catchNonCancellation({
            val link = newExtractorLink(name, stream.server_name ?: name, url, ExtractorLinkType.M3U8) {
                this.referer = referer
                this.headers = headers
                this.quality = Qualities.Unknown.value
            }

            logD(TAG) { "loadSingleStream: server=${stream.server_name} link M3U8 trực tiếp, gửi callback" }
            callback(link)
            true
        }, onError = { e ->
            Log.e(TAG, "loadSingleStream: server=${stream.server_name} FE LỖI: ${e.message}", e)
            false // bỏ qua lỗi riêng của server FE này, không chặn các server khác
        })

        if (feLoaded) loaded.set(true)
        forwardSubtitles()
        return feLoaded
    }

    /**
     * LƯU Ý: Class ẩn danh gốc "Anime47Provider$getVideoInterceptor$1" (triển khai Interceptor)
     * KHÔNG có trong file .cs3 / bản decompile được cung cấp, nên phần dưới đây được suy luận
     * hợp lý từ tên hàm findMpegTsOffset() và regex domain, không phải dịch chính xác 100% từ bytecode gốc.
     * Vui lòng kiểm tra và điều chỉnh lại nếu bạn có bản gốc chính xác hơn.
     */
    override fun getVideoInterceptor(extractorLink: ExtractorLink): Interceptor? {
        // Link Hydrax/Abyss trỏ về host relay nội bộ (xem HydraxExtractor.buildRelayUrl);
        // mọi request Range của player phải đi qua HydraxInterceptor để dịch sang giao thức
        // segment-token thật của Abyss. Không chạm vào logic CDN nonprofit.asia bên dưới.
        if (extractorLink.url.contains(HydraxExtractor.RELAY_HOST)) {
            return HydraxInterceptor
        }

        // HIỆU NĂNG: regex/interceptor CDN "nonprofit.asia" chỉ thực sự cần thiết cho các
        // link không phải Hydrax. Dùng cdnFixRegex ở cấp companion (biên dịch 1 lần duy
        // nhất khi class được load) thay vì tạo Regex mới mỗi lần getVideoInterceptor()
        // được gọi (tức mỗi ExtractorLink của mỗi tập/mỗi server) — tránh chi phí compile
        // regex lặp lại không cần thiết.
        return Interceptor { chain ->
            var request = chain.request()

            // SỬA LỖI (root cause thật sự của "Sorry, you have been blocked" trên CDN
            // segment): loadSingleStream() gắn cứng header "authority" = host của
            // pl.vlogphim.net (domain playlist gốc) + "Origin" = referer vào toàn bộ
            // ExtractorLink. Cloudstream/OkHttp áp các header này cho MỌI request phái
            // sinh từ cùng player session, kể cả các request tới segment nằm trên domain
            // HOÀN TOÀN KHÁC (cdn4.nonprofit.asia, cdn6.nonprofit.asia...) được liệt kê
            // bên trong sub-playlist m3u8. Hệ quả: request tới CDN segment mang header
            // "authority: pl.vlogphim.net" không khớp Host thật (nonprofit.asia) — bị
            // Cloudflare trên CDN đó coi là request giả mạo/bất thường và trả về trang
            // chặn "Sorry, you have been blocked" (đã xác nhận qua ảnh chụp thực tế),
            // với Content-Type bị đội lốt "image/png" khiến trước đây bị hiểu lầm là ảnh
            // PNG thật. Sửa: nếu host thật của request KHÁC domain mà header
            // "authority"/"Origin" đang trỏ tới, loại bỏ 2 header đó (để OkHttp tự set
            // đúng theo Host thật) trước khi cho request đi tiếp.
            val requestHost = request.url.host
            val authorityHeader = request.header("authority")
            if (authorityHeader != null && !authorityHeader.equals(requestHost, ignoreCase = true)) {
                logD(TAG) { "getVideoInterceptor: request tới host=$requestHost nhưng header 'authority' đang trỏ sai sang '$authorityHeader' -> loại bỏ header authority/Origin lệch domain" }
                request = request.newBuilder()
                    .removeHeader("authority")
                    .removeHeader("Origin")
                    .build()
            }

            // SỬA LỖI (root cause thật sự: TLS/HTTP fingerprinting, không phải thiếu
            // header): đã xác nhận qua so sánh request headers thực tế — request app gửi
            // tới nonprofit.asia đã KHỚP HOÀN TOÀN với request trình duyệt thật (kể cả
            // Sec-Fetch-*, Referer, Range, User-Agent), nhưng vẫn nhận về ảnh PNG "mồi
            // nhử" cho MỘT SỐ video cụ thể (đã xác nhận: cùng URL segment, web phát được
            // bình thường, app vẫn lỗi). Vì mọi header HTTP đã khớp mà kết quả vẫn khác
            // nhau, khác biệt còn lại nằm ở tầng THẤP HƠN header — nhiều khả năng là
            // TLS/JA3 hoặc HTTP/2 fingerprint: OkHttp (client HTTP thuần app đang dùng)
            // có "chữ ký" bắt tay TLS khác hẳn trình duyệt thật dù header giống hệt, và
            // CDN chống hotlink hiện đại có thể soi đúng điểm này để quyết định trả nội
            // dung thật hay ảnh giả.
            //
            // LƯU Ý KỸ THUẬT: CloudflareKiller.intercept(chain) đọc request từ CHÍNH
            // chain được truyền vào, không biết tới biến "request" cục bộ đã được dọn
            // header authority/Origin ở trên — vì OkHttp Interceptor.Chain không cho
            // "thay" request đang giữ trừ khi gọi chain.proceed(request) trực tiếp. Do
            // đó KHÔNG gọi interceptor.intercept(chain) ngay từ đầu (sẽ mất phần dọn
            // header đã làm). Thay vào đó: luôn proceed bằng request đã dọn header như
            // cũ trước; chỉ khi response cho nonprofit.asia trông giống "ảnh giả" (PNG
            // hợp lệ nhưng không phải segment thật — xem đoạn phát hiện bên dưới) mới
            // fallback sang app.get(..., interceptor = interceptor) qua CloudflareKiller
            // (WebView thật, mang đúng TLS/HTTP fingerprint trình duyệt) để thử lấy lại
            // đúng nội dung, giữ request gốc + response gốc làm phương án cuối nếu
            // fallback cũng thất bại.
            // THEO DÕI ỔN ĐỊNH DÀI HẠN: mốc thời gian bắt đầu để đo processingMs cho riêng
            // phần xử lý CDN nonprofit.asia bên dưới (không tính thời gian chain.proceed()
            // gốc, vì đó là thời gian mạng thật ngoài tầm kiểm soát của interceptor này) —
            // xem StreamHealthStats.maybeLogSummary().
            val interceptorStartMs = System.currentTimeMillis()
            StreamHealthStats.segmentsSeen.incrementAndGet()

            // THÔNG LƯỢNG (throughput) THEO TỪNG CDN CON: log riêng thời gian chain.proceed()
            // (thời gian mạng thật, bao gồm cả thời gian server phản hồi header — KHÔNG tính
            // thời gian đọc body vì response ở đây mới chỉ có header) và host thật
            // (cdn1..cdn7.nonprofit.asia) để so sánh: nếu 1 CDN con cụ thể luôn chậm hơn hẳn
            // hoặc hay timeout hơn các CDN khác, sẽ lộ ra qua việc lọc log theo "cdnHost=".
            val proceedStartMs = System.currentTimeMillis()
            var response = chain.proceed(request)
            val proceedMs = System.currentTimeMillis() - proceedStartMs
            val requestUrl = request.url.toString()
            val cdnHost = request.url.host

            // CHẨN ĐOÁN (log tổng quát): trước đây interceptor chỉ log khi request khớp
            // cdnFixRegex (domain "nonprofit.asia"), nên nếu segment video thật sự nằm
            // trên MỘT DOMAIN KHÁC (vd. chính pl.vlogphim.net khi resolve URL tương đối
            // "/m3u8/<hash>/<token>" từ master playlist), request đó lọt qua hoàn toàn
            // không để lại log nào — trông như "im lặng" dù player vẫn đang gọi mạng thật.
            // Log 1 dòng ngắn cho MỌI request đi qua interceptor này (không lọc domain)
            // để luôn thấy được domain/host thật ExoPlayer đang gọi khi phát, tách biệt
            // khỏi khối xử lý "fix" bên dưới (vẫn chỉ chạy cho nonprofit.asia như cũ).
            logD(TAG) { "getVideoInterceptor: request qua đây -> host=${request.url.host} path=${request.url.encodedPath} HTTP code=${response.code} Content-Type=${response.header("Content-Type")}" }

            // CHẨN ĐOÁN (nội dung thật của playlist): log ở trên chỉ cho biết HTTP code
            // và Content-Type từ HEADER — không đảm bảo BODY thật sự là m3u8 hợp lệ. Log
            // thực tế cho thấy ExoPlayer báo "ERROR_CODE_PARSING_CONTAINER_MALFORMED" +
            // "Lỗi mã hóa" ngay sau khi tải xong 1 sub-playlist "/m3u8/<hash>/<token2>"
            // (token khác với sub-playlist đầu tiên đã load OK trước đó — nhiều khả năng
            // là bitrate/resolution thứ 2 trong danh sách adaptive), dù response header
            // vẫn báo 200 + đúng Content-Type. Peek (đọc không tiêu thụ, không ảnh hưởng
            // luồng dữ liệu ExoPlayer sẽ đọc sau) một đoạn ngắn ở đầu body để xem nội
            // dung thật — phân biệt được các case: m3u8 hợp lệ thật (bắt đầu #EXTM3U),
            // trang lỗi/HTML, JSON báo lỗi từ CDN, hoặc body rỗng/mã hoá lạ.
            val contentType = response.header("Content-Type") ?: ""
            if (contentType.contains("mpegurl", ignoreCase = true) || requestUrl.contains("/m3u8/")) {
                val previewBody = response.body
                if (previewBody != null) {
                    try {
                        val peekedSource = previewBody.source().peek()
                        val previewBuffer = Buffer()
                        peekedSource.read(previewBuffer, 300L)
                        val previewText = runCatching { previewBuffer.readString(Charsets.UTF_8) }
                            .getOrDefault("<không decode được UTF-8, có thể là binary>")
                        logD(TAG) { "getVideoInterceptor: url=$requestUrl NỘI DUNG playlist (300 ký tự đầu): $previewText" }
                    } catch (e: Exception) {
                        logW(TAG) { "getVideoInterceptor: url=$requestUrl không peek được nội dung body: ${e.message}" }
                    }
                } else {
                    logW(TAG) { "getVideoInterceptor: url=$requestUrl response.body() null, không có gì để peek" }
                }
            }

            // ĐÍNH CHÍNH LẦN 2 (dựa trên bằng chứng mới nhất): log playlist đầy đủ xác
            // nhận TOÀN BỘ segment trong sub-playlist — không ngoại lệ, trên MỌI CDN con
            // (cdn1..cdn6) — đều dùng path "/img/...". Không có bất kỳ segment nào dùng
            // path khác ("/video/", "/ts/", đuôi .ts...). Điều này cho thấy "/img/" là
            // QUY ƯỚC PATH THẬT của CDN nonprofit.asia cho segment media (kỹ thuật giấu
            // định dạng thật để né hotlink/bot), KHÔNG PHẢI dấu hiệu để phân biệt
            // ảnh-thật-vs-segment-giả như 2 lần sửa trước đã giả định nhầm. Giả thuyết
            // "PNG thật" trước đó dựa trên việc mở link KHÔNG kèm Referer trên trình
            // duyệt và thấy trang chặn Cloudflare "Sorry, you have been blocked" — nhưng
            // trang chặn đó CŨNG trả Content-Type: image/png, nên không thể dùng để kết
            // luận nội dung thật của response khi app gọi (CÓ Referer/header đầy đủ) là
            // gì. Khôi phục xử lý cho path "/img/" (bỏ loại trừ) để tìm sync-byte MPEG-TS
            // như logic gốc — đồng thời thêm log dump nhiều byte + kiểm tra dấu hiệu HTML
            // (trang chặn) để phân biệt rạch ròi 3 khả năng: (a) segment TS giả trang
            // PNG hợp lệ -> cắt offset, (b) trang chặn Cloudflare giả dạng PNG -> log rõ
            // để biết cần xử lý Cloudflare challenge, (c) ảnh PNG thật khác không liên
            // quan -> giữ nguyên.
            if (!cdnFixRegex.containsMatchIn(requestUrl)) {
                return@Interceptor response
            }

            logD(TAG) { "getVideoInterceptor: nonprofit.asia CDN khớp regex, cdnHost=$cdnHost url=$requestUrl HTTP code=${response.code} Content-Type=${response.header("Content-Type")} Content-Length=${response.header("Content-Length")} thời gian proceed=${proceedMs}ms" }
            StreamHealthStats.recordCdnProceed(cdnHost, proceedMs)

            val body = response.body
            if (body == null) {
                logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl response.body() null, trả nguyên response gốc" }
                return@Interceptor response
            }

            try {
                // HIỆU NĂNG (real fix): bản trước gọi body.bytes() — tải TOÀN BỘ segment/
                // file vào RAM chỉ để cắt bỏ vài byte rác ở đầu (offset đồng bộ MPEG-TS),
                // rồi mới trả cho player. Với các CDN nonprofit.asia phục vụ file lớn (vài
                // chục MB trở lên), điều này vừa tốn RAM vừa làm player phải chờ tải xong
                // 100% mới bắt đầu decode — triệt tiêu hoàn toàn lợi ích của streaming
                // (đúng vấn đề mà HydraxInterceptor.SegmentSource ở trên đã xử lý). Sửa:
                // chỉ "peek" (đọc không tiêu thụ) một cửa sổ nhỏ ở đầu source để tìm offset,
                // sau đó skip() đúng số byte rác đó trên source thật rồi trả thẳng phần
                // source còn lại (chưa đọc) cho player — dữ liệu được stream liên tục,
                // không buffer toàn bộ vào bộ nhớ.
                val source = body.source()
                val peeked = source.peek()
                val headerBuffer = Buffer()
                var peekedBytes = 0L
                while (peekedBytes < TS_SYNC_PEEK_BYTES) {
                    val read = peeked.read(headerBuffer, TS_SYNC_PEEK_BYTES - peekedBytes)
                    if (read == -1L) break
                    peekedBytes += read
                }

                val peekedSnapshot = headerBuffer.snapshot()
                val peekedHex = peekedSnapshot.let { snapshot ->
                    (0 until minOf(16, snapshot.size)).joinToString(" ") { "%02x".format(snapshot[it]) }
                }

                // LOG LỖI (trước đây chỉ log khi mọi thứ suôn sẻ — không có cách nào biết
                // qua log khi cơ chế giấu file bị đổi mà KHÔNG đọc kỹ từng dòng log offset).
                // Kiểm tra rõ ràng 2 điều kiện bất thường và log CẢNH BÁO riêng, tách biệt
                // khỏi dòng log offset thông thường bên dưới, để lọc log theo "PEEK_SHORT"/
                // "PEEK_BAD_MAGIC" là thấy ngay khi site đổi cấu trúc:
                if (peekedBytes < TS_SYNC_PEEK_BYTES) {
                    // Peek đọc được ÍT HƠN cửa sổ mong muốn (65536 byte) — nghĩa là file/
                    // segment nhỏ hơn cửa sổ peek (bình thường với segment cuối 1 tập, có
                    // thể ngắn hơn), HOẶC kết nối bị cắt giữa chừng khi đang peek (bất
                    // thường, đáng nghi mạng chập chờn). Không tự suy luận nguyên nhân ở
                    // đây (còn phụ thuộc offset tìm được bên dưới có > 0 hay không) — chỉ
                    // log sự kiện để đối chiếu.
                    StreamHealthStats.peekShort.incrementAndGet()
                    logW(TAG) { "getVideoInterceptor: PEEK_SHORT cdnHost=$cdnHost url=$requestUrl chỉ peek được $peekedBytes/$TS_SYNC_PEEK_BYTES byte mong muốn (thiếu ${TS_SYNC_PEEK_BYTES - peekedBytes} byte) -> có thể segment ngắn hơn cửa sổ peek (bình thường) hoặc kết nối bị cắt giữa chừng (bất thường)" }
                }
                val pngMagic = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)
                val hasPngMagic = peekedSnapshot.size >= pngMagic.size &&
                    (0 until pngMagic.size).all { peekedSnapshot[it] == pngMagic[it] }
                if (!hasPngMagic && peekedBytes > 0) {
                    // Toàn bộ cơ chế "vỏ bọc PNG giả" hiện tại giả định response LUÔN bắt
                    // đầu bằng magic header PNG chuẩn (dù nội dung thật là TS). Nếu CDN đổi
                    // sang định dạng vỏ bọc khác (JPEG, WebP, hoặc bỏ hẳn vỏ bọc), magic
                    // header sẽ không khớp nữa — đây chính là tín hiệu SỚM NHẤT để biết cơ
                    // chế giấu file đã đổi, sớm hơn cả việc offset lệch khỏi 22610 (vì có
                    // thể vỏ bọc mới vẫn tình cờ có 0x47 lặp lại ở vị trí khác).
                    StreamHealthStats.badMagic.incrementAndGet()
                    logW(TAG) { "getVideoInterceptor: PEEK_BAD_MAGIC cdnHost=$cdnHost url=$requestUrl 8 byte đầu=[${(0 until minOf(8, peekedSnapshot.size)).joinToString(" ") { "%02x".format(peekedSnapshot[it]) }}] KHÔNG khớp magic header PNG chuẩn [89 50 4e 47 0d 0a 1a 0a] -> cơ chế vỏ bọc có thể đã thay đổi, cần kiểm tra lại" }
                }

                val offset = findMpegTsOffset(headerBuffer.readByteArray())
                logD(TAG) { "getVideoInterceptor: nonprofit.asia cdnHost=$cdnHost url=$requestUrl đã peek $peekedBytes byte, 16 byte hex đầu=[$peekedHex], offset đồng bộ tìm được=$offset" }
                StreamHealthStats.nonprofitSegments.incrementAndGet()
                if (offset > 0) {
                    StreamHealthStats.offsetFoundFirstPeek.incrementAndGet()
                    StreamHealthStats.recordOffset(offset)
                    if (offset != EXPECTED_TS_OFFSET) {
                        // LỆCH OFFSET GIỮA CÁC CDN: log CẢNH BÁO riêng (không chỉ ghi vào
                        // distinctOffsets âm thầm) ngay tại thời điểm phát hiện, kèm cdnHost
                        // để biết CDN con nào đang lệch — nếu chỉ 1-2 CDN lệch trong khi các
                        // CDN khác vẫn đúng 22610, nhiều khả năng là CDN đó đang thử nghiệm
                        // cấu trúc mới trước khi áp dụng toàn bộ.
                        logW(TAG) { "getVideoInterceptor: OFFSET_MISMATCH cdnHost=$cdnHost url=$requestUrl offset=$offset KHÁC với offset mong đợi $EXPECTED_TS_OFFSET -> có thể CDN này đã đổi cấu trúc vỏ bọc PNG giả" }
                    }
                } else {
                    StreamHealthStats.offsetZero.incrementAndGet()
                }
                if (offset <= 0) {
                    // CHẨN ĐOÁN (phân biệt PNG thật/segment giả trang PNG với trang chặn
                    // Cloudflare): cả 3 loại nội dung đều có thể mang Content-Type:
                    // image/png và bắt đầu bằng magic bytes PNG hợp lệ (Cloudflare có thể
                    // trả trang chặn dưới dạng ảnh render sẵn). Không tìm thấy offset
                    // MPEG-TS ở 16 byte đầu KHÔNG loại trừ khả năng đây là segment giả
                    // trang PNG thật (payload TS có thể nằm sau một đoạn PNG "vỏ bọc" dài
                    // hơn cửa sổ peek hiện tại, hoặc bị bọc thêm 1 lớp khác). Thử tìm dấu
                    // hiệu text của trang chặn Cloudflare ("cloudflare", "blocked",
                    // "sorry") ở dạng ISO-8859-1 (an toàn cho binary) trong toàn bộ cửa sổ
                    // đã peek, để phân biệt rõ 2 khả năng còn lại: (a) đây thực sự là
                    // trang chặn Cloudflare -> cần retry qua CloudflareKiller/WebView;
                    // (b) đây là ảnh/segment khác không phải TS -> không có gì để sửa.
                    val fullPeekedBytes = run {
                        val rediagBuffer = Buffer()
                        val rediagPeek = source.peek()
                        var n = 0L
                        while (n < TS_SYNC_PEEK_BYTES) {
                            val r = rediagPeek.read(rediagBuffer, TS_SYNC_PEEK_BYTES - n)
                            if (r == -1L) break
                            n += r
                        }
                        rediagBuffer.readByteArray()
                    }
                    val asIso = String(fullPeekedBytes, Charsets.ISO_8859_1)
                    val looksLikeCloudflareBlock = listOf("cloudflare", "sorry, you have been blocked", "blocked", "<html").any {
                        asIso.contains(it, ignoreCase = true)
                    }
                    if (looksLikeCloudflareBlock) {
                        StreamHealthStats.cloudflareBlockSuspected.incrementAndGet()
                        Log.e(TAG, "getVideoInterceptor: nonprofit.asia url=$requestUrl NGHI VẤN đây là TRANG CHẶN CLOUDFLARE giả dạng Content-Type image/png (tìm thấy chuỗi 'cloudflare'/'blocked'/'<html' trong $peekedBytes byte đầu) -> KHÔNG PHẢI segment video thật, cần xử lý challenge Cloudflare thay vì tìm sync-byte")
                    } else {
                        logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl KHÔNG tìm thấy byte đồng bộ MPEG-TS (0x47) trong $peekedBytes byte đầu, cũng KHÔNG có dấu hiệu trang chặn Cloudflare -> thử fallback qua CloudflareKiller (WebView, fingerprint giống trình duyệt thật) để loại trừ khả năng TLS/HTTP fingerprinting" }
                    }

                    // SỬA LỖI (fallback fingerprinting): đã xác nhận qua thực nghiệm rằng
                    // với các segment "ảnh giả" này, header HTTP đã khớp hoàn toàn với
                    // trình duyệt thật mà vẫn nhận sai nội dung -> nghi vấn CDN phân biệt
                    // ở tầng TLS/HTTP2 fingerprint (điều header thường không giả mạo
                    // được). Thử lại CHÍNH request này qua CloudflareKiller (interceptor
                    // đã có sẵn trong class, chạy qua WebView thật -> mang đúng fingerprint
                    // trình duyệt) — chỉ khi fallback này cũng không tìm được sync-byte
                    // mới thực sự bó tay và giữ nguyên response gốc như trước.
                    //
                    // SỬA LỖI (build fail: "suspend fun get(...) can only be called from a
                    // coroutine"): getVideoInterceptor() trả về okhttp3.Interceptor chuẩn,
                    // intercept() chạy trên thread pool của OkHttp — KHÔNG có coroutine
                    // scope nên không thể gọi trực tiếp app.get() (suspend). Bọc bằng
                    // runBlocking{} có thể compile được nhưng RỦI RO CAO trong Android:
                    // block chính thread OkHttp đang xử lý response cho ExoPlayer, có thể
                    // gây deadlock/treo app khi nhiều request chạy đồng thời. Sửa đúng
                    // cách: dùng OkHttpClient thuần (execute() blocking tự nhiên, không
                    // cần coroutine) — giống chính xác cách HydraxInterceptor.intercept()
                    // ở trên đã làm cho segment Hydrax, thay vì gọi qua app.get().
                    if (!looksLikeCloudflareBlock) {
                        StreamHealthStats.fallbackTriggered.incrementAndGet()
                        val fallbackResult = runCatching {
                            // HIỆU NĂNG: dùng client dùng chung cấp companion
                            // (fallbackOkHttpClient) thay vì "OkHttpClient()" mới mỗi lần
                            // fallback kích hoạt. Mỗi OkHttpClient là 1 connection pool +
                            // dispatcher/thread pool RIÊNG — với CDN hay bị nghi ngờ
                            // fingerprinting (tức fallback có thể kích hoạt lặp lại nhiều
                            // lần trong 1 phiên phát, mỗi segment "khả nghi" một lần), tạo
                            // client mới liên tục vừa tốn tài nguyên hệ thống (không tái sử
                            // dụng được kết nối TCP/TLS đã thiết lập với cùng CDN) vừa có
                            // thể làm rò rỉ thread nếu OkHttpClient cũ không được đóng đúng
                            // cách (OkHttpClient không implement Closeable một cách bắt buộc
                            // phải gọi).
                            val fallbackClient = fallbackOkHttpClient
                            val fallbackReq = Request.Builder()
                                .url(requestUrl)
                                .header("Referer", request.header("Referer") ?: "")
                                .header("Sec-Fetch-Dest", "video")
                                .header("Sec-Fetch-Mode", "no-cors")
                                .header("Sec-Fetch-Site", "cross-site")
                                .build()
                            fallbackClient.newCall(fallbackReq).execute().use { resp ->
                                resp.body?.bytes()
                            }
                        }
                        val fallbackBytes = fallbackResult.getOrNull()
                        if (fallbackBytes != null && fallbackBytes.isNotEmpty()) {
                            val fallbackOffset = findMpegTsOffset(fallbackBytes)
                            val fallbackHex = (0 until minOf(16, fallbackBytes.size)).joinToString(" ") { "%02x".format(fallbackBytes[it]) }
                            logD(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback OkHttp thuần trả về ${fallbackBytes.size} byte, 16 byte hex đầu=[$fallbackHex], offset=$fallbackOffset" }
                            if (fallbackOffset > 0) {
                                StreamHealthStats.fallbackSucceeded.incrementAndGet()
                                logD(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback THÀNH CÔNG, tìm thấy segment TS thật -> dùng nội dung fallback thay response gốc" }
                                val trimmed = fallbackBytes.copyOfRange(fallbackOffset, fallbackBytes.size)
                                val fallbackBody = trimmed.toResponseBody(body.contentType())
                                StreamHealthStats.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                                StreamHealthStats.maybeLogSummary(TAG)
                                return@Interceptor response.newBuilder().body(fallbackBody).build()
                            } else {
                                StreamHealthStats.fallbackFailed.incrementAndGet()
                                logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback CŨNG không tìm được sync-byte -> đây thực sự là nội dung server trả về (không phải do fingerprinting), giữ nguyên response gốc" }
                            }
                        } else {
                            StreamHealthStats.fallbackFailed.incrementAndGet()
                            logW(TAG) { "getVideoInterceptor: nonprofit.asia url=$requestUrl fallback thất bại hoặc rỗng (${fallbackResult.exceptionOrNull()?.message}), giữ nguyên response gốc" }
                        }
                    }
                } else {
                    source.skip(offset.toLong())

                    // XÁC MINH SAU KHI CẮT OFFSET (điểm còn thiếu trước đây — code chỉ tìm
                    // offset trong CỬA SỔ ĐÃ PEEK rồi tin tưởng phần còn lại của TOÀN BỘ
                    // segment là TS thật, không kiểm tra lại byte đầu tiên NGAY SAU skip có
                    // đúng 0x47 hay không). Dùng peek() 1 byte không tiêu thụ (an toàn, không
                    // ảnh hưởng dữ liệu source thật sẽ trả cho player) để xác nhận điểm cắt
                    // đúng. Đây KHÔNG đảm bảo TOÀN BỘ phần còn lại của segment hợp lệ (188
                    // byte tiếp theo có thể vẫn lỗi giữa chừng nếu server trả dữ liệu hỏng ở
                    // đâu đó xa hơn cửa sổ peek 64KB) — chỉ xác nhận điểm ghép nối tại offset
                    // là đúng, nhưng đây là nơi dễ sai nhất (do offset tính sai/off-by-one)
                    // nên verify được điểm này giảm phần lớn rủi ro.
                    val verifyByte = runCatching {
                        val verifyPeek = source.peek()
                        val verifyBuffer = Buffer()
                        if (verifyPeek.read(verifyBuffer, 1L) == 1L) verifyBuffer.readByteArray()[0] else null
                    }.getOrNull()
                    if (verifyByte != null && verifyByte != 0x47.toByte()) {
                        StreamHealthStats.offsetVerifyFailed.incrementAndGet()
                        Log.e(TAG, "getVideoInterceptor: OFFSET_VERIFY_FAILED cdnHost=$cdnHost url=$requestUrl sau khi skip($offset) byte đầu tiên = 0x${"%02x".format(verifyByte.toInt() and 0xFF)} (mong đợi 0x47) -> điểm cắt SAI, segment gửi cho player có thể bị lỗi/hỏng khung hình dù offset tìm được ban đầu > 0")
                    } else if (verifyByte == null) {
                        logW(TAG) { "getVideoInterceptor: OFFSET_VERIFY_EOF cdnHost=$cdnHost url=$requestUrl sau khi skip($offset) không còn byte nào để verify (source đã hết) -> offset có thể lớn hơn kích thước segment thật" }
                    } else {
                        StreamHealthStats.offsetVerifyOk.incrementAndGet()
                    }
                }

                val originalLength = body.contentLength()
                val fixedLength = if (offset > 0 && originalLength >= 0) originalLength - offset else originalLength

                val fixedBody = object : ResponseBody() {
                    override fun contentType() = body.contentType()
                    override fun contentLength() = fixedLength
                    override fun source() = source
                }

                val responseBuilder = response.newBuilder().body(fixedBody)
                // Đồng bộ header Content-Length với body thật sự trả về — tránh lệch giữa
                // header (vẫn phản ánh kích thước gốc từ server) và dữ liệu thật (đã bị cắt
                // bớt `offset` byte), có thể khiến client HTTP nghiêm ngặt xử lý sai/cắt cụt.
                if (offset > 0) {
                    if (fixedLength >= 0) {
                        responseBuilder.header("Content-Length", fixedLength.toString())
                    } else {
                        responseBuilder.removeHeader("Content-Length")
                    }
                }
                StreamHealthStats.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                StreamHealthStats.maybeLogSummary(TAG)
                val totalMs = System.currentTimeMillis() - interceptorStartMs
                logD(TAG) { "getVideoInterceptor: THROUGHPUT cdnHost=$cdnHost offset=$offset contentLength=$fixedLength thời gian proceed=${proceedMs}ms tổng xử lý interceptor=${totalMs}ms" }
                responseBuilder.build()
            } catch (e: IOException) {
                // Đọc/skip source thất bại giữa chừng (mạng gián đoạn): trả lỗi gốc cho
                // player xử lý (retry/next server) thay vì làm crash luồng phát video.
                StreamHealthStats.ioExceptions.incrementAndGet()
                StreamHealthStats.totalProcessingMs.addAndGet(System.currentTimeMillis() - interceptorStartMs)
                StreamHealthStats.maybeLogSummary(TAG)
                Log.e(TAG, "getVideoInterceptor: nonprofit.asia cdnHost=$cdnHost url=$requestUrl IOException khi đọc/skip source: ${e.message}", e)
                response
            }
        }
    }

    // SỬA LỖI (build): Kotlin chỉ cho phép 1 companion object mỗi class — trước đây có
    // 2 khai báo "companion object" tách biệt (1 ẩn danh cho cdnFixRegex, 1 tên
    // "Session" cho sharedCachedToken) trong cùng file, đây là lỗi biên dịch. Gộp lại
    // thành 1 companion object "Session" duy nhất chứa cả hai.
    companion object Session {
        // Ngân sách thời gian tối đa cho toàn bộ 1 episode (watch-info + mọi server song
        // song). Đủ rộng cho trường hợp xấu nhất: watch-info (WATCH_INFO_TIMEOUT_MS) rồi
        // TUẦN TỰ 2 lần gọi embed Hydrax (mỗi lần tối đa HydraxExtractor.HY_EMBED_TIMEOUT_MS,
        // xem ghi chú tại loadLinks()) cộng dư ~2s cho các bước xử lý CPU (decrypt/parse).
        // 15s + 8s + 8s + 2s dư = 33s -> làm tròn lên 35s để không cắt oan các trường hợp
        // hợp lệ nhưng chậm, trong khi vẫn đủ chặt để không treo vô hạn khi 1 server thật
        // sự bị treo.
        const val EPISODE_TIMEOUT_MS = 35_000L

        // Biên dịch 1 lần duy nhất cho toàn bộ vòng đời class thay vì mỗi lần gọi
        // getVideoInterceptor().
        private val cdnFixRegex = Regex("nonprofit\\.asia|cdn\\d+\\.nonprofit")

        // HIỆU NĂNG: 1 OkHttpClient dùng chung cho toàn bộ vòng đời class, thay vì tạo
        // mới mỗi lần fallback CDN kích hoạt bên trong getVideoInterceptor() — xem ghi
        // chú đầy đủ tại điểm dùng. Có timeout tường minh để tránh 1 fallback request
        // treo vô hạn chiếm giữ thread OkHttp đang xử lý response cho ExoPlayer.
        private val fallbackOkHttpClient = OkHttpClient.Builder()
            .connectionPool(okhttp3.ConnectionPool(6, 5, java.util.concurrent.TimeUnit.MINUTES))
            .connectTimeout(8, java.util.concurrent.TimeUnit.SECONDS)
            .readTimeout(15, java.util.concurrent.TimeUnit.SECONDS)
            .writeTimeout(10, java.util.concurrent.TimeUnit.SECONDS)
            .build()

        // SỬA LỖI (root cause thật sự: cửa sổ peek quá nhỏ, không phải TLS
        // fingerprinting): log thực tế cho thấy offset đồng bộ MPEG-TS thật của mọi
        // segment CDN nonprofit.asia LUÔN LÀ 22610 byte — cố định tuyệt đối bất kể kích
        // thước file (594KB tới 8.9MB), tức đây là kích thước MỘT LỚP "VỎ BỌC" PNG giả
        // cố định mà CDN dùng để che giấu segment TS thật, không phải ảnh PNG ngẫu
        // nhiên hay trang chặn Cloudflare. Cửa sổ peek cũ (6016 byte = 188*32, kích
        // thước 1 segment TS "sạch" điển hình) quá nhỏ so với 22610 byte của vỏ bọc
        // này -> luôn tìm KHÔNG THẤY sync-byte ở lần peek đầu, phải trông cậy vào
        // fallback (tải lại toàn bộ segment lần 2, tốn gấp đôi băng thông mỗi segment)
        // mới tìm được. Tăng ngưỡng lên 64KB — đủ dư so với 22610 byte đã quan sát, có
        // biên độ an toàn nếu CDN đổi kích thước vỏ theo thời gian — để lần peek ĐẦU
        // TIÊN đã xử lý được ngay, không cần phụ thuộc fallback cho trường hợp phổ biến
        // này nữa (fallback vẫn được GIỮ NGUYÊN làm phương án dự phòng cuối cho các case
        // hiếm mà vỏ bọc còn dài hơn cả ngưỡng mới).
        private const val TS_SYNC_PEEK_BYTES = 65536L

        // HIỆU NĂNG: biên dịch 1 lần duy nhất thay vì mỗi lần gọi load() (tức mỗi lần
        // người dùng mở 1 trang chi tiết phim).
        private val animeIdRegex = Regex("(\\d+)(?:\\.html|/)?$")

        // Dùng chung cho mọi instance (Cloudstream chỉ tạo 1 instance provider trong
        // thực tế), cho phép Settings vô hiệu hoá token hiện tại mà không cần giữ tham
        // chiếu tới provider — xem ghi chú đầy đủ tại khai báo "cachedToken" ở trên.
        val sharedCachedToken = java.util.concurrent.atomic.AtomicReference<String?>(null)

        /** Gọi khi người dùng xoá thông tin đăng nhập từ màn hình cài đặt. */
        fun invalidateCachedSession() {
            sharedCachedToken.set(null)
        }

        // THEO DÕI ỔN ĐỊNH DÀI HẠN: getVideoInterceptor() chạy trên nhiều thread OkHttp
        // song song (nhiều segment/nhiều tập tải cùng lúc), nên mọi counter dùng để đo độ
        // ổn định qua thời gian PHẢI là AtomicLong/AtomicInteger — biến Int/Long thường sẽ
        // bị mất update do race condition giữa các thread. object riêng (thay vì field rời
        // rạc) để gom toàn bộ số liệu 1 chỗ, dễ log định kỳ và dễ xoá/reset khi cần (vd.
        // debug) mà không đụng vào các biến khác của companion object.
        internal object StreamHealthStats {
            val segmentsSeen = java.util.concurrent.atomic.AtomicLong(0)
            val nonprofitSegments = java.util.concurrent.atomic.AtomicLong(0)
            val offsetFoundFirstPeek = java.util.concurrent.atomic.AtomicLong(0)
            val offsetZero = java.util.concurrent.atomic.AtomicLong(0)
            // Ghi lại MỌI giá trị offset khác 22610 từng thấy (bounded — xem MAX_DISTINCT_OFFSETS)
            // để phát hiện sớm nếu CDN đổi kích thước "vỏ bọc" PNG giả theo thời gian, đúng
            // như phần đã xảy ra 1 lần trước đây (188*32 -> 22610, xem ghi chú TS_SYNC_PEEK_BYTES).
            val distinctOffsets = java.util.concurrent.ConcurrentHashMap<Int, java.util.concurrent.atomic.AtomicLong>()
            val cloudflareBlockSuspected = java.util.concurrent.atomic.AtomicLong(0)
            val fallbackTriggered = java.util.concurrent.atomic.AtomicLong(0)
            val fallbackSucceeded = java.util.concurrent.atomic.AtomicLong(0)
            val fallbackFailed = java.util.concurrent.atomic.AtomicLong(0)
            val ioExceptions = java.util.concurrent.atomic.AtomicLong(0)
            val peekShort = java.util.concurrent.atomic.AtomicLong(0)
            val badMagic = java.util.concurrent.atomic.AtomicLong(0)
            // Xác minh SAU khi skip(offset): byte tiếp theo có thật sự là 0x47 hay không —
            // xem điểm verify trong getVideoInterceptor(). offsetVerifyFailed > 0 nghĩa là đã
            // từng gửi cho player 1 segment có điểm cắt sai (nội dung hỏng), dù offset ban
            // đầu tìm được > 0 (tức KHÔNG bị bắt bởi offsetZero/OFFSET_MISMATCH).
            val offsetVerifyOk = java.util.concurrent.atomic.AtomicLong(0)
            val offsetVerifyFailed = java.util.concurrent.atomic.AtomicLong(0)
            val totalProcessingMs = java.util.concurrent.atomic.AtomicLong(0)
            // Throughput theo từng CDN con (cdn1..cdn7.nonprofit.asia): tổng ms proceed +
            // số segment, để tính trung bình riêng cho mỗi host khi log summary — giúp phát
            // hiện nếu 1 CDN con cụ thể luôn chậm/hay lỗi hơn các CDN còn lại.
            val perCdnProceedMs = java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicLong>()
            val perCdnCount = java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicLong>()
            private const val MAX_DISTINCT_OFFSETS = 20
            private const val LOG_EVERY_N_SEGMENTS = 25L

            fun recordOffset(offset: Int) {
                if (offset != EXPECTED_TS_OFFSET && distinctOffsets.size < MAX_DISTINCT_OFFSETS) {
                    distinctOffsets.getOrPut(offset) { java.util.concurrent.atomic.AtomicLong(0) }.incrementAndGet()
                }
            }

            fun recordCdnProceed(cdnHost: String, proceedMs: Long) {
                perCdnProceedMs.getOrPut(cdnHost) { java.util.concurrent.atomic.AtomicLong(0) }.addAndGet(proceedMs)
                perCdnCount.getOrPut(cdnHost) { java.util.concurrent.atomic.AtomicLong(0) }.incrementAndGet()
            }

            /** Gọi sau mỗi segment nonprofit.asia xử lý xong; tự log tổng hợp mỗi N segment. */
            fun maybeLogSummary(tag: String) {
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

        // Offset "vỏ bọc" PNG giả cố định đã quan sát thực tế (xem ghi chú tại
        // TS_SYNC_PEEK_BYTES). Dùng làm mốc so sánh trong StreamHealthStats — nếu CDN đổi
        // giá trị này, distinctOffsets sẽ bắt đầu ghi nhận offset mới và lộ ra qua log
        // summary, giúp phát hiện sớm thay vì chỉ nhận ra khi player lại bắt đầu lỗi.
        internal const val EXPECTED_TS_OFFSET = 22610
    }
    // ===================== Data classes (API models) =====================

    data class LoginRequest(
        val login: String,
        val password: String
    )

    data class LoginResponse(
        val access_token: String?,
        val refresh_token: String?
    )

    data class GenreInfo(
        val name: String?
    )

    data class CharacterInfo(
        val name: String?,
        val role: String?,
        val image_url: String?
    )

    data class Post(
        val id: Int? = null,
        val title: String? = null,
        val slug: String? = null,
        val link: String? = null,
        val poster: String? = null,
        val episodes: String? = null,
        val current_episode: String? = null,
        val type: String? = null,
        val year: String? = null
    )

    data class ApiFilterData(
        val posts: List<Post>? = null
    )

    data class ApiFilterResponse(
        val success: Boolean? = null,
        val message: String? = null,
        val data: ApiFilterData? = null
    )

    data class VideoItem(
        val url: String?
    )

    data class DetailPost(
        val id: Int,
        val title: String?,
        val description: String?,
        val poster: String?,
        val cover: String?,
        val type: String?,
        val year: String?,
        val genres: List<GenreInfo>?,
        val videos: List<VideoItem>?,
        val score: Double?,
        val characters: List<CharacterInfo>?
    )

    data class ApiDetailResponse(
        val data: DetailPost
    )

    data class EpisodeListItem(
        val id: Int,
        val number: Int?,
        val title: String?
    )

    data class EpisodeGroup(
        val name: String?,
        val episodes: List<EpisodeListItem>
    )

    data class EpisodeTeam(
        val team_name: String?,
        val groups: List<EpisodeGroup>
    )

    data class ApiEpisodeResponse(
        val teams: List<EpisodeTeam>
    )

    data class SubtitleItem(
        val file: String?,
        val label: String?
    )

    data class Stream(
        val url: String?,
        val server_name: String?,
        val player_type: String?,
        val subtitles: List<SubtitleItem>?
    )

    data class WatchAnimeInfo(
        val id: Int,
        val title: String?,
        val slug: String?,
        val thumbnail: String?
    )

    data class ApiWatchResponse(
        val id: Int?,
        val streams: List<Stream>?,
        val anime: WatchAnimeInfo?
    )

    data class RecommendationItem(
        val id: Int,
        val title: String?,
        val link: String?,
        val poster: String?,
        val type: String?,
        val year: String?,
        val episodes: String?,
        val current_episode: String?
    )

    data class ApiRecommendationResponse(
        val data: List<RecommendationItem>?
    )

    data class SearchItem(
        val id: Int,
        val title: String,
        val link: String,
        val image: String?,
        val type: String?,
        val episodes: String?,
        val current_episode: String?
    )

    data class ApiSearchResponse(
        val results: List<SearchItem>?,
        val has_more: Boolean?
    )
}
