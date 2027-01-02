// build.gradle.kts mẫu — dựa theo cấu trúc chuẩn của một CloudStream provider plugin.
// File này KHÔNG được trích xuất từ .cs3 gốc (file .cs3 chỉ chứa .dex đã biên dịch),
// mà được viết lại theo template phổ biến của các plugin CloudStream khác để bạn có thể
// build lại project. Hãy đối chiếu với repo mẫu (ví dụ CloudstreamExtensions) và điều
// chỉnh version/dependency nếu cần.

version = 24 // Deep bug audit & fixes (atomic SegmentSource/FeSegmentSource close, prefetch failover retry on IOException, feVideoInterceptor mid-skip IOException close+rethrow, non-2xx API cache guard, /auth/login response close, timeout-safe MP4 detect, same-playlist warmUp cancellation on seek, redirect-safe playlist index, fractional episode/score resilience), TCL 2.4GB TV real /proc/meminfo RAM+zRAM calibration, strict HY-first server priority ordering, and FE multi-quality splitting matching HY

cloudstream {
    // Mô tả hiển thị trong app CloudStream
    language = "vi"
    description = "Anime47 - Xem anime vietsub/thuyết minh"
    authors = listOf("H4RS")

    /**
     * Trạng thái:
     * 0: Xuống cấp/Không hoạt động
     * 1: Ổn định
     * 2: Đang phát triển/Beta
     * 3: Chỉ dành cho mạng nội bộ (localhost)
     */
    status = 1

    tvTypes = listOf("Anime", "Cartoon")

    iconUrl = "https://anime47.best/favicon.ico"
}

android {
    defaultConfig {
        minSdk = 21
    }
    testOptions {
        unitTests.isReturnDefaultValues = true
    }
}

dependencies {
       implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
       implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.11.0")
       implementation("androidx.preference:preference-ktx:1.2.1")
       implementation("androidx.appcompat:appcompat:1.7.1")
       implementation("androidx.fragment:fragment-ktx:1.8.9")

       // Unit test cho các hàm logic thuần (vd. findMpegTsOffset) — xem
       // src/test/kotlin/recloudstream/Anime47ProviderTest.kt. Nếu Anime47Provider()
       // không khởi tạo được trong JVM test thuần do phụ thuộc android.util.Log/Context,
       // cân nhắc thêm testImplementation("org.robolectric:robolectric:4.11.1") — xem ghi
       // chú "MOCKING ANDROID" ở cuối file test.
       testImplementation("junit:junit:4.13.2")
}
