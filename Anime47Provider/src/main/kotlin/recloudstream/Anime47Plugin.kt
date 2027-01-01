package recloudstream

import android.content.ComponentCallbacks2
import android.content.Context
import android.content.res.Configuration
import android.widget.Toast
import androidx.appcompat.app.AppCompatActivity
import com.lagradost.cloudstream3.plugins.CloudstreamPlugin
import com.lagradost.cloudstream3.plugins.Plugin

@CloudstreamPlugin
class Anime47Plugin : Plugin() {

    private var appContext: Context? = null
    private var memoryCallbacks: ComponentCallbacks2? = null
    private var activeProvider: Anime47Provider? = null

    override fun load(context: Context) {
        // Trực tiếp khởi tạo và đăng ký API
        val provider = Anime47Provider()
        activeProvider = provider
        registerMainAPI(provider)

        // Hook Android OS ComponentCallbacks2 so 2.8 GB TV / low-RAM devices gracefully shed
        // spare segment pools & excess LRU buffers before LMKD kills backgrounded CloudStream.
        val appCtx = context.applicationContext ?: context
        if (memoryCallbacks == null) {
            val cb = object : ComponentCallbacks2 {
                override fun onTrimMemory(level: Int) {
                    val retain = MemoryPressureGuard.trimRatioForSystemLevel(level) ?: return
                    HydraxInterceptor.trimMemory(retain)
                    FeHlsEngine.trimMemory(retain)
                    Anime47Provider.trimMemory(retain)
                }

                override fun onConfigurationChanged(newConfig: Configuration) = Unit

                @Deprecated("Deprecated in Java")
                override fun onLowMemory() {
                    HydraxInterceptor.trimMemory(0.0)
                    FeHlsEngine.trimMemory(0.0)
                    Anime47Provider.trimMemory(0.0)
                }
            }
            appContext = appCtx
            memoryCallbacks = cb
            runCatching { appCtx.registerComponentCallbacks(cb) }
        }

        // Cài đặt setting
        this.openSettings = { ctx ->
            val activity = ctx as? AppCompatActivity
            if (activity != null && !activity.isFinishing && !activity.isDestroyed) {
                val fm = activity.supportFragmentManager
                if (!fm.isStateSaved && fm.findFragmentByTag("Anime47Settings") == null) {
                    Anime47SettingsDialog().show(fm, "Anime47Settings")
                }
            } else {
                Toast.makeText(ctx, "Lỗi: Không thể khởi tạo giao diện cài đặt", Toast.LENGTH_SHORT).show()
            }
        }
    }

    override fun beforeUnload() {
        val cb = memoryCallbacks
        val ctx = appContext
        val prov = activeProvider
        memoryCallbacks = null
        appContext = null
        activeProvider = null
        if (cb != null && ctx != null) {
            runCatching { ctx.unregisterComponentCallbacks(cb) }
        }
        prov?.close()
        Anime47Provider.trimMemory(0.0)
        Anime47Provider.evictIdleConnectionsIfInitialized()
        HydraxInterceptor.clearCacheIfNonEmpty()
        HydraxInterceptor.evictIdleConnectionsIfInitialized()
        FeHlsEngine.clearAll()
        FeHlsEngine.evictIdleConnectionsIfInitialized()
    }
}
