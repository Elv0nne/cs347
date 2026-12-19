package recloudstream

import android.os.Bundle
import android.view.LayoutInflater
import android.view.View
import android.view.ViewGroup
import android.widget.FrameLayout
import androidx.fragment.app.DialogFragment
import kotlin.math.min

class Anime47SettingsDialog : DialogFragment() {

    private var containerId: Int = View.NO_ID

    override fun onCreateView(
        inflater: LayoutInflater,
        container: ViewGroup?,
        savedInstanceState: Bundle?
    ): View {
        containerId = savedInstanceState?.getInt(KEY_CONTAINER_ID, View.NO_ID) ?: View.NO_ID
        if (containerId == View.NO_ID) {
            containerId = View.generateViewId()
        }

        val frameLayout = FrameLayout(requireContext()).apply {
            id = containerId
            val paddingPx = (8 * resources.displayMetrics.density).toInt()
            setPadding(paddingPx, paddingPx, paddingPx, paddingPx)
            layoutParams = FrameLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.WRAP_CONTENT
            )
        }

        if (savedInstanceState == null) {
            childFragmentManager.beginTransaction()
                .replace(containerId, Anime47SettingsFragment())
                .commit()
        }

        return frameLayout
    }

    override fun onSaveInstanceState(outState: Bundle) {
        super.onSaveInstanceState(outState)
        outState.putInt(KEY_CONTAINER_ID, containerId)
    }

    companion object {
        private const val KEY_CONTAINER_ID = "anime47_settings_container_id"
    }

    override fun onStart() {
        super.onStart()
        val window = dialog?.window ?: return

        val metrics = resources.displayMetrics
        val desiredWidth = (340 * metrics.density).toInt()
        val maxWidth = (metrics.widthPixels * 0.85).toInt()
        val width = min(desiredWidth, maxWidth)

        window.setLayout(width, ViewGroup.LayoutParams.WRAP_CONTENT)
        window.setGravity(android.view.Gravity.CENTER)
        window.setBackgroundDrawableResource(android.R.color.transparent)
    }
}
