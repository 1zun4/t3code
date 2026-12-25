package net.ccbluex.izunacode

import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.Intent.FLAG_ACTIVITY_CLEAR_TOP
import android.content.Intent.FLAG_ACTIVITY_LAUNCHED_FROM_HISTORY
import android.content.Intent.FLAG_ACTIVITY_NEW_DOCUMENT
import android.content.Intent.FLAG_ACTIVITY_NEW_TASK
import android.net.Uri
import android.os.Bundle
import androidx.browser.customtabs.CustomTabsCallback
import androidx.browser.trusted.TrustedWebActivityIntent
import androidx.browser.trusted.TrustedWebActivityIntentBuilder.EXTRA_SHARE_TARGET
import androidx.browser.trusted.sharing.ShareTarget
import androidx.core.content.edit
import androidx.core.net.toUri
import com.google.androidbrowserhelper.trusted.LauncherActivity
import com.google.androidbrowserhelper.trusted.SessionStore
import com.google.androidbrowserhelper.trusted.SharedPreferencesTokenStore
import com.google.androidbrowserhelper.trusted.TwaLauncher

private const val ADDRESS = "address"

internal var Context.server: String?
    get() = getSharedPreferences("server", Context.MODE_PRIVATE).getString("server", null)
    set(value) = getSharedPreferences("server", Context.MODE_PRIVATE).edit { putString("server", value) }

internal fun Context.open(link: PairingLink) {
    server = link.server
    startActivity(
        Intent.makeRestartActivityTask(ComponentName(this, MainActivity::class.java)).putExtra(ADDRESS, link.address),
    )
}

class MainActivity : LauncherActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        when {
            intent.flags and FLAG_ACTIVITY_LAUNCHED_FROM_HISTORY != 0 ->
                intent = Intent(Intent.ACTION_MAIN).addFlags(FLAG_ACTIVITY_NEW_TASK)
            intent.flags and FLAG_ACTIVITY_NEW_DOCUMENT != 0 ->
                intent.addFlags(FLAG_ACTIVITY_NEW_TASK).removeFlags(FLAG_ACTIVITY_NEW_DOCUMENT)
            else -> intent.addFlags(FLAG_ACTIVITY_CLEAR_TOP)
        }
        intent.getStringExtra(ADDRESS)?.let { intent.data = it.toUri() }
        super.onCreate(savedInstanceState)
        if (isFinishing || shouldLaunchImmediately()) return
        if (server == null) startActivity(Intent(this, ServerActivity::class.java))
        finish()
    }

    override fun shouldLaunchImmediately() = server != null && (isTaskRoot || intent.action != Intent.ACTION_MAIN)

    override fun getLaunchingUrl(): Uri = intent.data?.takeIf(::isTrustedIntentUrl) ?: server.orEmpty().toUri()

    override fun isTrustedIntentUrl(uri: Uri?) = "$uri/".startsWith("$server/")

    override fun getCustomTabsCallback() = CustomTabsCallback()

    override fun createTwaLauncher(): TwaLauncher =
        object : TwaLauncher(this, null, SessionStore.makeSessionId(taskId), SharedPreferencesTokenStore(this)) {
            override fun onPrepareIntent(intent: TrustedWebActivityIntent) = intent.apply {
                this.intent.getBundleExtra(EXTRA_SHARE_TARGET)?.putString(ShareTarget.KEY_ACTION, "$server/share")
            }
        }
}
