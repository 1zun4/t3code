package net.ccbluex.izunacode

import android.Manifest
import android.app.Activity
import android.app.NotificationManager
import android.os.Bundle
import android.os.Message
import android.os.Messenger
import android.os.RemoteException
import androidx.core.content.IntentCompat
import com.google.androidbrowserhelper.trusted.PermissionStatus

class PermissionActivity : Activity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        if (savedInstanceState == null) requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), 0)
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<String>, grantResults: IntArray) {
        val enabled = getSystemService(NotificationManager::class.java).areNotificationsEnabled()
        val answer = Message.obtain()
        answer.data.putInt("permissionStatus", if (enabled) PermissionStatus.ALLOW else PermissionStatus.ASK)
        try {
            IntentCompat.getParcelableExtra(intent, "messenger", Messenger::class.java)?.send(answer)
        } catch (_: RemoteException) {
        }
        finish()
    }
}
