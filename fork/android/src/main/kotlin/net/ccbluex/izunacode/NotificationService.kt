package net.ccbluex.izunacode

import android.Manifest
import android.app.Notification
import androidx.annotation.RequiresPermission
import com.google.androidbrowserhelper.trusted.DelegationService

class NotificationService : DelegationService() {
    @RequiresPermission(Manifest.permission.POST_NOTIFICATIONS)
    override fun onNotifyNotificationWithChannel(
        platformTag: String,
        platformId: Int,
        notification: Notification,
        channelName: String,
    ): Boolean {
        notification.extras.remove(Notification.EXTRA_SUB_TEXT)
        notification.publicVersion = null
        return super.onNotifyNotificationWithChannel(platformTag, platformId, notification, channelName)
    }
}
