package net.ccbluex.izunacode

import android.Manifest
import android.app.Notification
import android.os.Bundle
import androidx.annotation.RequiresPermission
import androidx.browser.trusted.TrustedWebActivityCallbackRemote
import com.google.androidbrowserhelper.trusted.DelegationService
import com.google.androidbrowserhelper.trusted.PermissionStatus

class NotificationService : DelegationService() {
    override fun onExtraCommand(commandName: String, args: Bundle, callback: TrustedWebActivityCallbackRemote?): Bundle? {
        val answer = super.onExtraCommand(commandName, args, callback)
        if (answer?.getInt("permissionStatus") == PermissionStatus.BLOCK) answer.putInt("permissionStatus", PermissionStatus.ASK)
        return answer
    }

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
