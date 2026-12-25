package net.ccbluex.izunacode

import android.app.Activity
import android.os.Bundle
import android.view.View
import android.view.inputmethod.InputMethodManager
import android.widget.Button
import android.widget.EditText
import android.widget.TextView
import com.google.android.gms.common.ConnectionResult
import com.google.android.gms.common.GoogleApiAvailability
import com.google.android.gms.common.moduleinstall.ModuleInstall
import com.google.android.gms.common.moduleinstall.ModuleInstallRequest
import com.google.mlkit.common.MlKitException
import com.google.mlkit.vision.barcode.common.Barcode
import com.google.mlkit.vision.codescanner.GmsBarcodeScannerOptions
import com.google.mlkit.vision.codescanner.GmsBarcodeScanning
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import kotlin.concurrent.thread

class ServerActivity : Activity() {
    private val message by lazy { findViewById<TextView>(R.id.message) }
    private val button by lazy { findViewById<Button>(R.id.connect) }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.server)
        val link = findViewById<EditText>(R.id.link)
        button.setOnClickListener { connect(link.text.toString()) }
        link.setOnEditorActionListener { _, _, _ -> button.callOnClick() }
        if (GoogleApiAvailability.getInstance().isGooglePlayServicesAvailable(this) == ConnectionResult.SUCCESS) {
            offerScanner(findViewById(R.id.scan))
        }
    }

    private fun offerScanner(scan: Button) {
        val scanner = GmsBarcodeScanning.getClient(
            this,
            GmsBarcodeScannerOptions.Builder().setBarcodeFormats(Barcode.FORMAT_QR_CODE).enableAutoZoom().build(),
        )
        ModuleInstall.getClient(this).installModules(ModuleInstallRequest.newBuilder().addApi(scanner).build())
        scan.visibility = View.VISIBLE
        scan.setOnClickListener {
            scanner.startScan()
                .addOnSuccessListener { connect(it.rawValue.orEmpty()) }
                .addOnFailureListener {
                    val loading = (it as? MlKitException)?.errorCode == MlKitException.CODE_SCANNER_UNAVAILABLE
                    message.text = if (loading) getString(R.string.scanner_loading) else it.localizedMessage
                }
        }
    }

    private fun connect(text: String) {
        if (!button.isEnabled) return
        getSystemService(InputMethodManager::class.java).hideSoftInputFromWindow(button.windowToken, 0)
        val link = pairingLink(text)
        if (link == null) {
            message.setText(R.string.no_address)
            return
        }
        message.setText(R.string.connecting)
        button.isEnabled = false
        thread {
            val problem = problem(link.server)
            runOnUiThread {
                button.isEnabled = true
                if (isDestroyed) return@runOnUiThread
                if (problem == null) open(link) else message.text = getString(problem, link.server.substringAfter("//"))
            }
        }
    }
}

internal fun problem(server: String): Int? = try {
    val connection = URL("$server/.well-known/t3/environment").openConnection() as HttpURLConnection
    connection.connectTimeout = 10_000
    connection.readTimeout = 10_000
    connection.instanceFollowRedirects = false
    val status = connection.responseCode
    val json = status == 200 && connection.contentType.orEmpty().startsWith("application/json")
    when {
        status >= 500 -> R.string.no_answer
        json && "\"environmentId\"" in connection.inputStream.bufferedReader().readText() -> null
        else -> R.string.no_server
    }
} catch (_: IOException) {
    R.string.no_answer
}
