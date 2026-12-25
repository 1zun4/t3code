package net.ccbluex.izunacode

import android.app.Activity
import android.os.Bundle
import android.view.View
import android.widget.Button
import android.widget.EditText
import android.widget.TextView
import com.google.android.gms.common.ConnectionResult
import com.google.android.gms.common.GoogleApiAvailability
import com.google.android.gms.common.moduleinstall.ModuleInstall
import com.google.android.gms.common.moduleinstall.ModuleInstallRequest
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
                .addOnFailureListener { message.text = it.localizedMessage }
        }
    }

    private fun connect(text: String) {
        if (!button.isEnabled) return
        val link = pairingLink(text)
        if (link == null) {
            message.setText(R.string.no_address)
            return
        }
        message.setText(R.string.connecting)
        button.isEnabled = false
        thread {
            val answers = answers(link.server)
            runOnUiThread {
                button.isEnabled = true
                if (isDestroyed) return@runOnUiThread
                if (answers) open(link) else message.text = getString(R.string.no_answer, link.server.substringAfter("//"))
            }
        }
    }

    private fun answers(server: String) = try {
        val connection = URL(server).openConnection() as HttpURLConnection
        connection.connectTimeout = 10_000
        connection.readTimeout = 10_000
        connection.responseCode < 500
    } catch (_: IOException) {
        false
    }
}
