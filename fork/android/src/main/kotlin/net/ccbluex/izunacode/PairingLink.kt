package net.ccbluex.izunacode

import java.net.URI
import java.net.URISyntaxException
import java.net.URLDecoder

internal data class PairingLink(val server: String, val address: String)

internal fun pairingLink(text: String): PairingLink? {
    val typed = text.filterNot(Char::isWhitespace)
    val uri = try {
        URI(if ("://" in typed) typed else "https://$typed")
    } catch (_: URISyntaxException) {
        return null
    }
    val parameters = uri.rawQuery.orEmpty().split('&').associate {
        it.substringBefore('=') to URLDecoder.decode(it.substringAfter('=', ""), "UTF-8")
    }
    parameters["pairingUrl"]?.let { return pairingLink(it) }
    parameters["host"]?.let { host ->
        val server = pairingLink(host)?.server ?: return null
        return PairingLink(server, "$server/pair#${uri.rawFragment.orEmpty()}")
    }
    if (!uri.scheme.equals("https", ignoreCase = true) || uri.host == null) return null
    if (uri.rawUserInfo != null || uri.port > 65_535) return null
    val port = if (uri.port == -1 || uri.port == 443) "" else ":${uri.port}"
    val server = "https://${uri.host.lowercase()}$port"
    return PairingLink(server, server + uri.toString().substringAfter("//${uri.rawAuthority}"))
}
