package net.ccbluex.izunacode

import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class ServerTest {
    private val http = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply { start() }
    private val address = "http://127.0.0.1:${http.address.port}"
    private val descriptor = """{"environmentId":"4f1f7a5c","label":"Desk","serverVersion":"0.0.16"}"""

    @AfterTest
    fun stop() = http.stop(0)

    private fun answer(path: String, status: Int, header: Pair<String, String>, body: String = "") =
        http.createContext(path) {
            it.responseHeaders[header.first] = header.second
            it.sendResponseHeaders(status, 0)
            it.responseBody.use { stream -> stream.write(body.toByteArray()) }
        }

    @Test
    fun `accepts a T3 Code server`() {
        answer("/.well-known/t3/environment", 200, "Content-Type" to "application/json", descriptor)
        assertNull(problem(address))
    }

    @Test
    fun `refuses other websites`() {
        answer("/", 200, "Content-Type" to "text/html", "<script>const known = $descriptor</script>")
        assertEquals(R.string.no_server, problem(address))
    }

    @Test
    fun `refuses other services`() {
        answer("/", 200, "Content-Type" to "application/json", """{"error":"not found"}""")
        assertEquals(R.string.no_server, problem(address))
    }

    @Test
    fun `refuses an address that leads elsewhere`() {
        answer("/.well-known/t3/environment", 302, "Location" to "$address/elsewhere")
        answer("/elsewhere", 200, "Content-Type" to "application/json", descriptor)
        assertEquals(R.string.no_server, problem(address))
    }

    @Test
    fun `says when the tunnel has no server`() {
        answer("/", 530, "Content-Type" to "text/html")
        assertEquals(R.string.no_answer, problem(address))
    }

    @Test
    fun `says when nothing answers`() {
        http.stop(0)
        assertEquals(R.string.no_answer, problem(address))
    }
}
