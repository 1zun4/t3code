package net.ccbluex.izunacode

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class PairingLinkTest {
    @Test
    fun `reads every link T3 shows`() {
        val links = listOf(
            "https://code.example.com/pair#token=ABC",
            " Code.Example.com/pair#tok\nen=ABC\n",
            "https://app.example.com/pair?host=https%3A%2F%2Fcode.example.com%2F&label=Desk#token=ABC",
            "t3code://pair?pairingUrl=https%3A%2F%2Fcode.example.com%2Fpair%23token%3DABC",
            "t3code://pair?pairingUrl=https%3A%2F%2Fapp.example.com%2Fpair%3Fhost%3Dcode.example.com%23token%3DABC",
        )
        val expected = PairingLink("https://code.example.com", "https://code.example.com/pair#token=ABC")
        for (link in links) assertEquals(expected, pairingLink(link), link)
    }

    @Test
    fun `reads a bare address`() {
        assertEquals("https://code.example.com", pairingLink("Code.Example.com")?.server)
        assertEquals("https://code.example.com", pairingLink("https://code.example.com:443/")?.server)
        assertEquals("https://code.example.com:8443", pairingLink("code.example.com:8443")?.server)
        assertEquals("https://s/pair", pairingLink("https://s/pair")?.address)
    }

    @Test
    fun `refuses what no trusted web activity can open`() {
        val links = listOf(
            "",
            "http://192.168.1.5:3773/pair#token=ABC",
            "code.example.com:99999",
            "https://",
            "t3code://pair",
            "mailto:a@example.com",
            "https://code.example.com@example.com/pair#token=ABC",
            "https://app.example.com/pair?host=https%3A%2F%2Fme%40code.example.com#token=ABC",
        )
        for (link in links) assertNull(pairingLink(link), link)
    }
}
