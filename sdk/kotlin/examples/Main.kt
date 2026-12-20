// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>
import io.vazi.VaziClient
import io.vazi.Money

fun main() {
    val port = System.getenv("VAZI_PORT")?.toInt() ?: 7654
    VaziClient.connect(
        VaziClient.ConnectOptions(
            port = port,
            username = "admin",
            password = System.getenv("VAZI_PASSWORD")
        )
    ).use { client ->
        println(
            "connected database=${client.database} " +
                "revision=${client.pinnedRevision} role=${client.role}"
        )
        client.query(
            "CREATE TABLE IF NOT EXISTS users " +
                "(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))"
        )
        client.transaction { tx ->
            tx.query("INSERT INTO users VALUES (?, ?, ?)", 1L, "Ibrahim", Money.of(1050, "USD"))
        }
        val res = client.query("SELECT id, name, balance FROM users ORDER BY id")
        res.rows.forEach { println(it) }
        client.ping()
    }
}
