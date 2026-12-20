// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>
import io.vazi.VaziClient;
import io.vazi.Values;

public class Basic {
    public static void main(String[] args) throws Exception {
        VaziClient.ConnectOptions options = new VaziClient.ConnectOptions();
        String port = System.getenv("VAZI_PORT");
        options.port = port == null ? 7654 : Integer.parseInt(port);
        options.username = "admin";
        options.password = System.getenv("VAZI_PASSWORD");
        try (VaziClient client = VaziClient.connect(options)) {
            System.out.println("connected database=" + client.database
                    + " revision=" + client.pinnedRevision + " role=" + client.role);
            client.query("CREATE TABLE IF NOT EXISTS users "
                    + "(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))");
            client.transaction(VaziClient.Isolation.DEFAULT, () -> {
                client.query("INSERT INTO users VALUES (?, ?, ?)",
                        1L, "Ibrahim", Values.Money.of(1050, "USD"));
                return null;
            });
            VaziClient.QueryResult res =
                    client.query("SELECT id, name, balance FROM users ORDER BY id");
            res.rows().forEach(System.out::println);
            client.ping();
        }
    }
}
