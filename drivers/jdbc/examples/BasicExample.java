// UNTESTED-NO-TOOLCHAIN: see ../README.md.
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

public class BasicExample {
    public static void main(String[] args) throws Exception {
        String url = System.getenv().getOrDefault(
                "VAZI_JDBC_URL", "jdbc:vazi://127.0.0.1:7654/vazi");
        String user = System.getenv().getOrDefault("VAZI_USER", "admin");
        String password = System.getenv("VAZI_PASSWORD");
        try (Connection conn = DriverManager.getConnection(url, user, password);
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT id, label FROM items ORDER BY id")) {
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    System.out.println(rs.getLong(1) + " " + rs.getString(2));
                }
            }
        }
    }
}
