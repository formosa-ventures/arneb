import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Properties;

class Jdbc {
    private static void check(ResultSet rows) throws SQLException {
        try (rows) {
            if (rows.getMetaData().getColumnCount() != 1 ||
                    !rows.next() || rows.getInt("n") != 1 || rows.next()) {
                throw new AssertionError("expected exactly one row, n = 1");
            }
        }
    }

    public static void main(String[] args) throws SQLException {
        String url = "jdbc:arrow-flight-sql://127.0.0.1:" + args[0] + "/";
        String ca = System.getenv("ARNEB_TEST_FLIGHT_CA");
        var options = new Properties();
        options.setProperty("useEncryption", Boolean.toString(ca != null));
        if (ca != null) {
            options.setProperty("tlsRootCerts", ca);
            options.setProperty("user", "reader");
            options.setProperty("password", "test-password");
        }

        String sql = "SELECT 1 AS n";
        try (var connection = DriverManager.getConnection(url, options)) {
            try (var stmt = connection.createStatement()) {
                check(stmt.executeQuery(sql));
            }

            try (var stmt = connection.prepareStatement(sql)) {
                check(stmt.executeQuery());
                check(stmt.executeQuery());
            }

            try (var stmt = connection.prepareStatement("SELECT n FROM numbers WHERE n = ?")) {
                stmt.setInt(1, 1);
                check(stmt.executeQuery());
            }

            try (var columns = connection.getMetaData().getColumns("arneb", "default", "%", "%")) {
                if (!columns.next() || !"numbers".equals(columns.getString("TABLE_NAME")) ||
                        !"n".equals(columns.getString("COLUMN_NAME")) || columns.next()) {
                    throw new AssertionError("expected only numbers.n");
                }
            }

            try (var catalogs = connection.getMetaData().getCatalogs()) {
                if (!catalogs.next() || !"arneb".equals(catalogs.getString(1)) || catalogs.next()) {
                    throw new AssertionError("expected only the arneb catalog");
                }
            }
        }
    }
}
