import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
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

    private static void checkColumns(ResultSetMetaData metadata, String... names) throws SQLException {
        if (metadata.getColumnCount() != names.length) {
            throw new AssertionError("expected " + names.length + " columns, got " + metadata.getColumnCount());
        }

        for (int i = 0; i < names.length; i++) {
            if (!names[i].equals(metadata.getColumnLabel(i + 1)) || metadata.getColumnType(i + 1) != Types.BIGINT) {
                throw new AssertionError("unexpected metadata for " + names[i]);
            }
        }
    }

    private static void checkEmpty(ResultSet rows, String... names) throws SQLException {
        try (rows) {
            checkColumns(rows.getMetaData(), names);
            if (rows.next()) {
                throw new AssertionError("expected an empty result");
            }
            checkColumns(rows.getMetaData(), names);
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
                checkEmpty(stmt.executeQuery("SELECT 1 AS a, 2 AS b, 3 AS c WHERE false"), "a", "b", "c");
            }

            // Rows past one 2 MiB frame.
            for (int size : new int[] {3_000_000, 16_000_000}) {
                try (var stmt = connection.createStatement();
                        var rows = stmt.executeQuery("SELECT rpad('x', " + size + ", 'y') AS s")) {
                    if (!rows.next() || rows.getString("s").length() != size || rows.next()) {
                        throw new AssertionError("a row of " + size + " bytes did not arrive");
                    }
                }
            }

            try (var stmt = connection.prepareStatement("SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d LIMIT 0")) {
                checkEmpty(stmt.executeQuery(), "a", "b", "c", "d");
            }

            try (var stmt = connection.prepareStatement("SELECT ? < ? AS smaller")) {
                stmt.setLong(1, 2L);
                stmt.setLong(2, 10L);

                try (var rows = stmt.executeQuery()) {
                    if (!rows.next() || !rows.getBoolean("smaller") || rows.next()) {
                        throw new AssertionError("expected numeric comparison of 2 and 10");
                    }
                }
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

            // The driver closes without ending its session. More connections
            // than one user's session limit must not lock the user out, nor
            // end the session of the connection that is still open.
            if (ca != null) {
                for (int i = 0; i < 70; i++) {
                    try (var next = DriverManager.getConnection(url, options)) {
                        next.getMetaData().getCatalogs().close();
                    }
                }

                connection.getMetaData().getCatalogs().close();
            }
        }
    }
}
