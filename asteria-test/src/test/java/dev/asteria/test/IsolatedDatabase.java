package dev.asteria.test;

import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Owns one disposable MySQL schema; it never migrates or clears the configured base schema. */
final class IsolatedDatabase implements AutoCloseable {
    private final String schema;
    private final JdbcTemplate admin;
    private final DriverManagerDataSource source;

    IsolatedDatabase(String prefix) {
        String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
        if (url == null || !url.startsWith("jdbc:mysql://")) {
            throw new IllegalStateException("A real ASTERIA_TEST_MYSQL_URL is required");
        }
        int path = url.indexOf('/', "jdbc:mysql://".length());
        if (path < 0 || !prefix.matches("[a-z0-9_]+")) {
            throw new IllegalArgumentException("MySQL URL must include a schema and prefix must be safe");
        }
        int query = url.indexOf('?', path);
        String options = query < 0 ? "" : url.substring(query);
        String server = url.substring(0, path + 1);
        String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
        String password = System.getenv("ASTERIA_TEST_MYSQL_PASSWORD");
        schema = prefix + UUID.randomUUID().toString().replace("-", "");
        admin = new JdbcTemplate(new DriverManagerDataSource(server + options, user, password));
        admin.execute("CREATE DATABASE `" + schema + "`");
        source = new DriverManagerDataSource(server + schema + options, user, password);
        try {
            Flyway.configure().dataSource(source).load().migrate();
        } catch (RuntimeException | Error failure) {
            close();
            throw failure;
        }
    }

    DriverManagerDataSource source() {
        return source;
    }

    @Override
    public void close() {
        admin.execute("DROP DATABASE `" + schema + "`");
    }
}
