package dev.asteria.storage;

import java.nio.file.Files;
import java.nio.file.Path;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** A real test child JVM holding the same stable identity used by the Broker runtime. */
public final class BrokerSessionProcess {
    private BrokerSessionProcess() {
    }

    public static void main(String[] arguments) throws Exception {
        Path ready = Path.of(arguments[2]);
        var source = new DriverManagerDataSource(arguments[0], System.getenv("ASTERIA_TEST_MYSQL_USER"),
                System.getenv("ASTERIA_TEST_MYSQL_PASSWORD"));
        try (BrokerSession session = new JdbcBucketStore(source).openSession(arguments[1], "http://127.0.0.1")) {
            Files.writeString(ready, "READY:" + session.getInstanceId());
            System.in.read();
        } catch (IllegalStateException rejected) {
            Throwable cause = rejected;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            Files.writeString(ready, "REJECTED:" + cause.getMessage());
            System.exit(2);
        }
    }
}
