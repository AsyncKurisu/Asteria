package dev.asteria.storage;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** A single canonical test DataSource with an optional signal before the Task lock is requested. */
final class ObservingDataSource extends DriverManagerDataSource {
    volatile CountDownLatch taskLockReached;

    ObservingDataSource(String url, String user, String password) {
        super(url, user, password);
    }

    @Override
    public Connection getConnection() throws SQLException {
        Connection physical = super.getConnection();
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
                (proxy, method, arguments) -> {
                    try {
                        Object result = method.invoke(physical, arguments);
                        if (method.getName().equals("prepareStatement") && arguments[0] instanceof String sql
                                && sql.equals("SELECT * FROM ast_tasks WHERE id=? AND job_id=? FOR UPDATE")) {
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {PreparedStatement.class},
                                    (statement, operation, values) -> {
                                        if (operation.getName().equals("executeQuery") && taskLockReached != null) {
                                            taskLockReached.countDown();
                                        }
                                        try {
                                            return operation.invoke(result, values);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
                        }
                        return result;
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }
}
