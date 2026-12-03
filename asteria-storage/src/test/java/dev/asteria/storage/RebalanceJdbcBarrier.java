package dev.asteria.storage;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DelegatingDataSource;

/** Pauses one real JDBC statement without changing database time or transaction outcomes. */
final class RebalanceJdbcBarrier extends DelegatingDataSource implements AutoCloseable {
    private final AtomicBoolean armed = new AtomicBoolean();
    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);
    private String sqlFragment;
    private boolean before;

    RebalanceJdbcBarrier(DataSource source) {
        super(source);
    }

    void arm(String sqlFragment, boolean before) {
        this.sqlFragment = sqlFragment;
        this.before = before;
        armed.set(true);
    }

    void awaitReached() throws InterruptedException {
        if (!reached.await(10, TimeUnit.SECONDS)) {
            throw new AssertionError("JDBC barrier was not reached: " + sqlFragment);
        }
    }

    @Override
    public Connection getConnection() throws SQLException {
        return wrap(super.getConnection());
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return wrap(super.getConnection(username, password));
    }

    private Connection wrap(Connection connection) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, arguments) -> {
                    Object result = invoke(connection, method, arguments);
                    if (result instanceof Statement statement) {
                        String preparedSql = method.getName().equals("prepareStatement") ? (String) arguments[0] : null;
                        Class<?> type = statement instanceof PreparedStatement ? PreparedStatement.class : Statement.class;
                        return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (nested, operation, values) -> {
                            String sql = preparedSql != null ? preparedSql
                                    : values != null && values.length > 0 && values[0] instanceof String ? (String) values[0] : null;
                            boolean selected = operation.getName().startsWith("execute") && sql != null
                                    && sqlFragment != null && sql.contains(sqlFragment) && armed.compareAndSet(true, false);
                            if (selected && before) {
                                pause();
                            }
                            Object output = invoke(statement, operation, values);
                            if (selected && !before) {
                                pause();
                            }
                            return output;
                        });
                    }
                    return result;
                });
    }

    private Object invoke(Object target, java.lang.reflect.Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private void pause() throws InterruptedException, SQLException {
        reached.countDown();
        if (!released.await(10, TimeUnit.SECONDS)) {
            throw new SQLException("JDBC barrier was not released");
        }
    }

    @Override
    public void close() {
        released.countDown();
    }
}
