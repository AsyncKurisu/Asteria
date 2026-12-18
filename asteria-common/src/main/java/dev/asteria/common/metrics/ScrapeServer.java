package dev.asteria.common.metrics;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.asteria.common.thread.NamedThreads;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

final class ScrapeServer implements AutoCloseable {
    private final HttpServer server;
    private final ThreadPoolExecutor readers = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(8), new NamedThreads("metrics-scrape"), new ThreadPoolExecutor.AbortPolicy());

    ScrapeServer(PrometheusMeterRegistry registry, String host, int port, String path) throws IOException {
        if (host.isBlank() || port < 0 || port > 65535 || !path.matches("/[a-zA-Z0-9_./-]+")) {
            throw new IllegalArgumentException("Invalid metrics listener");
        }
        server = HttpServer.create(new InetSocketAddress(host, port), 16);
        server.createContext(path, exchange -> serve(exchange, path, registry));
        server.setExecutor(readers);
        server.start();
    }

    private void serve(HttpExchange exchange, String path, PrometheusMeterRegistry registry) throws IOException {
        try (exchange) {
            if (!path.equals(exchange.getRequestURI().getPath())) {
                exchange.sendResponseHeaders(404, -1);
            } else if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                exchange.sendResponseHeaders(405, -1);
            } else {
                byte[] bytes = registry.scrape().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        }
    }

    int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
        readers.shutdownNow();
    }
}
