package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ManualRequestE2ETest {
    private static HttpRequest fire(ClusterFixture.Child broker, String trigger, String key) {
        return HttpRequest.newBuilder(URI.create(broker.address() + "/api/v1/triggers/" + trigger + "/fire"))
                .header("Idempotency-Key", key).timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
    }

    private static String accepted(HttpResponse<String> result) {
        assertEquals(202, result.statusCode(), result.body());
        String id = Json.read(result.body(), JsonNode.class).path("id").asText();
        assertEquals("/api/v1/runs/" + id, result.headers().firstValue("Location").orElseThrow());
        return id;
    }

    @Test
    void concurrentFireAndLostResponseSurviveOwnerDeath() throws Exception {
        try (var f = new ClusterFixture(2)) {
            String first = f.triggerOwned("A", Map.of());
            String other = f.triggerOwned("B", Map.of());
            var body = HttpResponse.BodyHandlers.ofString();
            var a = f.http.sendAsync(fire(f.a, first, "same"), body);
            var b = f.http.sendAsync(fire(f.a, first, "same"), body);
            var c = f.http.sendAsync(fire(f.b, first, "same"), body);
            String run = accepted(a.get(8, TimeUnit.SECONDS));
            assertEquals(run, accepted(b.get(8, TimeUnit.SECONDS)));
            var routed = c.get(8, TimeUnit.SECONDS);
            if (routed.statusCode() == 202) {
                assertEquals(run, accepted(routed));
            } else {
                assertEquals(409, routed.statusCode());
            }
            assertEquals(409, f.http.send(fire(f.b, other, "same"), body).statusCode());
            // Independent owners and different payloads race on the same unique key.
            var left = f.http.sendAsync(fire(f.a, first, "race"), body);
            var right = f.http.sendAsync(fire(f.b, other, "race"), body);
            assertEquals(List.of(202, 409), List.of(left.get(), right.get()).stream()
                    .map(HttpResponse::statusCode).sorted().toList());

            // Real HTTP relay consumes the committed response but drops it on the downstream leg.
            try (ServerSocket relay = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
                 Socket client = new Socket(relay.getInetAddress(), relay.getLocalPort());
                 Socket downstream = relay.accept();
                 Socket upstream = new Socket("127.0.0.1", f.a.http)) {
                downstream.setSoTimeout(3000);
                upstream.setSoTimeout(5000);
                client.setSoTimeout(100);
                String wire = "POST /api/v1/triggers/" + first + "/fire HTTP/1.1\r\nHost: localhost\r\n"
                        + "Idempotency-Key: lost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                byte[] bytes = wire.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
                client.getOutputStream().write(bytes);
                upstream.getOutputStream().write(downstream.getInputStream().readNBytes(bytes.length));
                String response = new String(upstream.getInputStream().readNBytes(12),
                        java.nio.charset.StandardCharsets.US_ASCII);
                assertEquals("HTTP/1.1 202", response);
                assertThrows(SocketTimeoutException.class, () -> client.getInputStream().read());
            }
            String lost = f.store.acceptedRun("lost").getId();
            assertNull(f.store.acceptedRun("before"));
            f.a.process.destroyForcibly();
            assertTrue(f.a.process.waitFor(10, TimeUnit.SECONDS));
            var query = HttpRequest.newBuilder(URI.create(f.b.address() + "/api/v1/manual-requests"))
                    .header("Idempotency-Key", "lost").timeout(Duration.ofSeconds(5)).GET().build();
            var found = f.http.send(query, body);
            assertEquals(200, found.statusCode());
            assertEquals(lost, Json.read(found.body(), JsonNode.class).path("id").asText());
            assertEquals(lost, accepted(f.http.send(fire(f.b, first, "lost"), body)));
            f.await(() -> {
                var result = f.http.send(fire(f.b, first, "before"), body);
                if (result.statusCode() == 409) {
                    return false;
                }
                return accepted(result).equals(f.store.acceptedRun("before").getId());
            }, "New owner did not accept the previously uncommitted request");
            assertEquals(4, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_manual_requests", Integer.class));
            assertEquals(4, f.jdbc.queryForObject("SELECT COUNT(*) FROM ast_runs", Integer.class));
        }
    }
}
