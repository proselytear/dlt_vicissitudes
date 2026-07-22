package tech.prozy.dlt.operations;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProviderReadinessClientTest {
    @Test
    void refusesToChooseArbitrarilyWhenProviderHasMultipleCaptures() throws IOException {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        String capture = """
                {"captureId":"%s","eventId":"%s","orderId":"%s","amount":12500.00,
                 "currency":"RUB","capturedAt":"2026-07-21T09:30:01Z","idempotencyKey":"event-%s"}
                """.formatted(UUID.randomUUID(), eventId, orderId, eventId);
        HttpServer provider = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        provider.createContext("/api/admin/captures", exchange -> {
            byte[] body = ("[" + capture + "," + capture + "]").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        provider.start();

        try {
            ProviderReadinessClient client = new ProviderReadinessClient(
                    RestClient.builder(), "http://localhost:" + provider.getAddress().getPort());

            assertThatThrownBy(() -> client.requireCapture(eventId, orderId))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("2 captures")
                    .hasMessageContaining("compensation is required");
        } finally {
            provider.stop(0);
        }
    }
}
