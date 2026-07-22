package tech.prozy.dlt.payment;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.kafka.exception.InvalidEventFormatException;
import tech.prozy.dlt.testsupport.EventFixtures;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProviderClientTest {
    private static final UUID OPERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000009999");
    private static final Instant CAPTURED_AT = Instant.parse("2026-07-21T09:30:01Z");

    @Test
    void acceptsOnlyACompleteCaptureConfirmationForTheRequestedOrder() {
        var event = EventFixtures.validEvent();
        var response = response(OPERATION_ID, event.orderId(), "CAPTURED", CAPTURED_AT);

        assertThat(ProviderClient.validateCaptureResponse(event, response)).isSameAs(response);
    }

    @Test
    void rejectsAnEmptySuccessfulResponseAsAnAmbiguousSideEffect() {
        assertInvalid(null, "empty response body");
    }

    @Test
    void rejectsAResponseWithoutProviderOperationIdAsAnAmbiguousSideEffect() {
        var event = EventFixtures.validEvent();

        assertInvalid(response(null, event.orderId(), "CAPTURED", CAPTURED_AT),
                "missing providerOperationId");
    }

    @Test
    void rejectsAResponseForAnotherOrderAsAnAmbiguousSideEffect() {
        assertInvalid(response(OPERATION_ID, UUID.randomUUID(), "CAPTURED", CAPTURED_AT),
                "orderId does not match");
    }

    @Test
    void rejectsAResponseWithoutCapturedStatusAsAnAmbiguousSideEffect() {
        var event = EventFixtures.validEvent();

        assertInvalid(response(OPERATION_ID, event.orderId(), "PENDING", CAPTURED_AT),
                "status is not CAPTURED");
    }

    @Test
    void rejectsAResponseWithoutCaptureTimestampAsAnAmbiguousSideEffect() {
        var event = EventFixtures.validEvent();

        assertInvalid(response(OPERATION_ID, event.orderId(), "CAPTURED", null),
                "missing capturedAt");
    }

    @Test
    void captureRejectsAContradictoryHttpSuccessInsteadOfReturningIt() throws IOException {
        HttpServer provider = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        provider.createContext("/api/provider/payments/capture", exchange -> {
            byte[] body = ("""
                    {"providerOperationId":"00000000-0000-0000-0000-000000009999",
                     "orderId":"00000000-0000-0000-0000-000000000999","status":"CAPTURED",
                     "duplicate":false,"idempotencyHit":false,"capturedAt":"2026-07-21T09:30:01Z"}
                    """).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        provider.start();

        try {
            ProviderClient client = new ProviderClient(
                    RestClient.builder(),
                    ObservationRegistry.create(),
                    new DemoProperties(13, "blocking", 2, true),
                    "http://localhost:" + provider.getAddress().getPort()
            );

            assertThatThrownBy(() -> client.capture(EventFixtures.validEvent()))
                    .isInstanceOf(ProviderSucceededButConsumerFailedException.class)
                    .hasMessageContaining("orderId does not match");
        } finally {
            provider.stop(0);
        }
    }

    @Test
    void unreadableHttpSuccessIsTreatedAsAnUnknownPartialSideEffect() throws IOException {
        HttpServer provider = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        provider.createContext("/api/provider/payments/capture", exchange -> {
            byte[] body = "{not-json".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        provider.start();

        try {
            ProviderClient client = new ProviderClient(
                    RestClient.builder(), ObservationRegistry.create(),
                    new DemoProperties(13, "blocking", 2, true),
                    "http://localhost:" + provider.getAddress().getPort());

            assertThatThrownBy(() -> client.capture(EventFixtures.validEvent()))
                    .isInstanceOf(ProviderSucceededButConsumerFailedException.class)
                    .hasMessageContaining("could not be decoded")
                    .hasCauseInstanceOf(org.springframework.web.client.RestClientException.class);
        } finally {
            provider.stop(0);
        }
    }

    @Test
    void deterministicProvider4xxIsNotClassifiedAsTransient() throws IOException {
        HttpServer provider = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        provider.createContext("/api/provider/payments/capture", exchange -> {
            exchange.sendResponseHeaders(400, -1);
            exchange.close();
        });
        provider.start();

        try {
            ProviderClient client = new ProviderClient(
                    RestClient.builder(), ObservationRegistry.create(),
                    new DemoProperties(13, "blocking", 2, true),
                    "http://localhost:" + provider.getAddress().getPort());

            assertThatThrownBy(() -> client.capture(EventFixtures.validEvent()))
                    .isInstanceOf(InvalidEventFormatException.class)
                    .hasMessageContaining("deterministic status 400");
        } finally {
            provider.stop(0);
        }
    }

    private void assertInvalid(ProviderCaptureResponse response, String expectedProblem) {
        var event = EventFixtures.validEvent();

        assertThatThrownBy(() -> ProviderClient.validateCaptureResponse(event, response))
                .isInstanceOf(ProviderSucceededButConsumerFailedException.class)
                .hasMessageContaining(event.eventId().toString())
                .hasMessageContaining(expectedProblem);
    }

    private ProviderCaptureResponse response(
            UUID providerOperationId,
            UUID orderId,
            String status,
            Instant capturedAt
    ) {
        return new ProviderCaptureResponse(
                providerOperationId,
                orderId,
                status,
                false,
                false,
                capturedAt
        );
    }
}
