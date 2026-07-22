package tech.prozy.dlt.payment;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.exception.ProviderRateLimitException;
import tech.prozy.dlt.kafka.exception.InvalidEventFormatException;
import tech.prozy.dlt.kafka.exception.ProviderServiceUnavailableException;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.kafka.exception.ProviderTimeoutException;

import java.time.Duration;
import java.net.http.HttpClient;

@Component
public class ProviderClient {
    private final RestClient restClient;
    private final ObservationRegistry observationRegistry;
    private final DemoProperties properties;

    public ProviderClient(
            RestClient.Builder builder,
            ObservationRegistry observationRegistry,
            DemoProperties properties,
            @Value("${provider.base-url:http://localhost:8083}") String baseUrl
    ) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(500))
                .build();
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(Duration.ofMillis(750));
        this.restClient = builder.baseUrl(baseUrl).requestFactory(requestFactory).build();
        this.observationRegistry = observationRegistry;
        this.properties = properties;
    }

    public ProviderCaptureResponse capture(OrderConfirmedEvent event) {
        return Observation.createNotStarted("provider.capture", observationRegistry)
                .lowCardinalityKeyValue("provider", "simulator")
                .observe(() -> doCapture(event));
    }

    private ProviderCaptureResponse doCapture(OrderConfirmedEvent event) {
        try {
            RestClient.RequestBodySpec request = restClient.post()
                    .uri("/api/provider/payments/capture")
                    .body(new ProviderCaptureRequest(event.eventId(), event.orderId(), event.amount(), event.currency()));
            if (properties.providerIdempotency()) {
                request.header("Idempotency-Key", event.eventId().toString());
            }
            ProviderCaptureResponse response = request.retrieve()
                    .onStatus(HttpStatusCode::isError, (clientRequest, clientResponse) -> {
                        int status = clientResponse.getStatusCode().value();
                        if ("true".equalsIgnoreCase(clientResponse.getHeaders().getFirst("X-Provider-Side-Effect"))) {
                            throw new ProviderSucceededButConsumerFailedException(
                                    "Provider committed capture but the consumer observed an error");
                        }
                        if (status == 504 || status == 408) {
                            throw new ProviderTimeoutException("Provider timeout", null);
                        }
                        if (status == 429) {
                            throw new ProviderRateLimitException("Provider rate limit");
                        }
                        if (status == 503) {
                            throw new ProviderServiceUnavailableException("Provider unavailable");
                        }
                        if (status >= 400 && status < 500) {
                            throw new InvalidEventFormatException(
                                    "Provider rejected the capture contract with deterministic status " + status);
                        }
                        throw new ProviderServiceUnavailableException("Provider error status " + status);
                    })
                    .body(ProviderCaptureResponse.class);
            return validateCaptureResponse(event, response);
        } catch (ResourceAccessException failure) {
            throw new ProviderTimeoutException("Provider call timed out", failure);
        } catch (RestClientException unreadableSuccess) {
            ProviderSucceededButConsumerFailedException partial = new ProviderSucceededButConsumerFailedException(
                    "Provider returned a successful response that could not be decoded for event "
                            + event.eventId() + ": " + unreadableSuccess.getMessage());
            partial.initCause(unreadableSuccess);
            throw partial;
        }
    }

    static ProviderCaptureResponse validateCaptureResponse(
            OrderConfirmedEvent request,
            ProviderCaptureResponse response
    ) {
        String problem = null;
        if (response == null) {
            problem = "empty response body";
        } else if (response.providerOperationId() == null) {
            problem = "missing providerOperationId";
        } else if (!request.orderId().equals(response.orderId())) {
            problem = "response orderId does not match the capture request";
        } else if (!"CAPTURED".equals(response.status())) {
            problem = "status is not CAPTURED";
        } else if (response.capturedAt() == null) {
            problem = "missing capturedAt";
        }

        if (problem != null) {
            throw new ProviderSucceededButConsumerFailedException(
                    "Provider returned an ambiguous successful capture response for event "
                            + request.eventId() + ": " + problem);
        }
        return response;
    }
}
