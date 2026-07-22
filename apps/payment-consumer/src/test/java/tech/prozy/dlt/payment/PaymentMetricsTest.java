package tech.prozy.dlt.payment;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class PaymentMetricsTest {
    @Test
    void immediateRecoveryIsNotReportedAsRetryExhaustion() {
        var registry = new SimpleMeterRegistry();
        var metrics = new PaymentMetrics(registry, mock(PaymentRepository.class));
        var firstDelivery = new ProducerRecord<String, Object>("order-events-dlt", 0, "key", "value");

        metrics.terminalRecovery(firstDelivery, ErrorCategory.PERMANENT_TECHNICAL);

        assertThat(registry.counter("payment.retry.exhausted",
                "error_category", ErrorCategory.PERMANENT_TECHNICAL.name()).count()).isZero();
        assertThat(registry.counter("payment.recovery.immediate",
                "error_category", ErrorCategory.PERMANENT_TECHNICAL.name()).count()).isEqualTo(1.0);
    }

    @Test
    void repeatedDeliveryCanBeReportedAsRetryExhaustion() {
        var registry = new SimpleMeterRegistry();
        var metrics = new PaymentMetrics(registry, mock(PaymentRepository.class));
        var retry = new ProducerRecord<String, Object>("order-events-dlt", 0, "key", "value");
        retry.headers().add(KafkaHeaders.DELIVERY_ATTEMPT,
                ByteBuffer.allocate(Integer.BYTES).putInt(2).array());

        metrics.terminalRecovery(retry, ErrorCategory.TRANSIENT);

        assertThat(registry.counter("payment.retry.exhausted",
                "error_category", ErrorCategory.TRANSIENT.name()).count()).isEqualTo(1.0);
        assertThat(registry.counter("payment.recovery.immediate",
                "error_category", ErrorCategory.TRANSIENT.name()).count()).isZero();
    }

    @Test
    void forwardingToRetryTopicReleasesPartitionButKeepsEndToEndRetryTimer() {
        var registry = new SimpleMeterRegistry();
        var metrics = new PaymentMetrics(registry, mock(PaymentRepository.class));
        String eventId = "00000000-0000-0000-0000-000000000123";
        var failed = new ConsumerRecord<String, Object>("order-events", 0, 1L, "key", "value");
        failed.headers().add("event-id", eventId.getBytes(StandardCharsets.UTF_8));
        metrics.failedDelivery(failed);

        metrics.deliveryRecovered(failed);

        assertThat(registry.get("payment.retry.inflight").gauge().value()).isEqualTo(1.0);
        assertThat(registry.get("payment.partition.blocked.seconds").gauge().value()).isZero();

        var terminal = new ProducerRecord<String, Object>("order-events-dlt", 0, "key", "value");
        terminal.headers().add("event-id", eventId.getBytes(StandardCharsets.UTF_8));
        metrics.terminalRecovery(terminal, ErrorCategory.TRANSIENT);

        assertThat(registry.get("payment.retry.inflight").gauge().value()).isZero();
        assertThat(registry.timer("payment.retry.duration").count()).isEqualTo(1);
    }

    @Test
    void parsesSingleDigitAsciiAttemptAsNumberRatherThanRawByte() {
        var registry = new SimpleMeterRegistry();
        var metrics = new PaymentMetrics(registry, mock(PaymentRepository.class));
        var record = new ConsumerRecord<String, Object>("order-events-retry-5000", 0, 1L, "key", "value");
        record.headers().add(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS,
                "3".getBytes(StandardCharsets.US_ASCII));

        metrics.complete(metrics.start(), record, java.time.Duration.ZERO);

        assertThat(registry.counter("payment.retry.success.after.attempt", "attempt_bucket", "3").count())
                .isEqualTo(1.0);
        assertThat(registry.counter("payment.retry.success.after.attempt", "attempt_bucket", "9+").count())
                .isZero();
    }
}
