package tech.prozy.dlt.operations;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tech.prozy.dlt.contracts.Topics;

import static org.assertj.core.api.Assertions.assertThat;

class DltKafkaConfigurationTest {
    @Test
    void indexerRecoveryUsesTheDurableQuarantineAndPreservesPartition() {
        ConsumerRecord<String, byte[]> failed = new ConsumerRecord<>(
                Topics.ORDER_EVENTS_DLT, 2, 41L, "key", new byte[]{1});

        var destination = DltKafkaConfiguration.indexerQuarantineDestination(
                failed, new IllegalArgumentException("oversized poison header"));

        assertThat(destination.topic()).isEqualTo(Topics.DLT_INDEXER_QUARANTINE);
        assertThat(destination.partition()).isEqualTo(2);
    }
}
