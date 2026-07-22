package tech.prozy.dlt.operations;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.observability.TraceContextFields;

@Component
public class DltIndexer {
    private static final Logger log = LoggerFactory.getLogger(DltIndexer.class);
    private final DltHeaderNormalizer normalizer;
    private final DltIncidentRepository repository;
    private final DltMetrics metrics;
    private final ObservationRegistry observationRegistry;
    private final Tracer tracer;

    public DltIndexer(DltHeaderNormalizer normalizer, DltIncidentRepository repository,
                      DltMetrics metrics, ObservationRegistry observationRegistry, Tracer tracer) {
        this.normalizer = normalizer;
        this.repository = repository;
        this.metrics = metrics;
        this.observationRegistry = observationRegistry;
        this.tracer = tracer;
    }

    @KafkaListener(
            id = "dlt-indexer",
            topics = {Topics.ORDER_EVENTS_DLT, Topics.PROCESSING_INCIDENTS},
            groupId = "dlt-operations",
            containerFactory = "dltKafkaListenerContainerFactory"
    )
    @SuppressWarnings("try")
    public void index(ConsumerRecord<String, byte[]> record) {
        Observation.createNotStarted("dlt.index", observationRegistry)
                .lowCardinalityKeyValue("topic", record.topic())
                .observe(() -> {
                    NormalizedDltRecord normalized = normalizer.normalize(record);
                    metrics.recordHeaderBytes(record);
                    DltIncidentRepository.IndexResult indexed = repository.index(normalized);
                    DltIncident incident = indexed.incident();
                    if (indexed.created()) {
                        metrics.indexed(incident.errorCategory());
                        if (incident.sourceReplayId() != null) {
                            metrics.replayLoop();
                            metrics.replayDownstreamFailed();
                        }
                    }
                    try (TraceContextFields ignored = TraceContextFields.put(tracer,
                            "event", "dlt.indexed",
                            "eventId", String.valueOf(incident.eventId()),
                            "orderId", String.valueOf(incident.orderId()),
                            "eventType", String.valueOf(incident.eventType()),
                            "errorCategory", incident.errorCategory().name(),
                            "dltIncidentId", incident.incidentId().toString(),
                            "topic", incident.originalTopic(),
                            "partition", Integer.toString(incident.originalPartition()),
                            "offset", Long.toString(incident.originalOffset()),
                            "consumerGroup", String.valueOf(incident.originalConsumerGroup()))) {
                        log.warn("DLT incident indexed incidentId={} eventId={} category={} original={}-{}@{}",
                                incident.incidentId(), incident.eventId(), incident.errorCategory(),
                                incident.originalTopic(), incident.originalPartition(), incident.originalOffset());
                    }
                });
    }
}
