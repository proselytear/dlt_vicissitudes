package tech.prozy.dlt.operations;

import java.util.List;
import java.util.UUID;

public record ReplayResult(UUID incidentId, UUID replayId, String status, List<String> blockers,
                           String destinationTopic, int replayAttempt) {
}
