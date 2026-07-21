package tech.prozy.dlt.operations;

import java.util.List;
import java.util.UUID;

public record BatchReplayRequest(List<UUID> incidentIds, boolean fixConfirmed) {
}
