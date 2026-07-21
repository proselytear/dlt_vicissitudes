package tech.prozy.dlt.order;

import java.util.List;

public record DemoState(long published, long rawPublished, List<PublishedEvent> recentEvents) {
}
