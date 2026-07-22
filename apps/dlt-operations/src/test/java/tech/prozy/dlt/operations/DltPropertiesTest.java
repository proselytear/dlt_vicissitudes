package tech.prozy.dlt.operations;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DltPropertiesTest {
    @Test
    void safeReplayStagesRequireProviderReadinessCheck() {
        assertThatThrownBy(() -> new DltProperties(Duration.ofMinutes(5), 3, 20, false, 11))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("idempotency");
    }

    @Test
    void rejectsStageOutsideDemoRange() {
        assertThatThrownBy(() -> new DltProperties(Duration.ofMinutes(5), 3, 20, true, 14))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("0..13");
    }
}
