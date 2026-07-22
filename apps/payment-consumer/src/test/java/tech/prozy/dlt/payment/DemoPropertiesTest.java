package tech.prozy.dlt.payment;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DemoPropertiesTest {
    @Test
    void defaultsBlankRetryModeToBlocking() {
        var properties = new DemoProperties(10, " ", 0, false);

        assertThat(properties.retryMode()).isEqualTo("blocking");
        assertThat(properties.blockingRetries()).isEqualTo(2);
    }

    @Test
    void rejectsUnknownRetryMode() {
        assertThatThrownBy(() -> new DemoProperties(10, "nonblocking", 2, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retry-mode");
    }

    @Test
    void rejectsStageOutsideDemoRange() {
        assertThatThrownBy(() -> new DemoProperties(14, "blocking", 2, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("0..13");
    }

    @Test
    void safeReplayStagesRequireProviderIdempotency() {
        assertThatThrownBy(() -> new DemoProperties(11, "blocking", 2, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("idempotency");
    }
}
