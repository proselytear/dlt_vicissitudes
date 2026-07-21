package tech.prozy.dlt.order;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OrderProducerApplicationTest {
    @Test
    void applicationTypeExists() {
        assertThat(OrderProducerApplication.class).isNotNull();
    }
}
