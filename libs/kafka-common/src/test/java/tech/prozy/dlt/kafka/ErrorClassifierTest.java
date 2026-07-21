package tech.prozy.dlt.kafka;

import org.junit.jupiter.api.Test;
import tech.prozy.dlt.kafka.exception.NegativeAmountException;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.kafka.exception.ProviderTimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

class ErrorClassifierTest {
    private final ErrorClassifier classifier = new ErrorClassifier();

    @Test
    void classifiesFailureFamiliesWithoutUsingExceptionMessages() {
        assertThat(classifier.classify(new ProviderTimeoutException("timeout", null)))
                .isEqualTo(ErrorCategory.TRANSIENT);
        assertThat(classifier.classify(new NegativeAmountException("negative")))
                .isEqualTo(ErrorCategory.PERMANENT_BUSINESS);
        assertThat(classifier.classify(new ProviderSucceededButConsumerFailedException("uncertain")))
                .isEqualTo(ErrorCategory.PARTIAL_SIDE_EFFECT);
    }
}
