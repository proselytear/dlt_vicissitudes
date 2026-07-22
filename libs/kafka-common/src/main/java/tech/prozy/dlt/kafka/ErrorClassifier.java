package tech.prozy.dlt.kafka;

import org.apache.kafka.common.errors.RetriableException;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import tech.prozy.dlt.kafka.exception.InvalidEventFormatException;
import tech.prozy.dlt.kafka.exception.EventIdentityConflictException;
import tech.prozy.dlt.kafka.exception.NegativeAmountException;
import tech.prozy.dlt.kafka.exception.OrderAlreadyPaidException;
import tech.prozy.dlt.kafka.exception.ProviderRateLimitException;
import tech.prozy.dlt.kafka.exception.ProviderServiceUnavailableException;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.kafka.exception.ProviderTimeoutException;
import tech.prozy.dlt.kafka.exception.ReplayFailureException;
import tech.prozy.dlt.kafka.exception.UnsupportedCurrencyException;
import tech.prozy.dlt.kafka.exception.UnsupportedSchemaVersionException;

import java.sql.SQLTransientException;

public final class ErrorClassifier {
    public ErrorCategory classify(Throwable failure) {
        Throwable cause = rootRelevantCause(failure);
        if (cause instanceof ProviderSucceededButConsumerFailedException) {
            return ErrorCategory.PARTIAL_SIDE_EFFECT;
        }
        if (cause instanceof ReplayFailureException) {
            return ErrorCategory.REPLAY_FAILURE;
        }
        if (cause instanceof NegativeAmountException
                || cause instanceof UnsupportedCurrencyException
                || cause instanceof OrderAlreadyPaidException) {
            return ErrorCategory.PERMANENT_BUSINESS;
        }
        if (cause instanceof DeserializationException
                || cause instanceof MessageConversionException
                || cause instanceof UnsupportedSchemaVersionException
                || cause instanceof EventIdentityConflictException
                || cause instanceof InvalidEventFormatException) {
            return ErrorCategory.PERMANENT_TECHNICAL;
        }
        if (cause instanceof ProviderTimeoutException
                || cause instanceof ProviderServiceUnavailableException
                || cause instanceof ProviderRateLimitException
                || cause instanceof SQLTransientException
                || cause instanceof CannotAcquireLockException
                || cause instanceof CannotGetJdbcConnectionException
                || cause instanceof TransientDataAccessException
                || cause instanceof RetriableException) {
            return ErrorCategory.TRANSIENT;
        }
        return ErrorCategory.PERMANENT_TECHNICAL;
    }

    private Throwable rootRelevantCause(Throwable failure) {
        Throwable cursor = failure;
        while (cursor.getCause() != null && cursor.getCause() != cursor) {
            if (isKnown(cursor)) {
                return cursor;
            }
            cursor = cursor.getCause();
        }
        return cursor;
    }

    private boolean isKnown(Throwable failure) {
        return failure instanceof ProviderSucceededButConsumerFailedException
                || failure instanceof ReplayFailureException
                || failure instanceof NegativeAmountException
                || failure instanceof UnsupportedCurrencyException
                || failure instanceof OrderAlreadyPaidException
                || failure instanceof DeserializationException
                || failure instanceof MessageConversionException
                || failure instanceof UnsupportedSchemaVersionException
                || failure instanceof EventIdentityConflictException
                || failure instanceof InvalidEventFormatException
                || failure instanceof ProviderTimeoutException
                || failure instanceof ProviderServiceUnavailableException
                || failure instanceof ProviderRateLimitException
                || failure instanceof SQLTransientException
                || failure instanceof CannotAcquireLockException
                || failure instanceof CannotGetJdbcConnectionException
                || failure instanceof TransientDataAccessException
                || failure instanceof RetriableException;
    }
}
