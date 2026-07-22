import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    prepareDemo,
    publishDemoEvent,
    providerState,
    metricTotal,
    paymentMetrics,
    waitForDltSummary,
    waitForPayment,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('02-permanent-error-useless-retry', '60s');

function hasExpectedFailureSeries(text) {
    return text.split('\n').some((line) => line.startsWith('payment_processing_failed_attempts_total{')
        && line.includes('configured_retry_mode="blocking"')
        && line.includes('error_category="PERMANENT_BUSINESS"')
        && line.includes('exception_family="business_rejection"'));
}

export function setup() {
    const state = prepareDemo({ idempotency: true });
    const metrics = paymentMetrics(() => true, 'capture retry metric baseline');
    return {
        ...state,
        baseline: {
            listener: metricTotal(metrics, 'payment_listener_attempts_total'),
            failedAttempts: metricTotal(metrics, 'payment_processing_failed_attempts_total'),
            retryDurationCount: metricTotal(metrics, 'payment_retry_duration_seconds_count'),
            retryDurationSum: metricTotal(metrics, 'payment_retry_duration_seconds_sum'),
        },
    };
}

export default function (data) {
    const event = publishDemoEvent('/api/demo/events/negative-amount', 'publish permanent negative amount');
    const dlt = waitForDltSummary(
        (summary) => summary.unresolved >= 1,
        'permanent error exhausted to DLT',
    );
    const payment = waitForPayment(
        (state) => state.database.inboxUnresolved >= 1,
        'permanent event remains unresolved',
    );
    const provider = providerState();
    const metrics = paymentMetrics(
        (text) => metricTotal(text, 'payment_listener_attempts_total') - data.baseline.listener === 3
            && metricTotal(text, 'payment_processing_failed_attempts_total')
                - data.baseline.failedAttempts === 3
            && hasExpectedFailureSeries(text)
            && metricTotal(text, 'payment_retry_duration_seconds_count')
                - data.baseline.retryDurationCount >= 1
            && metricTotal(text, 'payment_retry_duration_seconds_sum') > data.baseline.retryDurationSum,
        'three useless deliveries and their retry cost are observed',
        40,
    );

    check(event, {
        'negative amount scenario published': (value) => value.scenario === 'negative-amount',
    });
    check(dlt, {
        'DLT has the exhausted record': (summary) => summary.unresolved >= 1,
    });
    check(payment, {
        'retry did not complete business effect': (state) => state.database.captured === 0,
        'failed inbox event remains': (state) => state.database.inboxUnresolved >= 1,
    });
    check(provider, {
        'validation failure never called provider': (state) => state.requests === 0,
    });
    check(metrics, {
        'initial delivery plus two retries occurred': (text) =>
            metricTotal(text, 'payment_listener_attempts_total') - data.baseline.listener === 3,
        'negative amount consumed the configured retry budget': (text) =>
            metricTotal(text, 'payment_processing_failed_attempts_total')
                - data.baseline.failedAttempts === 3,
        'failed attempts retain bounded policy labels': hasExpectedFailureSeries,
        'useless retries consumed measurable time': (text) =>
            metricTotal(text, 'payment_retry_duration_seconds_count')
                - data.baseline.retryDurationCount >= 1
                && metricTotal(text, 'payment_retry_duration_seconds_sum') > data.baseline.retryDurationSum,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '02-permanent-error-useless-retry');
}
