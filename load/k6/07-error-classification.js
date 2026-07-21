import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    prepareDemo,
    publishDemoEvent,
    waitForDltSummary,
    waitForIncidents,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('07-error-classification', '90s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    const transient = publishDemoEvent(
        '/api/demo/events/transient-provider-timeout',
        'publish retryable provider timeout',
    );
    waitForProvider(
        (state) => state.requests >= 3 && state.captures >= 1,
        'transient failure succeeds after retry',
    );

    const technical = publishDemoEvent('/api/demo/events/unsupported-schema', 'publish permanent technical error');
    const business = publishDemoEvent('/api/demo/events/negative-amount', 'publish permanent business rejection');
    waitForPayment(
        (state) => state.database.businessRejections >= 1,
        'business rejection routed outside technical DLT',
    );

    const partial = publishDemoEvent('/api/demo/events/partial-side-effect', 'publish partial side effect');
    const payment = waitForPayment(
        (state) => state.database.businessRejections >= 1 && state.database.reconciliationRequired >= 1,
        'business and partial failures classified',
        40,
    );
    const dlt = waitForDltSummary(
        (summary) => summary.total === 2 && summary.unresolved === 2,
        'technical and partial incidents indexed',
        40,
    );
    const incidents = waitForIncidents(
        (items) => items.some((item) => item.eventId === technical.eventId
                && item.errorCategory === 'PERMANENT_TECHNICAL')
            && items.some((item) => item.eventId === partial.eventId
                && item.errorCategory === 'PARTIAL_SIDE_EFFECT'),
        'exact technical and partial routing is indexed',
        40,
    );
    const provider = waitForProvider(
        (state) => state.captures >= 2,
        'provider records transient success and partial side effect',
        40,
    );

    check({ transient, technical, business, partial }, {
        'four classification inputs are distinct': (events) =>
            new Set(Object.values(events).map((event) => event.eventId)).size === 4,
    });
    check(payment, {
        'business rejection persisted separately': (state) => state.database.businessRejections === 1,
        'partial side effect requires reconciliation': (state) => state.database.reconciliationRequired === 1,
        'transient payment completed': (state) => state.database.captured >= 1,
    });
    check(dlt, {
        'only technical and partial incidents exist': (summary) => summary.total === 2 && summary.unresolved === 2,
    });
    check(incidents, {
        'unsupported schema reached technical DLT': (items) => items.some((item) =>
            item.eventId === technical.eventId && item.errorCategory === 'PERMANENT_TECHNICAL'),
        'partial capture reached reconciliation incident': (items) => items.some((item) =>
            item.eventId === partial.eventId && item.errorCategory === 'PARTIAL_SIDE_EFFECT'),
        'business rejection did not pollute technical DLT': (items) =>
            !items.some((item) => item.eventId === business.eventId),
    });
    check(provider, {
        'partial side effect was really committed': (state) => state.captures >= 2,
        'idempotency avoided duplicate capture': (state) => state.duplicateCaptures === 0,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '07-error-classification');
}
