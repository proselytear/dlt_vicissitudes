import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import { dltSummary, prepareDemo, publishDemoEvent, waitForPayment, waitForProvider } from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('01-transient-retry-success', '60s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    const event = publishDemoEvent(
        '/api/demo/events/transient-provider-timeout',
        'publish event with two provider timeouts',
    );
    const provider = waitForProvider(
        (state) => state.requests >= 3 && state.captures >= 1 && state.failuresRemaining === 0,
        'third provider attempt succeeds',
    );
    const payment = waitForPayment(
        (state) => state.database.captured >= 1,
        'payment completed after blocking retry',
    );
    const dlt = dltSummary();

    check(event, {
        'transient scenario published': (value) => value.scenario === 'transient-provider-timeout',
    });
    check(provider, {
        'exactly three provider deliveries': (state) => state.requests === 3,
        'provider captured once': (state) => state.captures === 1,
        'retry did not duplicate capture': (state) => state.duplicateCaptures === 0,
    });
    check(payment, {
        'business effect completed': (state) => state.database.captured === 1,
        'inbox eventually completed': (state) => state.database.inboxCompleted === 1,
    });
    check(dlt, {
        'successful retry creates no DLT incident': (summary) => summary.total === 0 && summary.unresolved === 0,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '01-transient-retry-success');
}
