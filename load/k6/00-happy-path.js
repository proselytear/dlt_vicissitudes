import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import { dltSummary, prepareDemo, publishDemoEvent, waitForPayment, waitForProvider } from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('00-happy-path', '45s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    const event = publishDemoEvent('/api/demo/events/valid', 'publish valid ORDER_CONFIRMED');
    const payment = waitForPayment(
        (state) => state.database.captured >= 1 && state.database.inboxCompleted >= 1,
        'happy-path payment completed',
    );
    const provider = waitForProvider(
        (state) => state.captures >= 1,
        'happy-path provider capture',
    );
    const dlt = dltSummary();

    check(event, {
        'published event has eventId': (value) => Boolean(value.eventId),
        'published event has orderId': (value) => Boolean(value.orderId),
        'scenario is valid': (value) => value.scenario === 'valid',
    });
    check(payment, {
        'one payment captured': (state) => state.database.captured === 1,
        'no unresolved inbox records': (state) => state.database.inboxUnresolved === 0,
        'no business rejections': (state) => state.database.businessRejections === 0,
    });
    check(provider, {
        'provider made one capture': (state) => state.captures === 1,
        'provider saw no duplicate': (state) => state.duplicateCaptures === 0,
    });
    check(dlt, {
        'happy path creates no DLT incident': (summary) => summary.total === 0 && summary.unresolved === 0,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '00-happy-path');
}
