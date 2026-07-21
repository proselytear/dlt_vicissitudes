import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    configureProvider,
    confirmOrder,
    prepareDemo,
    publishDemoEvent,
    waitForDltSummary,
    waitForPayment,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

const CEMETERY_SIZE = 3;
const ORDER_PREFIX = 6000;

export const options = scenarioOptions('06-dlt-cemetery', '75s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    const failedEvents = [];
    configureProvider('/api/admin/mode/timeout-next/9', 'exhaust three provider requests');
    for (let index = 0; index < CEMETERY_SIZE; index += 1) {
        const suffix = String(ORDER_PREFIX + index).padStart(12, '0');
        failedEvents.push(confirmOrder(
            `00000000-0000-0000-0000-${suffix}`,
            12500 + index,
            'RUB',
            'publish unowned exhausted provider failure',
        ));
    }
    const valid = publishDemoEvent('/api/demo/events/valid', 'publish healthy control event');

    const dlt = waitForDltSummary(
        (summary) => summary.unresolved >= CEMETERY_SIZE && summary.withoutOwner >= CEMETERY_SIZE,
        'unowned DLT cemetery grows',
        40,
    );
    const payment = waitForPayment(
        (state) => state.database.captured >= 1
            && state.database.inboxUnresolved >= CEMETERY_SIZE,
        'main consumer remains healthy',
        40,
    );

    check(failedEvents, {
        'three deterministic failures published': (events) => events.length === CEMETERY_SIZE,
        'failed event IDs are unique': (events) => new Set(events.map((event) => event.eventId)).size === CEMETERY_SIZE,
    });
    check(valid, {
        'healthy control event published': (event) => event.scenario === 'valid',
    });
    check(dlt, {
        'unresolved incidents accumulated': (summary) => summary.unresolved >= CEMETERY_SIZE,
        'incidents have no owner': (summary) => summary.withoutOwner >= CEMETERY_SIZE,
    });
    check(payment, {
        'main path still completes': (state) => state.database.captured === 1,
        'failed business effects remain unresolved': (state) =>
            state.database.inboxUnresolved >= CEMETERY_SIZE,
        'pending payment state remains visible': (state) =>
            state.database.payments >= CEMETERY_SIZE + 1,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '06-dlt-cemetery');
}
