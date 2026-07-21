import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    prepareDemo,
    publishDemoEvent,
    waitForDltSummary,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('05-dlt-main-consumer-recovers', '60s');
const PARTITION_KEY = '00000000-0000-0000-0000-000000005000';

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    const failed = publishDemoEvent(
        `/api/demo/events/unsupported-schema?partitionKey=${PARTITION_KEY}`,
        'publish permanent technical failure',
    );
    const valid = publishDemoEvent(
        `/api/demo/events/valid?partitionKey=${PARTITION_KEY}`,
        'publish valid event behind failed record in the same partition',
    );
    const dlt = waitForDltSummary(
        (summary) => summary.unresolved >= 1,
        'failed event indexed in DLT',
    );
    const payment = waitForPayment(
        (state) => state.database.captured >= 1,
        'main consumer processes following valid event',
    );
    const provider = waitForProvider(
        (state) => state.captures >= 1,
        'provider received following valid event',
    );

    check({ failed, valid }, {
        'failed and valid records are distinct': (events) => events.failed.eventId !== events.valid.eventId,
        'failed and valid records use the same Kafka key': (events) =>
            events.failed.partitionKey === PARTITION_KEY && events.valid.partitionKey === PARTITION_KEY,
    });
    check(dlt, {
        'DLT contains unresolved technical event': (summary) => summary.unresolved >= 1,
    });
    check(payment, {
        'main consumer recovered throughput': (state) => state.database.captured === 1,
    });
    check(provider, {
        'valid event created one business side effect': (state) => state.captures === 1,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '05-dlt-main-consumer-recovers');
}
