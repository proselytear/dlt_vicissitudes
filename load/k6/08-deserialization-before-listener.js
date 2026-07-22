import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    incidentPayload,
    metricTotal,
    paymentMetrics,
    prepareDemo,
    publishDemoEvent,
    waitForIncidents,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('08-deserialization-before-listener', '75s');

export function setup() {
    const state = prepareDemo({ idempotency: true });
    const metrics = paymentMetrics(() => true, 'capture deserialization metric baseline');
    return {
        ...state,
        baseline: {
            listenerNotInvoked: metricTotal(metrics, 'kafka_listener_not_invoked_total'),
            rawPayloadDlt: metricTotal(metrics, 'kafka_raw_payload_dlt_total'),
        },
    };
}

export default function (data) {
    const broken = publishDemoEvent('/api/demo/events/broken-json', 'publish broken JSON bytes');
    const unknownEnum = publishDemoEvent('/api/demo/events/unknown-enum', 'publish JSON with unknown enum');
    const eventIds = new Set([broken.eventId, unknownEnum.eventId]);

    const incidents = waitForIncidents(
        (items) => Array.isArray(items) && items.filter((item) => eventIds.has(item.eventId)).length === 2,
        'both poison pills indexed before listener',
        40,
    ).filter((item) => eventIds.has(item.eventId));

    const rawPayloads = incidents.map((incident) => incidentPayload(
        incident.incidentId,
        'raw incident payload',
    ));
    const metrics = paymentMetrics(
        (text) => {
            return metricTotal(text, 'kafka_listener_not_invoked_total')
                    - data.baseline.listenerNotInvoked >= 2
                && metricTotal(text, 'kafka_raw_payload_dlt_total') - data.baseline.rawPayloadDlt >= 2;
        },
        'listener-not-invoked metric increments',
        40,
    );

    check(incidents, {
        'two deserialization incidents persisted': (items) => items.length === 2,
        'exception metadata is present': (items) => items.every((item) =>
            item.exceptionClass.includes('DeserializationException')),
        'raw payload is not exposed in incident list': (items) => items.every((item) =>
            !Object.prototype.hasOwnProperty.call(item, 'rawPayload')),
    });
    check(rawPayloads, {
        'broken bytes preserved verbatim': (payloads) => payloads.some((payload) => payload.includes('BROKEN')),
        'unknown enum bytes preserved verbatim': (payloads) =>
            payloads.some((payload) => payload.includes('ORDER_CANCELLED')),
    });
    check(metrics, {
        'listener body was not invoked twice in this run': (text) =>
            metricTotal(text, 'kafka_listener_not_invoked_total') - data.baseline.listenerNotInvoked >= 2,
        'two raw payloads reached DLT in this run': (text) =>
            metricTotal(text, 'kafka_raw_payload_dlt_total') - data.baseline.rawPayloadDlt >= 2,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '08-deserialization-before-listener');
}
