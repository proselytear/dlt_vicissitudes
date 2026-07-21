import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    dltMetrics,
    metricValue,
    metricTotal,
    prepareDemo,
    publishDemoEvent,
    replayIncident,
    waitForDltSummary,
    waitForIncident,
    waitForIncidents,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('10-replay-loop', '90s');

export function setup() {
    const state = prepareDemo({ idempotency: true });
    const metrics = dltMetrics(() => true, 'capture replay-loop metric baseline');
    return { ...state, loopBaseline: metricTotal(metrics, 'dlt_replay_loop_detected_total') };
}

export default function (data) {
    const event = publishDemoEvent('/api/demo/events/unsupported-schema', 'publish replay-ineligible payload');
    const originalIncident = waitForIncident(event.eventId, 40);
    const replays = [replayIncident(originalIncident.incidentId, false)];

    let incidents = [];
    for (let expected = 2; expected <= 3; expected += 1) {
        incidents = waitForIncidents(
            (items) => items.filter((item) => item.eventId === event.eventId).length >= expected,
            'next bounded replay-loop incident indexed',
            30,
        );
        const latest = incidents
            .filter((item) => item.eventId === event.eventId && item.errorCategory === 'REPLAY_FAILURE')
            .sort((left, right) => Date.parse(right.firstFailureAt) - Date.parse(left.firstFailureAt))[0];
        replays.push(replayIncident(latest.incidentId, false));
    }

    incidents = waitForIncidents(
        (items) => items.filter((item) => item.eventId === event.eventId).length >= 4,
        'three physical replay loops indexed',
        30,
    );
    const latest = incidents
        .filter((item) => item.eventId === event.eventId && item.errorCategory === 'REPLAY_FAILURE')
        .sort((left, right) => Date.parse(right.firstFailureAt) - Date.parse(left.firstFailureAt))[0];
    const ceiling = replayIncident(latest.incidentId, false);
    const summary = waitForDltSummary(
        (value) => value.total >= 4 && value.unresolved >= 4,
        'bounded replay loop reaches its physical ceiling',
        30,
    );
    const metrics = dltMetrics(
        (text) => {
            return metricTotal(text, 'dlt_replay_loop_detected_total') - data.loopBaseline >= 3;
        },
        'replay loop counter increments',
        45,
    );

    check(replays, {
        'three naive replays were published': (items) =>
            items.length === 3 && items.every((result) => result.status === 'PUBLISHED'),
        'every loop used the original topic': (items) =>
            items.every((result) => result.destinationTopic === 'order-events'),
    });
    check(summary, {
        'loop created three bounded DLT descendants': (value) => value.total >= 4,
    });
    check(incidents, {
        'replay failure category is visible': (items) =>
            items.some((item) => item.errorCategory === 'REPLAY_FAILURE'),
    });
    check(ceiling, {
        'fourth replay is blocked by lineage budget': (result) => result.status === 'BLOCKED',
        'physical ceiling is explicit': (result) =>
            result.blockers.some((blocker) => blocker.includes('physical demo safety limit')),
    });
    check(metrics, {
        'all three loops increment telemetry': (text) =>
            metricTotal(text, 'dlt_replay_loop_detected_total') - data.loopBaseline >= 3,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '10-replay-loop');
}
