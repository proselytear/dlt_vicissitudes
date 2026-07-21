import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    prepareDemo,
    publishDemoEvent,
    replayIncident,
    waitForIncident,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('09-naive-replay-duplicates', '90s');

export function setup() {
    return prepareDemo({ idempotency: false });
}

export default function () {
    const event = publishDemoEvent('/api/demo/events/partial-side-effect', 'commit capture then fail response');
    const incident = waitForIncident(event.eventId, 40);
    const beforeReplay = waitForProvider(
        (state) => state.captures >= 1,
        'first provider side effect committed',
    );

    const replay = replayIncident(incident.incidentId, false);
    const afterReplay = waitForProvider(
        (state) => state.captures >= 2 && state.duplicateCaptures >= 1,
        'naive replay duplicates provider side effect',
        45,
    );

    check(beforeReplay, {
        'first failed call still captured once': (state) => state.captures === 1,
        'provider idempotency is disabled': (state) => state.idempotencyEnabled === false,
    });
    check(replay, {
        'naive replay was published': (result) => result.status === 'PUBLISHED',
        'naive replay returns to original topic': (result) => result.destinationTopic === 'order-events',
    });
    check(afterReplay, {
        'provider capture executed twice': (state) => state.captures === 2,
        'duplicate side effect detected': (state) => state.duplicateCaptures >= 1,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '09-naive-replay-duplicates');
}
