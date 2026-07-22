import { check, sleep } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    configureProvider,
    captureAtProvider,
    confirmOrder,
    dryRunIncident,
    prepareDemo,
    providerState,
    replayIncident,
    waitForDltSummary,
    waitForIncident,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

const ORDER_ID = '00000000-0000-0000-0000-000000011011';

export const options = scenarioOptions('11-safe-replay', '120s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    configureProvider('/api/admin/mode/timeout-next/3', 'exhaust original provider retries');
    const event = confirmOrder(ORDER_ID, 12500, 'RUB', 'publish recoverable valid event');
    const incident = waitForIncident(event.eventId, 45);

    configureProvider('/api/admin/mode/healthy', 'confirm provider fix');
    configureProvider('/api/admin/idempotency/enabled', 'ensure provider idempotency');
    const dryRun = dryRunIncident(incident.incidentId, true);
    const replay = replayIncident(incident.incidentId, true);

    const payment = waitForPayment(
        (state) => state.database.captured >= 1,
        'replayed business effect completes',
        50,
    );
    const provider = waitForProvider(
        (state) => state.captures >= 1,
        'provider capture after controlled replay',
        50,
    );
    const idempotentRepeat = captureAtProvider(event.eventId, event.orderId, 12500, 'RUB');
    const providerAfterIdempotentRepeat = waitForProvider(
        (state) => state.captures === 1 && state.idempotencyHits >= 1,
        'provider deduplicates the same business command by event id',
    );
    const dlt = waitForDltSummary(
        (summary) => summary.total >= 1 && summary.unresolved === 0,
        'incident reconciled after business completion',
        50,
    );
    const repeatedReplay = replayIncident(incident.incidentId, true);
    const requestsBeforeRepeatedReplay = providerAfterIdempotentRepeat.requests;
    sleep(1);
    const providerAfterRepeatedReplay = providerState();

    check(dryRun, {
        'dry-run declares event ready': (result) => result.status === 'READY',
        'dry-run has no blockers': (result) => Array.isArray(result.blockers) && result.blockers.length === 0,
    });
    check(replay, {
        'controlled replay published': (result) => result.status === 'PUBLISHED',
        'controlled replay uses replay topic': (result) => result.destinationTopic === 'order-events-replay',
    });
    check(payment, {
        'payment completed exactly once': (state) => state.database.captured === 1,
    });
    check(provider, {
        'provider captured exactly once': (state) => state.captures === 1,
        'safe replay caused no duplicate': (state) => state.duplicateCaptures === 0,
        'provider idempotency is enabled': (state) => state.idempotencyEnabled === true,
    });
    check(idempotentRepeat, {
        'provider reports an idempotency hit': (response) =>
            response.status === 'CAPTURED' && response.idempotencyHit === true,
    });
    check(providerAfterIdempotentRepeat, {
        'idempotency hit does not create another capture': (state) =>
            state.captures === 1 && state.idempotencyHits >= 1 && state.duplicateCaptures === 0,
    });
    check(dlt, {
        'recovered incident is resolved': (summary) => summary.unresolved === 0,
    });
    check(repeatedReplay, {
        'resolved incident cannot be replayed twice': (result) => result.status === 'BLOCKED',
    });
    check(providerAfterRepeatedReplay, {
        'repeated replay leaves one provider capture': (state) => state.captures === 1,
        'provider still reports no duplicate': (state) => state.duplicateCaptures === 0,
        'blocked repeated replay causes no provider request': (state) =>
            state.requests === requestsBeforeRepeatedReplay,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '11-safe-replay');
}
