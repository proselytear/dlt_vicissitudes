import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    assignIncident,
    configureProvider,
    confirmOrder,
    dryRunIncident,
    prepareDemo,
    publishDemoEvent,
    reconcileIncident,
    replayIncident,
    waitForDltSummary,
    waitForIncident,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

const RECOVERY_ORDER_ID = '00000000-0000-0000-0000-000000013013';

export const options = scenarioOptions('13-final-reference', '180s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    const valid = publishDemoEvent('/api/demo/events/valid', 'final: publish happy-path event');
    waitForProvider((state) => state.captures >= 1, 'final: happy-path capture');

    const rejection = publishDemoEvent('/api/demo/events/negative-amount', 'final: publish business rejection');
    waitForPayment(
        (state) => state.database.businessRejections >= 1,
        'final: business rejection separated',
    );

    const poison = publishDemoEvent('/api/demo/events/broken-json', 'final: publish deserialization poison pill');
    const poisonIncident = waitForIncident(poison.eventId, 40);

    const partial = publishDemoEvent('/api/demo/events/partial-side-effect', 'final: publish partial side effect');
    const partialIncident = waitForIncident(partial.eventId, 40);

    configureProvider('/api/admin/mode/timeout-next/3', 'final: exhaust recoverable provider failure');
    const recoverable = confirmOrder(
        RECOVERY_ORDER_ID,
        12500,
        'RUB',
        'final: publish recoverable technical failure',
    );
    const recoverableIncident = waitForIncident(recoverable.eventId, 45);
    configureProvider('/api/admin/mode/healthy', 'final: provider recovered');
    configureProvider('/api/admin/idempotency/enabled', 'final: provider idempotency enabled');
    assignIncident(recoverableIncident.incidentId, 'payments-oncall', 'PT5M');

    const dryRun = dryRunIncident(recoverableIncident.incidentId, true);
    const replay = replayIncident(recoverableIncident.incidentId, true);
    const reconciledPartial = reconcileIncident(partialIncident.incidentId);
    const payment = waitForPayment(
        (state) => state.database.captured >= 3
            && state.database.businessRejections >= 1
            && state.database.reconciliationRequired === 0,
        'final: business outcomes converge',
        60,
    );
    const provider = waitForProvider(
        (state) => state.captures >= 3,
        'final: provider outcomes converge',
        60,
    );
    const dlt = waitForDltSummary(
        (summary) => summary.total >= 3 && summary.unresolved === 1,
        'final: replay and provider reconciliation resolve two incidents',
        60,
    );

    check({ valid, rejection, poison, partial, recoverable }, {
        'five final-reference inputs are distinct': (events) =>
            new Set(Object.values(events).map((event) => event.eventId)).size === 5,
    });
    check({ poisonIncident, partialIncident, recoverableIncident }, {
        'technical failures became managed incidents': (incidents) =>
            Object.values(incidents).every((incident) => Boolean(incident.incidentId)),
    });
    check(dryRun, {
        'controlled replay dry-run is ready': (result) => result.status === 'READY',
    });
    check(replay, {
        'controlled replay uses dedicated topic': (result) =>
            result.status === 'PUBLISHED' && result.destinationTopic === 'order-events-replay',
    });
    check(reconciledPartial, {
        'partial side effect was closed only after provider evidence': (incident) =>
            incident.replayStatus === 'SUCCEEDED'
            && incident.resolution.includes('providerOperationId='),
    });
    check(payment, {
        'happy, replayed and reconciled payments completed': (state) => state.database.captured >= 3,
        'business rejection stayed separate': (state) => state.database.businessRejections === 1,
        'partial side effect no longer requires reconciliation': (state) =>
            state.database.reconciliationRequired === 0,
    });
    check(provider, {
        'provider side effects are not duplicated': (state) => state.duplicateCaptures === 0,
        'provider idempotency is enabled': (state) => state.idempotencyEnabled === true,
    });
    check(dlt, {
        'poison incident remains visible': (summary) => summary.unresolved === 1,
        'replay and reconciliation no longer inflate unresolved count': (summary) => summary.unresolved === 1,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '13-final-reference');
}
