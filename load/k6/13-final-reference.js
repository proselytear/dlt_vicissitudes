import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    assignIncident,
    configureProvider,
    confirmOrder,
    dryRunIncident,
    metricTotal,
    paymentMetrics,
    prepareDemo,
    publishDemoEvent,
    reconcileIncident,
    replayIncident,
    waitForDltSummary,
    waitForIncident,
    waitForIncidents,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

const RECOVERY_ORDER_ID = '00000000-0000-0000-0000-000000013013';

export const options = scenarioOptions('13-final-reference', '180s');

export function setup() {
    const state = prepareDemo({ idempotency: true });
    const metrics = paymentMetrics(() => true, 'final: capture rejection outbox baseline');
    return {
        ...state,
        rejectionPublishedBaseline: metricTotal(metrics, 'business_rejection_published_total'),
    };
}

export default function (data) {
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
    assignIncident(partialIncident.incidentId, 'payments-oncall', 'PT5M');

    const dryRun = dryRunIncident(recoverableIncident.incidentId, true);
    const replay = replayIncident(recoverableIncident.incidentId, true);
    const reconciledPartial = reconcileIncident(partialIncident.incidentId);
    const payment = waitForPayment(
        (state) => state.database.payments === 3
            && state.database.captured === 3
            && state.database.inboxCompleted === 4
            && state.database.inboxUnresolved === 0
            && state.database.businessRejections === 1
            && state.database.reconciliationRequired === 0,
        'final: business outcomes converge',
        60,
    );
    const provider = waitForProvider(
        (state) => state.requests === 6
            && state.captures === 3
            && state.duplicateCaptures === 0,
        'final: provider outcomes converge',
        60,
    );
    const dlt = waitForDltSummary(
        (summary) => summary.total === 3
            && summary.unresolved === 1
            && summary.withoutOwner === 1
            && summary.safeReplayReadyAssumingFixConfirmed === 0,
        'final: replay and provider reconciliation resolve two incidents',
        60,
    );
    const incidents = waitForIncidents(
        (items) => {
            if (!Array.isArray(items) || items.length !== 3) {
                return false;
            }
            const byId = new Map(items.map((item) => [item.incidentId, item]));
            const poisonState = byId.get(poisonIncident.incidentId);
            const partialState = byId.get(partialIncident.incidentId);
            const recoverableState = byId.get(recoverableIncident.incidentId);
            return poisonState && poisonState.resolvedAt === null
                && partialState && partialState.resolvedAt !== null
                && recoverableState && recoverableState.resolvedAt !== null;
        },
        'final: only the exact poison incident remains unresolved',
        60,
    );
    const rejectionOutbox = paymentMetrics(
        (text) => metricTotal(text, 'business_rejection_published_total')
                - data.rejectionPublishedBaseline === 1
            && metricTotal(text, 'business_rejection_outbox_pending') === 0,
        'final: business rejection outbox publishes exactly once and drains',
        30,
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
        'exactly three payments completed': (state) =>
            state.database.payments === 3 && state.database.captured === 3,
        'all four listener-visible events reached a terminal inbox state': (state) =>
            state.database.inboxCompleted === 4 && state.database.inboxUnresolved === 0,
        'business rejection stayed separate': (state) => state.database.businessRejections === 1,
        'partial side effect no longer requires reconciliation': (state) =>
            state.database.reconciliationRequired === 0,
    });
    check(provider, {
        'provider request budget is exact': (state) => state.requests === 6,
        'provider captured exactly three business effects': (state) => state.captures === 3,
        'provider side effects are not duplicated': (state) => state.duplicateCaptures === 0,
        'provider idempotency is enabled': (state) => state.idempotencyEnabled === true,
    });
    check(dlt, {
        'DLT contains exactly the three expected incidents': (summary) => summary.total === 3,
        'only one unowned poison incident remains visible': (summary) =>
            summary.unresolved === 1 && summary.withoutOwner === 1,
        'no unresolved incident is safe-replay-ready assuming the fix is confirmed': (summary) =>
            summary.safeReplayReadyAssumingFixConfirmed === 0,
    });
    check(incidents, {
        'remaining unresolved incident is the exact poison event': (items) =>
            items.some((item) => item.incidentId === poisonIncident.incidentId
                && item.eventId === poison.eventId
                && item.errorCategory === 'PERMANENT_TECHNICAL'
                && item.resolvedAt === null),
        'partial-side-effect incident is resolved by evidence': (items) =>
            items.some((item) => item.incidentId === partialIncident.incidentId
                && item.errorCategory === 'PARTIAL_SIDE_EFFECT'
                && item.resolvedAt !== null),
        'recoverable incident is resolved by controlled replay': (items) =>
            items.some((item) => item.incidentId === recoverableIncident.incidentId
                && item.errorCategory === 'TRANSIENT'
                && item.resolvedAt !== null),
    });
    check(rejectionOutbox, {
        'business rejection route published exactly once': (text) =>
            metricTotal(text, 'business_rejection_published_total')
                - data.rejectionPublishedBaseline === 1,
        'business rejection outbox is drained': (text) =>
            metricTotal(text, 'business_rejection_outbox_pending') === 0,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '13-final-reference');
}
