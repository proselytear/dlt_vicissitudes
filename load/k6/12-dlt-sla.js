import { check, sleep } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    assignIncident,
    configureProvider,
    confirmOrder,
    dryRunIncident,
    getJson,
    prepareDemo,
    urls,
    waitForDltSummary,
    waitForIncident,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

const ORDER_ID = '00000000-0000-0000-0000-000000012012';

export const options = scenarioOptions('12-dlt-sla', '120s');

export function setup() {
    return prepareDemo({ idempotency: true });
}

export default function () {
    configureProvider('/api/admin/mode/timeout-next/3', 'create recoverable DLT incident');
    const event = confirmOrder(ORDER_ID, 12500, 'RUB', 'publish event requiring incident ownership');
    const incident = waitForIncident(event.eventId, 45);
    configureProvider('/api/admin/mode/healthy', 'provider fix available');

    const blocked = dryRunIncident(incident.incidentId, true);
    const assigned = assignIncident(incident.incidentId, 'payments-oncall', 'PT1S');
    sleep(1.5);
    const summary = waitForDltSummary(
        (value) => value.slaBreached >= 1 && value.withoutOwner === 0,
        'assigned incident breaches short demo SLA',
        30,
    );
    const current = getJson(
        `${urls.dltOperations}/api/dlt/incidents/${incident.incidentId}`,
        'assigned incident snapshot',
    ).data;
    const ready = dryRunIncident(incident.incidentId, true);

    check(blocked, {
        'unowned incident cannot be replayed': (result) => result.status === 'BLOCKED',
        'owner blocker is explicit': (result) => result.blockers.some((item) => item.includes('no owner')),
    });
    check(assigned, {
        'owner team persisted': (value) => value.ownerTeam === 'payments-oncall',
    });
    check(summary, {
        'SLA breach appears in summary': (value) => value.slaBreached >= 1,
        'incident is no longer unassigned': (value) => value.withoutOwner === 0,
    });
    check(current, {
        'incident reports breached SLA': (value) => value.slaState === 'BREACHED',
    });
    check(ready, {
        'owned fixed incident passes dry-run': (result) => result.status === 'READY',
    });
}

export function handleSummary(data) {
    return demoSummary(data, '12-dlt-sla');
}
