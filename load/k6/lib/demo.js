import { check, fail, sleep } from 'k6';
import { demoCustomerId, urls } from './config.js';
import { expectStatus, getJson, getText, postJson, waitForJson, waitForText } from './http.js';
import http from 'k6/http';

export function assertApplicationsReady() {
    const endpoints = [
        [`${urls.orderProducer}/actuator/health/readiness`, 'order-producer readiness'],
        [`${urls.paymentConsumer}/actuator/health/readiness`, 'payment-consumer readiness'],
        [`${urls.dltOperations}/actuator/health/readiness`, 'dlt-operations readiness'],
        [`${urls.provider}/actuator/health/readiness`, 'provider-simulator readiness'],
    ];
    for (const [url, label] of endpoints) {
        const health = getJson(url, label).data;
        const ok = check(health, { [`${label}: UP`]: (value) => value.status === 'UP' });
        if (!ok) {
            fail(`${label}: application is not UP: ${JSON.stringify(health)}`);
        }
    }
}

export function prepareDemo(options = {}) {
    assertApplicationsReady();
    postJson(`${urls.orderProducer}/api/demo/reset`, null, 'reset order demo');
    postJson(`${urls.dltOperations}/api/dlt/admin/reset`, null, 'reset DLT data');
    postJson(`${urls.provider}/api/admin/reset`, null, 'reset provider');
    const idempotency = options.idempotency !== false;
    postJson(
        `${urls.provider}/api/admin/idempotency/${idempotency ? 'enabled' : 'disabled'}`,
        null,
        `provider idempotency ${idempotency ? 'enabled' : 'disabled'}`,
    );
    postJson(`${urls.provider}/api/admin/mode/healthy`, null, 'provider healthy');
    sleep(0.25);
    return { idempotency };
}

export function publishDemoEvent(path, label) {
    return postJson(`${urls.orderProducer}${path}`, null, label).data;
}

export function confirmOrder(
    orderId,
    amount = 12500,
    currency = 'RUB',
    label = 'confirm order',
    partitionKey = null,
) {
    const command = {
        customerId: demoCustomerId,
        amount,
        currency,
    };
    if (partitionKey) {
        command.partitionKey = partitionKey;
    }
    return postJson(`${urls.orderProducer}/api/orders/${orderId}/confirm`, command, label).data;
}

export function configureProvider(path, label) {
    return postJson(`${urls.provider}${path}`, null, label).data;
}

export function captureAtProvider(eventId, orderId, amount = 12500, currency = 'RUB') {
    return postJson(`${urls.provider}/api/provider/payments/capture`, {
        eventId,
        orderId,
        amount,
        currency,
    }, 'repeat provider capture with the same idempotency key', {
        headers: { 'Idempotency-Key': eventId },
    }).data;
}

export function waitForPayment(predicate, label = 'payment state', timeoutSeconds = 30) {
    return waitForJson(`${urls.paymentConsumer}/api/payments/state`, label, predicate, { timeoutSeconds });
}

export function waitForProvider(predicate, label = 'provider state', timeoutSeconds = 30) {
    return waitForJson(`${urls.provider}/api/admin/stats`, label, predicate, { timeoutSeconds });
}

export function waitForDltSummary(predicate, label = 'DLT summary', timeoutSeconds = 30) {
    return waitForJson(`${urls.dltOperations}/api/dlt/incidents/summary`, label, predicate, { timeoutSeconds });
}

export function waitForIncidents(predicate, label = 'DLT incidents', timeoutSeconds = 30) {
    return waitForJson(`${urls.dltOperations}/api/dlt/incidents?unresolvedOnly=false`, label, predicate,
        { timeoutSeconds });
}

export function waitForIncident(eventId, timeoutSeconds = 30) {
    const incidents = waitForIncidents(
        (items) => Array.isArray(items) && items.some((item) => item.eventId === eventId),
        'DLT incident lookup',
        timeoutSeconds,
    );
    return incidents.find((item) => item.eventId === eventId);
}

export function incidentPayload(incidentId, label = 'incident raw payload') {
    const response = http.get(`${urls.dltOperations}/api/dlt/incidents/${incidentId}/payload`, {
        tags: { name: label },
    });
    expectStatus(response, 200, label);
    return response.body ? String(response.body) : '';
}

export function assignIncident(incidentId, ownerTeam = 'payments-oncall', sla = 'PT5M') {
    return postJson(`${urls.dltOperations}/api/dlt/incidents/${incidentId}/assign`, {
        ownerTeam,
        sla,
    }, 'assign DLT incident').data;
}

export function dryRunIncident(incidentId, fixConfirmed = true) {
    return postJson(`${urls.dltOperations}/api/dlt/incidents/${incidentId}/dry-run`, {
        fixConfirmed,
    }, 'DLT replay dry-run').data;
}

export function replayIncident(incidentId, fixConfirmed = true) {
    return postJson(`${urls.dltOperations}/api/dlt/incidents/${incidentId}/replay`, {
        fixConfirmed,
    }, 'DLT controlled replay').data;
}

export function reconcileIncident(incidentId, resolution = 'Provider capture verified by demo operator') {
    return postJson(`${urls.dltOperations}/api/dlt/incidents/${incidentId}/reconcile`, {
        resolution,
    }, 'reconcile provider capture').data;
}

export function paymentMetrics(predicate, label, timeoutSeconds = 30) {
    return waitForText(`${urls.paymentConsumer}/actuator/prometheus`, label, predicate, { timeoutSeconds });
}

export function dltMetrics(predicate, label, timeoutSeconds = 30) {
    return waitForText(`${urls.dltOperations}/actuator/prometheus`, label, predicate, { timeoutSeconds });
}

export function producerState() {
    return getJson(`${urls.orderProducer}/api/demo/state`, 'order producer state').data;
}

export function providerState() {
    return getJson(`${urls.provider}/api/admin/stats`, 'provider stats').data;
}

export function dltSummary() {
    return getJson(`${urls.dltOperations}/api/dlt/incidents/summary`, 'DLT summary snapshot').data;
}

export function metricValue(text, metricName) {
    const expression = new RegExp(`^${metricName}(?:\\{[^}]*\\})?\\s+([0-9.eE+-]+)$`, 'm');
    const match = expression.exec(text);
    return match ? Number(match[1]) : null;
}

export function metricTotal(text, metricName) {
    const escaped = metricName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const expression = new RegExp(`^${escaped}(?:\\{[^}]*\\})?\\s+([0-9.eE+-]+)$`, 'gm');
    let total = 0;
    let found = false;
    let match;
    while ((match = expression.exec(text)) !== null) {
        total += Number(match[1]);
        found = true;
    }
    return found ? total : 0;
}

export { getJson, getText, postJson, urls };
