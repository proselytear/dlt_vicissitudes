import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    configureProvider,
    metricValue,
    metricTotal,
    paymentMetrics,
    prepareDemo,
    publishDemoEvent,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

export const options = scenarioOptions('04-non-blocking-retry-ordering', '90s');

export function setup() {
    const state = prepareDemo({ idempotency: true });
    const metrics = paymentMetrics(() => true, 'capture ordering metric baseline');
    return { ...state, outOfOrderBaseline: metricTotal(metrics, 'payment_out_of_order_detected_total') };
}

export default function (data) {
    configureProvider('/api/admin/mode/timeout-next/1', 'fail first ordered event once');
    const events = publishDemoEvent('/api/demo/events/ordered-sequence', 'publish ordered sequence 1,2,3');
    const provider = waitForProvider(
        (state) => state.requests >= 4 && state.captures === 3,
        'main flow advances while first record waits in retry topic',
        45,
    );
    const payment = waitForPayment(
        (state) => state.retryMode === 'non-blocking' && state.database.captured === 3,
        'non-blocking listener state',
        45,
    );
    const metrics = paymentMetrics(
        (text) => metricTotal(text, 'payment_out_of_order_detected_total') - data.outOfOrderBaseline >= 1,
        'out-of-order completion is observed',
        45,
    );

    check(events, {
        'three ordered events published': (items) => Array.isArray(items) && items.length === 3,
        'sequence numbers are deterministic': (items) => items.map((item) => item.sequence).join(',') === '1,2,3',
        'events are separate business orders': (items) => new Set(items.map((item) => item.orderId)).size === 3,
        'all records share one Kafka key': (items) => new Set(items.map((item) => item.partitionKey)).size === 1,
        'all records share one sequence key': (items) => new Set(items.map((item) => item.sequenceGroupId)).size === 1,
    });
    check(payment, {
        'listener is in non-blocking mode': (state) => state.retryMode === 'non-blocking',
        'all three business effects completed': (state) => state.database.captured === 3,
    });
    check(provider, {
        'one injected timeout was consumed': (state) => state.failuresRemaining === 0,
        'provider captured all three orders exactly once': (state) => state.captures === 3,
        'retry added one provider request': (state) => state.requests >= 4,
    });
    check(metrics, {
        'ordering trade-off is visible': (text) =>
            metricTotal(text, 'payment_out_of_order_detected_total') - data.outOfOrderBaseline >= 1,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '04-non-blocking-retry-ordering');
}
