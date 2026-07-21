import { check } from 'k6';
import { scenarioOptions } from './lib/config.js';
import {
    configureProvider,
    confirmOrder,
    prepareDemo,
    metricTotal,
    paymentMetrics,
    producerState,
    providerState,
    waitForPayment,
    waitForProvider,
} from './lib/demo.js';
import { demoSummary } from './lib/summary.js';

const POISON_ORDER_ID = '00000000-0000-0000-0000-000000003003';
const PARTITION_KEY = '00000000-0000-0000-0000-000000003000';
const FOLLOWER_COUNT = Number.parseInt(__ENV.PARTITION_FOLLOWER_COUNT || '30', 10);

export const options = scenarioOptions('03-poison-pill-blocks-partition', '90s');

export function setup() {
    const state = prepareDemo({ idempotency: true });
    const metrics = paymentMetrics(() => true, 'capture partition-blocking metric baseline');
    return {
        ...state,
        baseline: {
            blockingEvents: metricTotal(metrics, 'payment_partition_blocking_events_total'),
            retryDuration: metricTotal(metrics, 'payment_retry_duration_seconds_count'),
        },
    };
}

export default function (data) {
    configureProvider('/api/admin/mode/timeout-next/9', 'configure poison record to exhaust all nine deliveries');
    const poison = confirmOrder(
        POISON_ORDER_ID,
        12500,
        'RUB',
        'publish first blocking record',
        PARTITION_KEY,
    );
    for (let index = 0; index < FOLLOWER_COUNT; index += 1) {
        const suffix = String(3100 + index).padStart(12, '0');
        const orderId = `00000000-0000-0000-0000-${suffix}`;
        confirmOrder(
            orderId,
            12500 + index + 1,
            'RUB',
            'publish valid record behind poison',
            PARTITION_KEY,
        );
    }

    const producer = producerState();
    const blockedMetrics = paymentMetrics(
        (text) => metricTotal(text, 'payment_partition_blocked_seconds') >= 2
            && metricTotal(text, 'payment_retry_inflight') >= 1
            && metricTotal(text, 'payment_partition_blocking_events_total')
                - data.baseline.blockingEvents >= 1,
        'poison offset visibly holds its partition before exhaustion',
        45,
    );
    const providerWhileBlocked = providerState();
    const provider = waitForProvider(
        (state) => state.requests >= 10 && state.captures >= 1,
        'partition eventually advances after retry exhaustion',
        70,
    );
    const payment = waitForPayment(
        (state) => state.database.captured >= 1 && state.database.inboxUnresolved >= 1,
        'followers observed after poison recovery',
        70,
    );
    const recoveredMetrics = paymentMetrics(
        (text) => metricTotal(text, 'payment_retry_duration_seconds_count')
            - data.baseline.retryDuration >= 1
            && metricTotal(text, 'payment_partition_blocked_seconds') === 0,
        'blocking duration closes after poison exhaustion',
        70,
    );

    check(poison, {
        'poison has its own business order': (event) => event.orderId === POISON_ORDER_ID,
        'poison uses the fixed partition key': (event) => event.partitionKey === PARTITION_KEY,
    });
    check(producer, {
        'all records were deterministically published': (state) => state.published === FOLLOWER_COUNT + 1,
    });
    check(provider, {
        'poison consumed all nine failure slots': (state) => state.failuresRemaining === 0,
        'followers waited for all poison deliveries': (state) => state.requests >= 10,
        'a follower eventually reached provider': (state) => state.captures >= 1,
    });
    check(blockedMetrics, {
        'partition blocked duration is non-zero before recovery': (text) =>
            metricTotal(text, 'payment_partition_blocked_seconds') >= 2,
        'retry remains in flight while followers wait': (text) =>
            metricTotal(text, 'payment_retry_inflight') >= 1,
    });
    check(providerWhileBlocked, {
        'followers have not crossed the poison offset yet': (state) =>
            state.captures === 0 && state.failuresRemaining > 0,
    });
    check(recoveredMetrics, {
        'full blocked interval is recorded after exhaustion': (text) =>
            metricTotal(text, 'payment_retry_duration_seconds_count') - data.baseline.retryDuration >= 1,
    });
    check(payment, {
        'business processing resumed': (state) => state.database.captured >= 1,
        'poison left unresolved work': (state) => state.database.inboxUnresolved >= 1,
    });
}

export function handleSummary(data) {
    return demoSummary(data, '03-poison-pill-blocks-partition');
}
