export const urls = Object.freeze({
    orderProducer: __ENV.ORDER_PRODUCER_URL || 'http://localhost:8080',
    paymentConsumer: __ENV.PAYMENT_CONSUMER_URL || 'http://localhost:8081',
    dltOperations: __ENV.DLT_OPERATIONS_URL || 'http://localhost:8082',
    provider: __ENV.PROVIDER_URL || 'http://localhost:8083',
});

export const demoCustomerId = '00000000-0000-0000-0000-000000001001';

export function scenarioOptions(stage, maxDuration = '60s', extraThresholds = {}) {
    const scenarioName = `demo_${stage.replace(/[^a-zA-Z0-9_]/g, '_')}`;
    return {
        discardResponseBodies: false,
        systemTags: ['status', 'method', 'name', 'group', 'check', 'error', 'error_code',
            'scenario', 'expected_response'],
        scenarios: {
            [scenarioName]: {
                executor: 'shared-iterations',
                vus: 1,
                iterations: 1,
                maxDuration,
            },
        },
        thresholds: {
            checks: ['rate==1'],
            http_req_failed: ['rate==0'],
            http_req_duration: ['p(95)<5000'],
            ...extraThresholds,
        },
        tags: {
            demo_stage: stage,
            test_type: 'conference_demo',
        },
    };
}
