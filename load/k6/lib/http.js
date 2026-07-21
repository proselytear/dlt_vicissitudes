import http from 'k6/http';
import { check, fail, sleep } from 'k6';

const JSON_HEADERS = Object.freeze({ 'Content-Type': 'application/json' });

function responsePreview(response) {
    const body = response && response.body ? String(response.body) : '<empty>';
    return body.length > 500 ? `${body.slice(0, 500)}...` : body;
}

export function expectStatus(response, expected, label) {
    const accepted = Array.isArray(expected) ? expected : [expected];
    const ok = check(response, {
        [`${label}: HTTP ${accepted.join('|')}`]: (res) => accepted.includes(res.status),
    });
    if (!ok) {
        fail(`${label}: expected HTTP ${accepted.join('|')}, got ${response.status}: ${responsePreview(response)}`);
    }
    return response;
}

export function parseJson(response, label) {
    try {
        return response.json();
    } catch (error) {
        fail(`${label}: response is not JSON: ${error}; body=${responsePreview(response)}`);
        return null;
    }
}

export function getJson(url, label, params = {}) {
    const response = http.get(url, {
        ...params,
        tags: { name: label, ...(params.tags || {}) },
    });
    expectStatus(response, 200, label);
    return { response, data: parseJson(response, label) };
}

export function postJson(url, body, label, params = {}) {
    const payload = body === undefined || body === null ? null : JSON.stringify(body);
    const response = http.post(url, payload, {
        ...params,
        headers: { ...JSON_HEADERS, ...(params.headers || {}) },
        tags: { name: label, ...(params.tags || {}) },
    });
    expectStatus(response, 200, label);
    return { response, data: parseJson(response, label) };
}

export function getText(url, label, params = {}) {
    const response = http.get(url, {
        ...params,
        tags: { name: label, ...(params.tags || {}) },
    });
    expectStatus(response, 200, label);
    return response.body ? String(response.body) : '';
}

export function waitForJson(url, label, predicate, options = {}) {
    const timeoutSeconds = options.timeoutSeconds || 25;
    const intervalSeconds = options.intervalSeconds || 0.25;
    const started = Date.now();
    let lastData = null;
    let lastResponse = null;

    while ((Date.now() - started) / 1000 < timeoutSeconds) {
        lastResponse = http.get(url, { tags: { name: `${label}:poll` } });
        if (lastResponse.status === 200) {
            try {
                lastData = lastResponse.json();
                if (predicate(lastData)) {
                    const ok = check(lastResponse, { [`${label}: condition reached`]: () => true });
                    if (!ok) {
                        fail(`${label}: unexpected check failure`);
                    }
                    return lastData;
                }
            } catch (ignored) {
                lastData = null;
            }
        }
        sleep(intervalSeconds);
    }

    check(lastResponse || {}, { [`${label}: condition reached`]: () => false });
    fail(`${label}: condition was not reached in ${timeoutSeconds}s; last=${JSON.stringify(lastData)}`);
    return null;
}

export function waitForText(url, label, predicate, options = {}) {
    const timeoutSeconds = options.timeoutSeconds || 25;
    const intervalSeconds = options.intervalSeconds || 0.25;
    const started = Date.now();
    let lastBody = '';
    let lastResponse = null;

    while ((Date.now() - started) / 1000 < timeoutSeconds) {
        lastResponse = http.get(url, { tags: { name: `${label}:poll` } });
        if (lastResponse.status === 200) {
            lastBody = lastResponse.body ? String(lastResponse.body) : '';
            if (predicate(lastBody)) {
                const ok = check(lastResponse, { [`${label}: condition reached`]: () => true });
                if (!ok) {
                    fail(`${label}: unexpected check failure`);
                }
                return lastBody;
            }
        }
        sleep(intervalSeconds);
    }

    check(lastResponse || {}, { [`${label}: condition reached`]: () => false });
    fail(`${label}: text condition was not reached in ${timeoutSeconds}s; last=${lastBody.slice(0, 500)}`);
    return '';
}
