function value(data, metric, field) {
    const entry = data.metrics && data.metrics[metric];
    return entry && entry.values && entry.values[field] !== undefined ? entry.values[field] : 0;
}

function failedChecks(group, failures = []) {
    if (!group) {
        return failures;
    }
    for (const check of Object.values(group.checks || {})) {
        if ((check.fails || 0) > 0) {
            failures.push(`${check.name}: ${check.fails} failed`);
        }
    }
    for (const child of Object.values(group.groups || {})) {
        failedChecks(child, failures);
    }
    return failures;
}

export function demoSummary(data, stage) {
    const checksPassed = value(data, 'checks', 'passes');
    const checksFailed = value(data, 'checks', 'fails');
    const requests = value(data, 'http_reqs', 'count');
    const failedRate = value(data, 'http_req_failed', 'rate');
    const p95 = value(data, 'http_req_duration', 'p(95)');
    const failures = failedChecks(data.root_group);
    const failureLines = failures.length > 0
        ? ['  failed checks:', ...failures.map((failure) => `    - ${failure}`)]
        : [];
    return {
        stdout: [
            '',
            `DLT Vicissitudes ${stage}: scenario summary`,
            `  checks: ${checksPassed} passed, ${checksFailed} failed`,
            `  HTTP requests: ${requests}, failed rate: ${(failedRate * 100).toFixed(2)}%`,
            `  HTTP p(95): ${Number(p95).toFixed(2)} ms`,
            ...failureLines,
            '  authoritative verdict: k6 process exit code and threshold output',
            '',
        ].join('\n'),
    };
}
