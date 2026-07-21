# demo/13-final-reference

Финальная ветка объединяет category-specific routing, bounded retry, raw deserialization DLT, stateful inbox,
Provider idempotency, reconciliation, controlled replay, audit, owner/SLA и подтверждение business recovery.

```bash
make up
make demo-13
```

Откройте Grafana dashboards 12 и 13, затем DLT Backoffice. Ожидается: transient failure retry-ится; permanent
technical попадает в technical DLT; business rejection не смешивается с ним; partial side effect требует
reconciliation; safe replay не создаёт второй capture; incident закрывается только после business completion.
