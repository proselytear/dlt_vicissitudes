# demo/11-safe-replay-inbox-idempotency

Activates payload/schema/staleness/business-state checks, stateful inbox, Provider idempotency, replay lock,
rate limit, max attempts, dry-run and audit.

Run `make demo-11`; open dashboard 10. Expected: replay succeeds without a second capture.
