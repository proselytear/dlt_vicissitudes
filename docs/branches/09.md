# demo/09-naive-replay-duplicate-side-effect

Provider idempotency is disabled and DLT Operations uses naive replay. A capture committed before an error is
executed again.

Run `make demo-09`; open dashboard 09. Expected: provider capture count for one order becomes 2.
