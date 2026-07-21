# demo/01-transient-retry-success

Adds bounded blocking retry for transient Provider failures. The deterministic scenario returns two timeouts and
succeeds on the third delivery.

Run `make demo-01`; open dashboard 03. Expected: retry attempts grow, event completes, DLT remains 0.
