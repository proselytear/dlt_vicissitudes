# demo/04-non-blocking-retry-ordering-tradeoff

Activates `@RetryableTopic`: main partition continues through retry topics, but completion order is no longer the
source order.

Run `make demo-04`; open dashboards 03/04. Expected: main throughput recovers and out-of-order counter grows.
