# demo/03-blocking-retry-partition-lag

Blocking retry keeps the consumer at the poison offset; valid records with the same key/partition wait behind it.

Run `make demo-03`; open dashboard 04. Expected: one partition lag grows and throughput falls.
