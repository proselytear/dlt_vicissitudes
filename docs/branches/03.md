# demo/03-blocking-retry-partition-lag

Blocking retry keeps the consumer at the poison offset; valid records with the same key/partition wait behind it.

The branch commits `DEMO_BLOCKING_RETRIES=8`: one initial delivery plus eight retries keeps the partition at the
same offset long enough to observe the incident.

Run `make demo-03`; open dashboard 04. Expected: one partition lag grows and throughput falls until the ninth
failed delivery is routed to DLT.
