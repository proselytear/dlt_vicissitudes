# demo/05-dlt-main-consumer-recovers

After bounded exhaustion `DeadLetterPublishingRecoverer` moves the record to technical DLT and main processing
continues.

Run `make demo-05`; open dashboard 05. Expected: main lag normalizes while DLT ingress grows.
