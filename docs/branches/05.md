# demo/05-dlt-main-consumer-recovers

An unsupported schema is classified as permanent technical, so `DeadLetterPublishingRecoverer` immediately moves
the record to technical DLT without useless retry. Main processing continues.

Run `make demo-05`; open dashboard 05. Expected: main lag normalizes while DLT ingress grows.
