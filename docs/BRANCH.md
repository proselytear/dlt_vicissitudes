# demo/00-happy-path

Baseline: valid `ORDER_CONFIRMED` is deserialized, validated, persisted, captured at Provider and marked COMPLETED.

Run `make demo-00`; open dashboard 01. Expected: completion ≈ 100%, low lag, DLT ingress 0, unresolved 0.
