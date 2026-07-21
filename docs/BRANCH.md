# demo/02-permanent-error-useless-retry

Intentionally misclassifies `NegativeAmountException` as retryable. The payload cannot improve while waiting.

Run `make demo-02`; open dashboard 03. Expected: identical error repeats, duration/attempts grow, no completion.
