# demo/12-dlt-incident-owner-sla

Requires owner and SLA-aware incident workflow. Backoffice shows age, breach state, impact and replay readiness.

Run `make demo-12`; open backoffice and dashboard 11. Expected: assignment removes the unassigned signal and a
deliberately short `PT1S` SLA remains visibly `BREACHED`; after the Provider fix, current replay eligibility becomes
`READY`. Assignment does not erase a historical/current breach.
