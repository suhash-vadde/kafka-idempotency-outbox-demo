#!/usr/bin/env bash
# Same Idempotency-Key twice = same order, one event.
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-123' -d '{"customerId":"cust-1","amount":49.99}'
