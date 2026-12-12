# set mode normal → {"mode": "normal", "delaySeconds": 3, "failRate": 0.5}
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"normal"}' localhost:50053 ticket.PaymentService/SetMode

# charge booking b1 → {"paymentId": "..."}
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b1","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge

# same booking again (retry) → same paymentId as above, not charged twice
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b1","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge

# empty booking_id → InvalidArgument
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge

# amount 0 → InvalidArgument
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b2","amount_cents":0}' localhost:50053 ticket.PaymentService/Charge

# unknown mode → InvalidArgument
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"broken"}' localhost:50053 ticket.PaymentService/SetMode

# mode down, then charge → Unavailable
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"down"}' localhost:50053 ticket.PaymentService/SetMode
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b3","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge

# mode flaky with fail_rate 1.0 (always fails), then charge → Unavailable
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"flaky","fail_rate":1.0}' localhost:50053 ticket.PaymentService/SetMode
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b4","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge

# mode slow (2s), charge with a 1s deadline → DeadlineExceeded, and b5 is NOT charged
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"slow","delay_seconds":2}' localhost:50053 ticket.PaymentService/SetMode
grpcurl -plaintext -max-time 1 -proto proto/ticket.proto -d '{"booking_id":"b5","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge
sleep 2

# back to normal (fail_rate back to 0.5), charge works again → {"paymentId": "..."}
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"normal","fail_rate":0.5}' localhost:50053 ticket.PaymentService/SetMode
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b6","amount_cents":4999}' localhost:50053 ticket.PaymentService/Charge

# which bookings were really charged → b1 and b6 only (b3, b4, b5 failed or were cancelled)
docker compose exec -T postgres psql -U ticket -d payments -c "SELECT booking_id, payment_id FROM payments ORDER BY created_at"