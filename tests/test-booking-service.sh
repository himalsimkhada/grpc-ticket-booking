# make sure payment is normal
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"normal"}' localhost:50053 ticket.PaymentService/SetMode

# 1. normal booking → status CONFIRMED, with bookingId and paymentId
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A1","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking

# 2. same seat again → AlreadyExists (business error: no retry, circuit stays CLOSED)
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A1","customer":"someone"}' localhost:50052 ticket.BookingService/CreateBooking

# 3. empty seat → InvalidArgument
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking

# 4. payment slow (3s) → 3 attempts × 1s deadline + backoff, DeadlineExceeded after ~3.5s; seat A2 released; circuit OPEN
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"slow","delay_seconds":3}' localhost:50053 ticket.PaymentService/SetMode
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A2","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking
grpcurl -plaintext -proto proto/ticket.proto -d '{}' localhost:50052 ticket.BookingService/GetResilienceStatus

# 5. while OPEN → Unavailable "circuit for payment-service is OPEN" in milliseconds, payment is not called
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A3","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking

# 6. payment healthy again, wait 10s (HALF_OPEN), book → test call succeeds, CONFIRMED, circuit CLOSED
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"normal"}' localhost:50053 ticket.PaymentService/SetMode
sleep 10
grpcurl -plaintext -proto proto/ticket.proto -d '{}' localhost:50052 ticket.BookingService/GetResilienceStatus
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A4","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking
grpcurl -plaintext -proto proto/ticket.proto -d '{}' localhost:50052 ticket.BookingService/GetResilienceStatus

# 7. payment flaky (30%) → retries hide most failures, bookings mostly CONFIRMED; look for "retrying" in the logs
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"flaky","fail_rate":0.3}' localhost:50053 ticket.PaymentService/SetMode
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A5","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A6","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert","seat":"A7","customer":"himal"}' localhost:50052 ticket.BookingService/CreateBooking
grpcurl -plaintext -proto proto/ticket.proto -d '{"mode":"normal"}' localhost:50053 ticket.PaymentService/SetMode

# what happened: bookings with status and reason, and which seats are taken (A2, A3 free again)
docker compose exec -T postgres psql -U ticket -d bookings -c "SELECT seat, status, reason FROM bookings ORDER BY created_at"
docker compose exec -T postgres psql -U ticket -d seats -c "SELECT seat, booking_id FROM seats WHERE event_id = 'concert' AND booking_id IS NOT NULL"

# metrics: retries, circuit changes, attempts per call
curl -s localhost:9466/metrics | grep -E "^(booking_bookings_total|resilience_|grpc_client_attempt_started_total)"