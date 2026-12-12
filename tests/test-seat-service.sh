# list seats of concert → A1–A10, free seats show "free": true
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert"}' localhost:50051 ticket.SeatService/ListSeats

# reserve A1 for booking b1 → {"reserved": true}
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b1","event_id":"concert","seat":"A1"}' localhost:50051 ticket.SeatService/ReserveSeat

# same booking again (retry) → {"reserved": true} again, no error (idempotent)
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b1","event_id":"concert","seat":"A1"}' localhost:50051 ticket.SeatService/ReserveSeat

# another booking for the same seat → AlreadyExists
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b2","event_id":"concert","seat":"A1"}' localhost:50051 ticket.SeatService/ReserveSeat

# unknown event → NotFound  
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"opera"}' localhost:50051 ticket.SeatService/ListSeats

# unknown seat → NotFound
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b3","event_id":"concert","seat":"Z99"}' localhost:50051 ticket.SeatService/ReserveSeat

# empty seat → InvalidArgument, "missing field(s): seat"
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b3","event_id":"concert","seat":""}' localhost:50051 ticket.SeatService/ReserveSeat

# wrong booking tries to release A1 → {} (released: false, grpcurl hides false values)
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b2","event_id":"concert","seat":"A1"}' localhost:50051 ticket.SeatService/ReleaseSeat

# right booking releases A1 → {"released": true}
grpcurl -plaintext -proto proto/ticket.proto -d '{"booking_id":"b1","event_id":"concert","seat":"A1"}' localhost:50051 ticket.SeatService/ReleaseSeat

# list again → A1 is free again
grpcurl -plaintext -proto proto/ticket.proto -d '{"event_id":"concert"}' localhost:50051 ticket.SeatService/ListSeats

# in the database → A1 has no booking (NULL), so it's free
docker compose exec -T postgres psql -U ticket -d seats -c "SELECT event_id, seat, booking_id FROM seats WHERE event_id = 'concert' ORDER BY length(seat), seat"