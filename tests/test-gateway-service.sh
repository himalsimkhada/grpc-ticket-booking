# 1. book a seat → 201, CONFIRMED
curl -i -X POST localhost:8080/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A1","customer":"himal"}'

# 2. same seat → 409
curl -i -X POST localhost:8080/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A1","customer":"someone"}'

# 3. payment slow → 504 after ~3.5s, circuit OPEN
curl -X POST localhost:8080/admin/payment-mode -H 'content-type: application/json' -d '{"mode":"slow","delay_seconds":3}'
curl -i -X POST localhost:8080/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A2","customer":"himal"}'
curl localhost:8080/admin/circuits

# 4. while open → 503 in milliseconds
curl -i -X POST localhost:8080/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A3","customer":"himal"}'

# 5. payment normal, wait 10s → 201, circuit CLOSED
curl -X POST localhost:8080/admin/payment-mode -H 'content-type: application/json' -d '{"mode":"normal"}'
sleep 10
curl -i -X POST localhost:8080/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A4","customer":"himal"}'
curl localhost:8080/admin/circuits

# 6. seats → A2 and A3 are free again (released after the failed payments)
curl localhost:8080/events/concert/seats