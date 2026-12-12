-- Runs once, when the Postgres volume is created empty.
-- One database per service: seats comes from POSTGRES_DB, these are the others.
-- Services never read each other's databases; they only talk over gRPC.
CREATE DATABASE payments;
CREATE DATABASE bookings;