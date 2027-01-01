CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.customers (
 id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.drivers (
 id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.vehicles (
 id uuid PRIMARY KEY, driver_id uuid NOT NULL REFERENCES ops.drivers,
 created_at timestamptz NOT NULL DEFAULT now(), UNIQUE(id,driver_id)
);
CREATE TABLE IF NOT EXISTS ops.pricing_rules (
 id uuid PRIMARY KEY, base_fare numeric(12,2) NOT NULL CHECK(base_fare>=0),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.bookings (
 id uuid PRIMARY KEY, customer_id uuid NOT NULL REFERENCES ops.customers,
 zone_id smallint NOT NULL CHECK(zone_id BETWEEN 1 AND 263),
 status text NOT NULL CHECK(status IN ('requested','assigned','completed','cancelled')),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pending_bookings ON ops.bookings(zone_id,created_at) WHERE status='requested';
CREATE TABLE IF NOT EXISTS ops.trips (
 id uuid PRIMARY KEY, booking_id uuid NOT NULL UNIQUE REFERENCES ops.bookings,
 vehicle_id uuid NOT NULL, driver_id uuid NOT NULL,
 FOREIGN KEY(vehicle_id,driver_id) REFERENCES ops.vehicles(id,driver_id),
 pricing_id uuid REFERENCES ops.pricing_rules,
 pickup_at timestamptz NOT NULL, dropoff_at timestamptz CHECK(dropoff_at>=pickup_at),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.payments (
 id uuid PRIMARY KEY, booking_id uuid NOT NULL REFERENCES ops.bookings,
 amount numeric(12,2) NOT NULL CHECK(amount>0), created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.refunds (
 id uuid PRIMARY KEY, payment_id uuid NOT NULL REFERENCES ops.payments,
 amount numeric(12,2) NOT NULL CHECK(amount>0), created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.locations (
 vehicle_id uuid REFERENCES ops.vehicles, observed_at timestamptz,
 latitude double precision NOT NULL CHECK(latitude BETWEEN -90 AND 90),
 longitude double precision NOT NULL CHECK(longitude BETWEEN -180 AND 180),
 PRIMARY KEY(vehicle_id,observed_at)
);
CREATE TABLE IF NOT EXISTS ops.outbox_events (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, booking_id uuid NOT NULL,
 operation text NOT NULL, payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE OR REPLACE FUNCTION ops.emit_booking() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO ops.outbox_events(booking_id,operation,payload)
 VALUES (coalesce(NEW.id,OLD.id),TG_OP,coalesce(to_jsonb(NEW),to_jsonb(OLD)));
 RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER booking_changes AFTER INSERT OR UPDATE OR DELETE ON ops.bookings
 FOR EACH ROW EXECUTE FUNCTION ops.emit_booking();
ALTER TABLE ops.bookings REPLICA IDENTITY FULL;
DO $$ BEGIN
 IF NOT EXISTS(SELECT FROM pg_publication WHERE pubname='atlas_ops') THEN
  CREATE PUBLICATION atlas_ops FOR TABLE ops.bookings,ops.outbox_events;
 END IF;
END $$;
