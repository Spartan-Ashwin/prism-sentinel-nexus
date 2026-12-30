-- Schema contract for Sentinel Booking Service (PostgreSQL 16+)
-- Applied automatically on startup when schema init is enabled or inside Testcontainers tests.

CREATE SEQUENCE IF NOT EXISTS seat_fencing_seq START WITH 1 INCREMENT BY 1;

CREATE TABLE IF NOT EXISTS public.events (
    id          BIGSERIAL PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    venue       VARCHAR(255) NOT NULL,
    event_date  TIMESTAMPTZ  NOT NULL,
    category    VARCHAR(64)  NOT NULL,
    total_seats INT          NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS public.seats (
    id                 BIGSERIAL PRIMARY KEY,
    event_id           BIGINT         REFERENCES public.events(id),
    seat_number        VARCHAR(64)    NOT NULL,
    event_name         VARCHAR(255)   NOT NULL,
    price              NUMERIC(19, 4) NOT NULL,
    status             VARCHAR(24)    NOT NULL DEFAULT 'AVAILABLE',
    is_reserved        BOOLEAN        NOT NULL DEFAULT FALSE,
    current_booking_id BIGINT,
    last_fencing_token BIGINT         NOT NULL DEFAULT 0,
    version            BIGINT         NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS public.bookings (
    id              BIGSERIAL PRIMARY KEY,
    seat_id         BIGINT       NOT NULL REFERENCES public.seats(id),
    event_id        BIGINT       REFERENCES public.events(id),
    user_email      VARCHAR(255) NOT NULL,
    status          VARCHAR(24)  NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    payment_tx_ref  VARCHAR(128),
    expires_at      TIMESTAMPTZ,
    confirmed_at    TIMESTAMPTZ,
    release_reason  VARCHAR(128),
    trace_id        VARCHAR(128),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    version         BIGINT       NOT NULL DEFAULT 0
);

-- Protects concurrent INSERTs of active booking rows (complements @Version on seats UPDATEs).
CREATE UNIQUE INDEX IF NOT EXISTS uq_active_booking_per_seat
    ON public.bookings (seat_id)
    WHERE status IN ('HELD', 'CONFIRMED');

-- Prevents one payment transaction from confirming two distinct bookings.
CREATE UNIQUE INDEX IF NOT EXISTS uq_booking_payment_tx_ref
    ON public.bookings (payment_tx_ref)
    WHERE payment_tx_ref IS NOT NULL;

CREATE TABLE IF NOT EXISTS public.drift_incidents (
    id             BIGSERIAL PRIMARY KEY,
    booking_id     BIGINT       NOT NULL,
    payment_tx_ref VARCHAR(128) NOT NULL,
    incident_type  VARCHAR(64)  NOT NULL,
    status         VARCHAR(32)  NOT NULL,
    details        TEXT,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_drift_booking_tx_type UNIQUE (booking_id, payment_tx_ref, incident_type)
);

-- Dedicated throwaway schema for Race Lab comparisons (NO partial unique index).
-- public schema always keeps uq_active_booking_per_seat, @Version, and last_fencing_token intact.
CREATE SCHEMA IF NOT EXISTS demo_unguarded;

CREATE TABLE IF NOT EXISTS demo_unguarded.seats (
    id                 BIGINT PRIMARY KEY,
    status             VARCHAR(24) NOT NULL DEFAULT 'AVAILABLE',
    current_booking_id BIGINT,
    last_fencing_token BIGINT      NOT NULL DEFAULT 0,
    version            BIGINT      NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS demo_unguarded.bookings (
    id            BIGSERIAL PRIMARY KEY,
    seat_id       BIGINT       NOT NULL,
    user_email    VARCHAR(255) NOT NULL,
    status        VARCHAR(24)  NOT NULL,
    fencing_token BIGINT       NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp()
);
