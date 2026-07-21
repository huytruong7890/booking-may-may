-- ============================================================
-- 03_indexes.sql — Indexes để tăng tốc query analytics
-- Chạy sau khi dữ liệu đã import xong
-- ============================================================

USE FlightBooking;
GO

-- ── pnr_records: tìm theo status, thời gian ──────────────
CREATE NONCLUSTERED INDEX IX_pnr_status
    ON dbo.pnr_records (status)
    INCLUDE (booking_channel, created_at, updated_at);

CREATE NONCLUSTERED INDEX IX_pnr_created_at
    ON dbo.pnr_records (created_at DESC);

-- ── passengers: tìm theo pnr_code ────────────────────────
CREATE NONCLUSTERED INDEX IX_pax_pnr_code
    ON dbo.passengers (pnr_code)
    INCLUDE (first_name, last_name, passenger_type);

-- ── flight_segments: tìm theo route, thời gian ───────────
CREATE NONCLUSTERED INDEX IX_seg_route
    ON dbo.flight_segments (origin_airport, dest_airport)
    INCLUDE (departure_time, arrival_time, airline_code, flight_number);

CREATE NONCLUSTERED INDEX IX_seg_departure
    ON dbo.flight_segments (departure_time)
    INCLUDE (pnr_code, origin_airport, dest_airport);

-- ── tickets: tìm theo status, fare_class ─────────────────
CREATE NONCLUSTERED INDEX IX_tkt_status
    ON dbo.tickets (ticket_status)
    INCLUDE (fare_class, issued_at);

-- ── payments: tìm theo status, method ────────────────────
CREATE NONCLUSTERED INDEX IX_pay_pnr
    ON dbo.payments (pnr_code)
    INCLUDE (payment_status, amount, payment_date);

CREATE NONCLUSTERED INDEX IX_pay_status
    ON dbo.payments (payment_status, payment_method)
    INCLUDE (amount, currency);

-- ── booking_events: tìm theo loại sự kiện ────────────────
CREATE NONCLUSTERED INDEX IX_evt_pnr_type
    ON dbo.booking_events (pnr_code, event_type)
    INCLUDE (event_timestamp);

CREATE NONCLUSTERED INDEX IX_evt_timestamp
    ON dbo.booking_events (event_timestamp DESC)
    INCLUDE (pnr_code, event_type);
GO

-- ── View tổng hợp analytics ───────────────────────────────
CREATE OR ALTER VIEW dbo.v_booking_summary AS
SELECT
    p.pnr_code,
    p.booking_channel,
    p.status                            AS pnr_status,
    p.created_at                        AS booking_time,
    COUNT(DISTINCT ps.passenger_id)     AS pax_count,
    COUNT(DISTINCT t.ticket_number)     AS ticket_count,
    fs.origin_airport,
    fs.dest_airport,
    fs.airline_code,
    fs.flight_number,
    fs.departure_time,
    pay.payment_method,
    pay.amount,
    pay.currency,
    pay.payment_status
FROM dbo.pnr_records p
LEFT JOIN dbo.passengers     ps  ON ps.pnr_code  = p.pnr_code
LEFT JOIN dbo.flight_segments fs ON fs.pnr_code  = p.pnr_code
LEFT JOIN dbo.tickets         t  ON t.passenger_id = ps.passenger_id
LEFT JOIN dbo.payments        pay ON pay.pnr_code = p.pnr_code
GROUP BY
    p.pnr_code, p.booking_channel, p.status, p.created_at,
    fs.origin_airport, fs.dest_airport, fs.airline_code, fs.flight_number, fs.departure_time,
    pay.payment_method, pay.amount, pay.currency, pay.payment_status;
GO

PRINT 'Indexes and views created successfully.';
GO
