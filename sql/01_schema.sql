-- ============================================================
-- 01_schema.sql — Tạo database và các bảng PNR
-- FlightBooking CDC Pipeline
-- ============================================================

CREATE DATABASE FlightBooking;
GO

USE FlightBooking;
GO

-- ────────────────────────────────────────────────────────────
-- Bảng 1: PNR Records — Hồ sơ đặt chỗ chính
-- ────────────────────────────────────────────────────────────
CREATE TABLE pnr_records (
    pnr_code        VARCHAR(10)     NOT NULL CONSTRAINT PK_pnr_records PRIMARY KEY,
    booking_channel VARCHAR(50)     NOT NULL,
    status          VARCHAR(50)     NOT NULL CONSTRAINT CHK_pnr_status
                                    CHECK (status IN ('CONFIRMED','CANCELLED','PENDING','EXPIRED')),
    created_at      DATETIME        NOT NULL DEFAULT GETDATE(),
    updated_at      DATETIME        NOT NULL DEFAULT GETDATE()
);

-- ────────────────────────────────────────────────────────────
-- Bảng 2: Passengers — Thông tin hành khách
-- ────────────────────────────────────────────────────────────
CREATE TABLE passengers (
    passenger_id    INT             NOT NULL IDENTITY(1,1) CONSTRAINT PK_passengers PRIMARY KEY,
    pnr_code        VARCHAR(10)     NOT NULL CONSTRAINT FK_pax_pnr FOREIGN KEY REFERENCES pnr_records(pnr_code),
    title           NVARCHAR(20)    NOT NULL,
    first_name      NVARCHAR(100)   NOT NULL,
    last_name       NVARCHAR(100)   NOT NULL,
    passenger_type  VARCHAR(10)     NOT NULL CONSTRAINT CHK_pax_type
                                    CHECK (passenger_type IN ('ADT','CHD','INF')),
    dob             DATE            NULL,
    passport_number VARCHAR(50)     NULL
);

-- ────────────────────────────────────────────────────────────
-- Bảng 3: Flight Segments — Chặng bay
-- ────────────────────────────────────────────────────────────
CREATE TABLE flight_segments (
    segment_id      INT             NOT NULL IDENTITY(1,1) CONSTRAINT PK_segments PRIMARY KEY,
    pnr_code        VARCHAR(10)     NOT NULL CONSTRAINT FK_seg_pnr FOREIGN KEY REFERENCES pnr_records(pnr_code),
    origin_airport  VARCHAR(10)     NOT NULL,
    terminal_origin VARCHAR(20)     NULL,
    dest_airport    VARCHAR(10)     NOT NULL,
    terminal_dest   VARCHAR(20)     NULL,
    departure_time  DATETIME        NOT NULL,
    arrival_time    DATETIME        NOT NULL,
    airline_code    VARCHAR(10)     NOT NULL,
    flight_number   VARCHAR(20)     NOT NULL,
    CONSTRAINT CHK_seg_airports CHECK (origin_airport <> dest_airport),
    CONSTRAINT CHK_seg_times    CHECK (arrival_time > departure_time)
);

-- ────────────────────────────────────────────────────────────
-- Bảng 4: Tickets — Vé máy bay
-- ────────────────────────────────────────────────────────────
CREATE TABLE tickets (
    ticket_number   VARCHAR(50)     NOT NULL CONSTRAINT PK_tickets PRIMARY KEY,
    passenger_id    INT             NOT NULL CONSTRAINT FK_tkt_pax  FOREIGN KEY REFERENCES passengers(passenger_id),
    segment_id      INT             NOT NULL CONSTRAINT FK_tkt_seg  FOREIGN KEY REFERENCES flight_segments(segment_id),
    fare_class      VARCHAR(10)     NOT NULL,
    fare_basis      VARCHAR(20)     NULL,
    baggage         VARCHAR(20)     NULL,
    special_services NVARCHAR(100)  NULL,
    issue_place     NVARCHAR(200)   NULL,
    ticket_status   VARCHAR(50)     NOT NULL CONSTRAINT CHK_tkt_status
                                    CHECK (ticket_status IN ('TICKETED','VOIDED','REFUNDED','EXCHANGED')),
    issued_at       DATETIME        NOT NULL DEFAULT GETDATE()
);

-- ────────────────────────────────────────────────────────────
-- Bảng 5: Payments — Thanh toán
-- ────────────────────────────────────────────────────────────
CREATE TABLE payments (
    payment_id      INT             NOT NULL IDENTITY(1,1) CONSTRAINT PK_payments PRIMARY KEY,
    pnr_code        VARCHAR(10)     NOT NULL CONSTRAINT FK_pay_pnr  FOREIGN KEY REFERENCES pnr_records(pnr_code),
    payment_method  VARCHAR(50)     NOT NULL,
    amount          DECIMAL(18,2)   NOT NULL CONSTRAINT CHK_pay_amount CHECK (amount >= 0),
    currency        VARCHAR(10)     NOT NULL DEFAULT 'VND',
    payment_status  VARCHAR(50)     NOT NULL CONSTRAINT CHK_pay_status
                                    CHECK (payment_status IN ('PENDING','SUCCESS','FAILED','REFUNDED')),
    payment_date    DATETIME        NOT NULL DEFAULT GETDATE()
);

-- ────────────────────────────────────────────────────────────
-- Bảng 6: Booking Events — Audit log sự kiện
-- ────────────────────────────────────────────────────────────
CREATE TABLE booking_events (
    event_id        INT             NOT NULL IDENTITY(1,1) CONSTRAINT PK_events PRIMARY KEY,
    pnr_code        VARCHAR(10)     NOT NULL CONSTRAINT FK_evt_pnr  FOREIGN KEY REFERENCES pnr_records(pnr_code),
    event_type      VARCHAR(50)     NOT NULL,
    event_timestamp DATETIME        NOT NULL DEFAULT GETDATE()
);
GO
