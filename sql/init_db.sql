-- ============================================================
-- init_db.sql — Khởi tạo toàn bộ database FlightBooking
-- Bao gồm: tạo DB, schema, bật CDC, tạo indexes & view
-- Chạy bởi sqlserver-init container sau khi SQL Server sẵn sàng
-- ============================================================

-- ── 1. Tạo Database (nếu chưa có) ─────────────────────────
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = N'FlightBooking')
BEGIN
    CREATE DATABASE FlightBooking;
    PRINT 'Database FlightBooking created.';
END
ELSE
    PRINT 'Database FlightBooking already exists, skipping create.';
GO

USE FlightBooking;
GO

-- ── 2. Đợi SQL Server Agent sẵn sàng (cần cho CDC) ────────
-- CDC yêu cầu SQL Agent đang chạy; thử tối đa 30s
DECLARE @tries INT = 0;
WHILE @tries < 30
BEGIN
    IF EXISTS (
        SELECT 1
        FROM   sys.dm_server_services
        WHERE  servicename LIKE N'SQL Server Agent%'
          AND  status_desc = N'Running'
    )
    BEGIN
        PRINT 'SQL Server Agent is running.';
        BREAK;
    END
    WAITFOR DELAY '00:00:01';
    SET @tries += 1;
    IF @tries % 5 = 0
        PRINT CONCAT('Waiting for SQL Server Agent... (', @tries, 's)');
END

IF @tries = 30
BEGIN
    PRINT 'WARNING: SQL Server Agent not detected after 30s. CDC may fail.';
END
GO

-- ── 3. Tạo bảng (bỏ qua nếu đã tồn tại) ──────────────────

-- 3.1 pnr_records
IF NOT EXISTS (
    SELECT 1 FROM sys.tables WHERE name = 'pnr_records' AND schema_id = SCHEMA_ID('dbo')
)
BEGIN
    CREATE TABLE dbo.pnr_records (
        pnr_code        VARCHAR(10)  NOT NULL CONSTRAINT PK_pnr_records PRIMARY KEY,
        booking_channel VARCHAR(50)  NOT NULL,
        status          VARCHAR(50)  NOT NULL CONSTRAINT CHK_pnr_status
                                     CHECK (status IN ('CONFIRMED','CANCELLED','PENDING','EXPIRED')),
        created_at      DATETIME     NOT NULL DEFAULT GETDATE(),
        updated_at      DATETIME     NOT NULL DEFAULT GETDATE()
    );
    PRINT 'Table pnr_records created.';
END
ELSE
    PRINT 'Table pnr_records already exists, skipping.';
GO

-- 3.2 passengers
IF NOT EXISTS (
    SELECT 1 FROM sys.tables WHERE name = 'passengers' AND schema_id = SCHEMA_ID('dbo')
)
BEGIN
    CREATE TABLE dbo.passengers (
        passenger_id    INT          NOT NULL IDENTITY(1,1) CONSTRAINT PK_passengers PRIMARY KEY,
        pnr_code        VARCHAR(10)  NOT NULL CONSTRAINT FK_pax_pnr
                                     FOREIGN KEY REFERENCES dbo.pnr_records(pnr_code),
        title           NVARCHAR(20) NOT NULL,
        first_name      NVARCHAR(100) NOT NULL,
        last_name       NVARCHAR(100) NOT NULL,
        passenger_type  VARCHAR(10)  NOT NULL CONSTRAINT CHK_pax_type
                                     CHECK (passenger_type IN ('ADT','CHD','INF')),
        dob             DATE         NULL,
        passport_number VARCHAR(50)  NULL
    );
    PRINT 'Table passengers created.';
END
ELSE
    PRINT 'Table passengers already exists, skipping.';
GO

-- 3.3 flight_segments
IF NOT EXISTS (
    SELECT 1 FROM sys.tables WHERE name = 'flight_segments' AND schema_id = SCHEMA_ID('dbo')
)
BEGIN
    CREATE TABLE dbo.flight_segments (
        segment_id      INT          NOT NULL IDENTITY(1,1) CONSTRAINT PK_segments PRIMARY KEY,
        pnr_code        VARCHAR(10)  NOT NULL CONSTRAINT FK_seg_pnr
                                     FOREIGN KEY REFERENCES dbo.pnr_records(pnr_code),
        origin_airport  VARCHAR(10)  NOT NULL,
        terminal_origin VARCHAR(20)  NULL,
        dest_airport    VARCHAR(10)  NOT NULL,
        terminal_dest   VARCHAR(20)  NULL,
        departure_time  DATETIME     NOT NULL,
        arrival_time    DATETIME     NOT NULL,
        airline_code    VARCHAR(10)  NOT NULL,
        flight_number   VARCHAR(20)  NOT NULL,
        CONSTRAINT CHK_seg_airports CHECK (origin_airport <> dest_airport),
        CONSTRAINT CHK_seg_times    CHECK (arrival_time > departure_time)
    );
    PRINT 'Table flight_segments created.';
END
ELSE
    PRINT 'Table flight_segments already exists, skipping.';
GO

-- 3.4 tickets
IF NOT EXISTS (
    SELECT 1 FROM sys.tables WHERE name = 'tickets' AND schema_id = SCHEMA_ID('dbo')
)
BEGIN
    CREATE TABLE dbo.tickets (
        ticket_number   VARCHAR(50)   NOT NULL CONSTRAINT PK_tickets PRIMARY KEY,
        passenger_id    INT           NOT NULL CONSTRAINT FK_tkt_pax
                                      FOREIGN KEY REFERENCES dbo.passengers(passenger_id),
        segment_id      INT           NOT NULL CONSTRAINT FK_tkt_seg
                                      FOREIGN KEY REFERENCES dbo.flight_segments(segment_id),
        fare_class      VARCHAR(10)   NOT NULL,
        fare_basis      VARCHAR(20)   NULL,
        baggage         VARCHAR(20)   NULL,
        special_services NVARCHAR(100) NULL,
        issue_place     NVARCHAR(200)  NULL,
        ticket_status   VARCHAR(50)   NOT NULL CONSTRAINT CHK_tkt_status
                                      CHECK (ticket_status IN ('TICKETED','VOIDED','REFUNDED','EXCHANGED')),
        issued_at       DATETIME      NOT NULL DEFAULT GETDATE()
    );
    PRINT 'Table tickets created.';
END
ELSE
    PRINT 'Table tickets already exists, skipping.';
GO

-- 3.5 payments
IF NOT EXISTS (
    SELECT 1 FROM sys.tables WHERE name = 'payments' AND schema_id = SCHEMA_ID('dbo')
)
BEGIN
    CREATE TABLE dbo.payments (
        payment_id      INT           NOT NULL IDENTITY(1,1) CONSTRAINT PK_payments PRIMARY KEY,
        pnr_code        VARCHAR(10)   NOT NULL CONSTRAINT FK_pay_pnr
                                      FOREIGN KEY REFERENCES dbo.pnr_records(pnr_code),
        payment_method  VARCHAR(50)   NOT NULL,
        amount          DECIMAL(18,2) NOT NULL CONSTRAINT CHK_pay_amount CHECK (amount >= 0),
        currency        VARCHAR(10)   NOT NULL DEFAULT 'VND',
        payment_status  VARCHAR(50)   NOT NULL CONSTRAINT CHK_pay_status
                                      CHECK (payment_status IN ('PENDING','SUCCESS','FAILED','REFUNDED')),
        payment_date    DATETIME      NOT NULL DEFAULT GETDATE()
    );
    PRINT 'Table payments created.';
END
ELSE
    PRINT 'Table payments already exists, skipping.';
GO

-- 3.6 booking_events
IF NOT EXISTS (
    SELECT 1 FROM sys.tables WHERE name = 'booking_events' AND schema_id = SCHEMA_ID('dbo')
)
BEGIN
    CREATE TABLE dbo.booking_events (
        event_id        INT          NOT NULL IDENTITY(1,1) CONSTRAINT PK_events PRIMARY KEY,
        pnr_code        VARCHAR(10)  NOT NULL CONSTRAINT FK_evt_pnr
                                     FOREIGN KEY REFERENCES dbo.pnr_records(pnr_code),
        event_type      VARCHAR(50)  NOT NULL,
        event_timestamp DATETIME     NOT NULL DEFAULT GETDATE()
    );
    PRINT 'Table booking_events created.';
END
ELSE
    PRINT 'Table booking_events already exists, skipping.';
GO

-- ── 4. Bật CDC ─────────────────────────────────────────────

-- 4.1 CDC cấp database
IF NOT EXISTS (
    SELECT 1 FROM sys.databases
    WHERE name = DB_NAME() AND is_cdc_enabled = 1
)
BEGIN
    EXEC sys.sp_cdc_enable_db;
    PRINT 'CDC enabled at database level.';
END
ELSE
    PRINT 'CDC already enabled at database level, skipping.';
GO

-- 4.2 CDC từng bảng (macro: kiểm tra trước khi enable)
-- pnr_records
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.pnr_records')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'pnr_records',
        @role_name            = NULL,
        @supports_net_changes = 1;
    PRINT 'CDC enabled on pnr_records.';
END
ELSE
    PRINT 'CDC already enabled on pnr_records, skipping.';
GO

-- passengers
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.passengers')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'passengers',
        @role_name            = NULL,
        @supports_net_changes = 1;
    PRINT 'CDC enabled on passengers.';
END
ELSE
    PRINT 'CDC already enabled on passengers, skipping.';
GO

-- flight_segments
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.flight_segments')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'flight_segments',
        @role_name            = NULL,
        @supports_net_changes = 1;
    PRINT 'CDC enabled on flight_segments.';
END
ELSE
    PRINT 'CDC already enabled on flight_segments, skipping.';
GO

-- tickets
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.tickets')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'tickets',
        @role_name            = NULL,
        @supports_net_changes = 1;
    PRINT 'CDC enabled on tickets.';
END
ELSE
    PRINT 'CDC already enabled on tickets, skipping.';
GO

-- payments
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.payments')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'payments',
        @role_name            = NULL,
        @supports_net_changes = 1;
    PRINT 'CDC enabled on payments.';
END
ELSE
    PRINT 'CDC already enabled on payments, skipping.';
GO

-- booking_events
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.booking_events')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'booking_events',
        @role_name            = NULL,
        @supports_net_changes = 1;
    PRINT 'CDC enabled on booking_events.';
END
ELSE
    PRINT 'CDC already enabled on booking_events, skipping.';
GO

-- ── 5. Indexes ─────────────────────────────────────────────

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_pnr_status' AND object_id = OBJECT_ID('dbo.pnr_records'))
    CREATE NONCLUSTERED INDEX IX_pnr_status
        ON dbo.pnr_records (status)
        INCLUDE (booking_channel, created_at, updated_at);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_pnr_created_at' AND object_id = OBJECT_ID('dbo.pnr_records'))
    CREATE NONCLUSTERED INDEX IX_pnr_created_at
        ON dbo.pnr_records (created_at DESC);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_pax_pnr_code' AND object_id = OBJECT_ID('dbo.passengers'))
    CREATE NONCLUSTERED INDEX IX_pax_pnr_code
        ON dbo.passengers (pnr_code)
        INCLUDE (first_name, last_name, passenger_type);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_seg_route' AND object_id = OBJECT_ID('dbo.flight_segments'))
    CREATE NONCLUSTERED INDEX IX_seg_route
        ON dbo.flight_segments (origin_airport, dest_airport)
        INCLUDE (departure_time, arrival_time, airline_code, flight_number);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_seg_departure' AND object_id = OBJECT_ID('dbo.flight_segments'))
    CREATE NONCLUSTERED INDEX IX_seg_departure
        ON dbo.flight_segments (departure_time)
        INCLUDE (pnr_code, origin_airport, dest_airport);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_tkt_status' AND object_id = OBJECT_ID('dbo.tickets'))
    CREATE NONCLUSTERED INDEX IX_tkt_status
        ON dbo.tickets (ticket_status)
        INCLUDE (fare_class, issued_at);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_pay_pnr' AND object_id = OBJECT_ID('dbo.payments'))
    CREATE NONCLUSTERED INDEX IX_pay_pnr
        ON dbo.payments (pnr_code)
        INCLUDE (payment_status, amount, payment_date);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_pay_status' AND object_id = OBJECT_ID('dbo.payments'))
    CREATE NONCLUSTERED INDEX IX_pay_status
        ON dbo.payments (payment_status, payment_method)
        INCLUDE (amount, currency);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_evt_pnr_type' AND object_id = OBJECT_ID('dbo.booking_events'))
    CREATE NONCLUSTERED INDEX IX_evt_pnr_type
        ON dbo.booking_events (pnr_code, event_type)
        INCLUDE (event_timestamp);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_evt_timestamp' AND object_id = OBJECT_ID('dbo.booking_events'))
    CREATE NONCLUSTERED INDEX IX_evt_timestamp
        ON dbo.booking_events (event_timestamp DESC)
        INCLUDE (pnr_code, event_type);
GO
PRINT 'All indexes created (or already existed).';
GO

-- ── 6. View tổng hợp analytics ─────────────────────────────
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
LEFT JOIN dbo.passengers     ps  ON ps.pnr_code    = p.pnr_code
LEFT JOIN dbo.flight_segments fs ON fs.pnr_code    = p.pnr_code
LEFT JOIN dbo.tickets         t  ON t.passenger_id = ps.passenger_id
LEFT JOIN dbo.payments        pay ON pay.pnr_code  = p.pnr_code
GROUP BY
    p.pnr_code, p.booking_channel, p.status, p.created_at,
    fs.origin_airport, fs.dest_airport, fs.airline_code, fs.flight_number, fs.departure_time,
    pay.payment_method, pay.amount, pay.currency, pay.payment_status;
GO
PRINT 'View v_booking_summary created/updated.';

-- ── 7. Xác nhận kết quả ────────────────────────────────────
PRINT '=== Verification ===';

SELECT
    t.name          AS table_name,
    CASE WHEN ct.source_object_id IS NOT NULL THEN 'YES' ELSE 'NO' END AS cdc_enabled
FROM sys.tables t
LEFT JOIN cdc.change_tables ct ON ct.source_object_id = t.object_id
WHERE t.schema_id = SCHEMA_ID('dbo')
ORDER BY t.name;
GO

PRINT '=== init_db.sql completed successfully ===';
GO
