-- ============================================================
-- 02_cdc_enable.sql — Kích hoạt CDC trên toàn bộ 6 bảng
-- Phải chạy sau khi schema đã được tạo
-- ============================================================

USE FlightBooking;
GO

-- Kích hoạt CDC ở cấp Database
EXEC sys.sp_cdc_enable_db;
GO

-- pnr_records
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'pnr_records',
    @role_name          = NULL,
    @supports_net_changes = 1;
GO

-- passengers
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'passengers',
    @role_name          = NULL,
    @supports_net_changes = 1;
GO

-- flight_segments
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'flight_segments',
    @role_name          = NULL,
    @supports_net_changes = 1;
GO

-- tickets
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'tickets',
    @role_name          = NULL,
    @supports_net_changes = 1;
GO

-- payments
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'payments',
    @role_name          = NULL,
    @supports_net_changes = 1;
GO

-- booking_events
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'booking_events',
    @role_name          = NULL,
    @supports_net_changes = 1;
GO

-- ── Xác nhận CDC đã active ────────────────────────────────
SELECT
    t.name          AS table_name,
    ct.is_tracked_by_cdc
FROM sys.tables t
JOIN sys.change_tracking_tables ct ON t.object_id = ct.object_id
UNION ALL
SELECT
    t.name,
    CASE WHEN EXISTS (
        SELECT 1 FROM cdc.change_tables c WHERE c.source_object_id = t.object_id
    ) THEN 1 ELSE 0 END
FROM sys.tables t
WHERE t.name IN (
    'pnr_records','passengers','flight_segments',
    'tickets','payments','booking_events'
);
GO
