CREATE DATABASE FlightBooking;
GO

USE FlightBooking;
GO

-- Create tables
CREATE TABLE pnr_records (
    pnr_code VARCHAR(10) PRIMARY KEY,
    booking_channel VARCHAR(50),
    status VARCHAR(50),
    created_at DATETIME DEFAULT GETDATE(),
    updated_at DATETIME DEFAULT GETDATE()
);

CREATE TABLE passengers (
    passenger_id INT IDENTITY(1,1) PRIMARY KEY,
    pnr_code VARCHAR(10) FOREIGN KEY REFERENCES pnr_records(pnr_code),
    title VARCHAR(20),
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    passenger_type VARCHAR(10),
    dob DATE,
    passport_number VARCHAR(50)
);

CREATE TABLE flight_segments (
    segment_id INT IDENTITY(1,1) PRIMARY KEY,
    pnr_code VARCHAR(10) FOREIGN KEY REFERENCES pnr_records(pnr_code),
    origin_airport VARCHAR(10),
    terminal_origin VARCHAR(20),
    dest_airport VARCHAR(10),
    terminal_dest VARCHAR(20),
    departure_time DATETIME,
    arrival_time DATETIME,
    airline_code VARCHAR(10),
    flight_number VARCHAR(20)
);

CREATE TABLE tickets (
    ticket_number VARCHAR(50) PRIMARY KEY,
    passenger_id INT FOREIGN KEY REFERENCES passengers(passenger_id),
    segment_id INT FOREIGN KEY REFERENCES flight_segments(segment_id),
    fare_class VARCHAR(10),
    fare_basis VARCHAR(20),
    baggage VARCHAR(20),
    special_services VARCHAR(100),
    issue_place VARCHAR(200),
    ticket_status VARCHAR(50),
    issued_at DATETIME DEFAULT GETDATE()
);

CREATE TABLE payments (
    payment_id INT IDENTITY(1,1) PRIMARY KEY,
    pnr_code VARCHAR(10) FOREIGN KEY REFERENCES pnr_records(pnr_code),
    payment_method VARCHAR(50),
    amount DECIMAL(18,2),
    currency VARCHAR(10),
    payment_status VARCHAR(50),
    payment_date DATETIME DEFAULT GETDATE()
);

CREATE TABLE booking_events (
    event_id INT IDENTITY(1,1) PRIMARY KEY,
    pnr_code VARCHAR(10) FOREIGN KEY REFERENCES pnr_records(pnr_code),
    event_type VARCHAR(50),
    event_timestamp DATETIME DEFAULT GETDATE()
);
GO

-- Enable CDC on the database
EXEC sys.sp_cdc_enable_db;
GO

-- Enable CDC on tables
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'pnr_records',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO

EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'passengers',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO

EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'flight_segments',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO

EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'tickets',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO

EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'payments',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO

EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'booking_events',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO
