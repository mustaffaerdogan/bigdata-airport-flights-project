-- MSSQL Database Initialization Script
-- Flight Stream Pipeline Tables

USE master;
GO

-- Ana flight stream tablosu (real-time data)
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'dbo.FlightStream') AND type in (N'U'))
BEGIN
    CREATE TABLE dbo.FlightStream (
        id INT,
        year INT,
        month INT,
        day INT,
        dep_time FLOAT,
        sched_dep_time INT,
        dep_delay FLOAT,
        arr_time FLOAT,
        sched_arr_time INT,
        arr_delay FLOAT,
        carrier VARCHAR(10),
        flight INT,
        tailnum VARCHAR(20),
        origin VARCHAR(10),
        dest VARCHAR(10),
        air_time FLOAT,
        distance INT,
        hour INT,
        minute INT,
        time_hour VARCHAR(50),
        name VARCHAR(100),
        delay_minutes FLOAT,
        is_delayed INT,
        inserted_at DATETIME DEFAULT GETDATE()
    );
    
    -- Index'ler
    CREATE INDEX idx_origin ON dbo.FlightStream(origin);
    CREATE INDEX idx_dest ON dbo.FlightStream(dest);
    CREATE INDEX idx_carrier ON dbo.FlightStream(carrier);
    CREATE INDEX idx_inserted_at ON dbo.FlightStream(inserted_at);
    
    PRINT 'Table FlightStream created successfully';
END
ELSE
BEGIN
    PRINT 'Table FlightStream already exists';
END
GO

-- Airport Summary Tablosu (aggregated statistics)
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'dbo.AirportSummary') AND type in (N'U'))
BEGIN
    CREATE TABLE dbo.AirportSummary (
        airport_code VARCHAR(10),
        date DATE,
        total_flights INT,
        avg_delay FLOAT,
        max_delay FLOAT,
        min_delay FLOAT,
        on_time_count INT,
        delayed_count INT,
        on_time_percentage FLOAT,
        updated_at DATETIME DEFAULT GETDATE(),
        PRIMARY KEY (airport_code, date)
    );
    
    CREATE INDEX idx_airport_date ON dbo.AirportSummary(airport_code, date);
    
    PRINT 'Table AirportSummary created successfully';
END
ELSE
BEGIN
    PRINT 'Table AirportSummary already exists';
END
GO

PRINT 'Database initialization completed!';
GO

