-- One demo table holding native XML and JSON payloads.
-- On SQL Server 2025 (ProductMajorVersion >= 17) and Azure SQL Database (EngineEdition = 5),
-- json_payload uses the native JSON column type (TDS 0xF4, UTF-8 PLP).
-- On SQL Server 2022 and earlier, it falls back to NVARCHAR(MAX) while the driver
-- automatically downgrades MssqlType.JSON parameters to NVARCHAR(MAX).
IF CAST(SERVERPROPERTY('ProductMajorVersion') AS INT) >= 17
   OR CAST(SERVERPROPERTY('EngineEdition') AS INT) = 5
BEGIN
    CREATE TABLE dbo.documents (
        id INT IDENTITY(1, 1) NOT NULL CONSTRAINT pk_documents PRIMARY KEY,
        title VARCHAR(200) NOT NULL,
        xml_payload XML NULL,
        json_payload JSON NULL
    );
END
ELSE
BEGIN
    CREATE TABLE dbo.documents (
        id INT IDENTITY(1, 1) NOT NULL CONSTRAINT pk_documents PRIMARY KEY,
        title VARCHAR(200) NOT NULL,
        xml_payload XML NULL,
        json_payload NVARCHAR(MAX) NULL
    );
END