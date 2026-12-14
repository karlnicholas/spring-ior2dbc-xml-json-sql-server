-- Local SQL Server setup for this demo.
-- Run once as a sysadmin (or against a local SQL Server 2025 container):
--
--   sqlcmd -S localhost,1433 -U sa -P "<YourStrongPassword>" -C -b -i sql/create-database.sql
--
-- Flyway and the application then log in as demoxmljsonuser.
-- CHECK_POLICY is off because the published local demo password does not satisfy
-- Windows complexity rules.

IF DB_ID(N'demoxmljson') IS NULL
BEGIN
    CREATE DATABASE demoxmljson;
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'demoxmljsonuser')
BEGIN
    CREATE LOGIN demoxmljsonuser
        WITH PASSWORD = N'demoxmljsonpassword',
             CHECK_POLICY = OFF,
             CHECK_EXPIRATION = OFF,
             DEFAULT_DATABASE = demoxmljson;
END
ELSE
BEGIN
    ALTER LOGIN demoxmljsonuser
        WITH PASSWORD = N'demoxmljsonpassword',
             CHECK_POLICY = OFF,
             CHECK_EXPIRATION = OFF,
             DEFAULT_DATABASE = demoxmljson;
END
GO

USE demoxmljson;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.database_principals AS dp
    INNER JOIN sys.server_principals AS sp ON dp.sid = sp.sid
    WHERE sp.name = N'demoxmljsonuser'
)
BEGIN
    CREATE USER demoxmljsonuser FOR LOGIN demoxmljsonuser;
END
GO

IF USER_ID(N'demoxmljsonuser') IS NOT NULL
   AND IS_ROLEMEMBER(N'db_owner', N'demoxmljsonuser') <> 1
BEGIN
    ALTER ROLE db_owner ADD MEMBER demoxmljsonuser;
END
GO