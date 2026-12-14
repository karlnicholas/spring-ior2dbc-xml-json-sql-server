# spring-ior2dbc-xml-json-sql-server

Reactive REST benchmark counterpart to `spring-reactive-xml-json-sql-server` and `spring-virtual-xml-json-sql-server`, wired to **`io.r2dbc:r2dbc-mssql` (`1.0.7.RELEASE`, Netty)** and tuned for BFF workloads.

## Notable `io.r2dbc:r2dbc-mssql` differences vs `org.mssqllib.r2dbc.mssql`

- **XML reads (`TDS 0xF1`)**: `io.r2dbc:r2dbc-mssql` 1.0.7 throws `NullPointerException: Cannot read field "strategy" because "typeBuilder" is null` in `TypeBuilder.canDecode` when reading raw `XML` columns, so `findById` and `streamXml` select `CAST(xml_payload AS NVARCHAR(MAX)) AS xml_payload`.
- **SQL Server 2025 JSON (`TDS 0xF4`)**: `io.r2dbc:r2dbc-mssql` does not negotiate `JSONSUPPORT`, so SQL Server 2025 automatically down-levels `json_payload` to `NVARCHAR(MAX)` over the wire (writes still validate against the native `JSON` column).
- **Row lifecycle & BFF tuning**: All `row.get(...)` calls run synchronously inside `Result.map(...)` (direct `String` reads for `findById`; `Clob.stream()` / `Clob.from(...)` for streaming endpoints). URL sets `ssl=true&trustServerCertificate=true&preferCursoredExecution=false`.

## Build & Run

```powershell
mvn clean package

java -Xms1g -Xmx1g -jar target\spring-ior2dbc-xml-json-sql-server-0.0.1-SNAPSHOT.jar `
  --app.pool.min-idle=8 --app.pool.max-size=32
```

Then run the benchmark harness against it:

```powershell
cd ..\spring-xml-json-sql-server-benchmark
java -Xmx512m -jar target\spring-xml-json-sql-server-benchmark-0.0.1-SNAPSHOT.jar `
  --base-url=http://localhost:8080 --label=ior2dbc --concurrency=32 --warmup=5 --duration=15
```
