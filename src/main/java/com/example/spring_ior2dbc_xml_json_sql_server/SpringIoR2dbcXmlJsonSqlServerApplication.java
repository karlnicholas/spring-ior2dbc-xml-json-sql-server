package com.example.spring_ior2dbc_xml_json_sql_server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Reactive REST benchmark counterpart using {@code io.r2dbc:r2dbc-mssql} (Netty) for
 * SQL Server {@code XML} and {@code JSON} columns on {@code dbo.documents}.
 */
@SpringBootApplication
public class SpringIoR2dbcXmlJsonSqlServerApplication {

	public static void main(String[] args) {
		SpringApplication.run(SpringIoR2dbcXmlJsonSqlServerApplication.class, args);
	}

}
