package com.example.spring_ior2dbc_xml_json_sql_server;

import java.util.LinkedHashMap;
import java.util.Map;

import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.PoolMetrics;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Wrapped;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/diagnostics")
public class DiagnosticsController {

	private final DatabaseClient databaseClient;
	private final ConnectionFactory connectionFactory;
	private final boolean encrypt;

	public DiagnosticsController(
			DatabaseClient databaseClient,
			ConnectionFactory connectionFactory,
			@Value("${app.db.encrypt:true}") boolean encrypt) {
		this.databaseClient = databaseClient;
		this.connectionFactory = connectionFactory;
		this.encrypt = encrypt;
	}

	@GetMapping("/db")
	public Mono<Map<String, Object>> db() {
		return databaseClient.sql("""
				SELECT SUSER_SNAME() AS principal,
				       DB_NAME() AS databaseName,
				       CAST(@@SPID AS INT) AS spid,
				       CAST(SERVERPROPERTY('ProductMajorVersion') AS INT) AS productMajorVersion,
				       (SELECT DATA_TYPE
				        FROM INFORMATION_SCHEMA.COLUMNS
				        WHERE TABLE_SCHEMA = 'dbo'
				          AND TABLE_NAME = 'documents'
				          AND COLUMN_NAME = 'json_payload') AS jsonColumnType,
				       @@VERSION AS serverVersion
				""")
			.map(row -> {
				Map<String, Object> body = new LinkedHashMap<>();
				body.put("driver", "io.r2dbc:r2dbc-mssql");
				body.put("authMode", "SqlPassword");
				body.put("encrypt", encrypt);
				body.put("principal", row.get("principal", String.class));
				body.put("databaseName", row.get("databaseName", String.class));
				body.put("spid", row.get("spid", Integer.class));
				body.put("productMajorVersion", row.get("productMajorVersion", Integer.class));
				body.put("jsonColumnType", row.get("jsonColumnType", String.class));
				body.put("serverVersion", firstLine(row.get("serverVersion", String.class)));
				body.put("virtualThread", Thread.currentThread().isVirtual());
				body.put("javaVersion", Runtime.version().toString());
				return body;
			})
			.one();
	}

	@GetMapping("/pool")
	public Mono<Map<String, Object>> pool() {
		ConnectionPool pool = unwrapPool(connectionFactory);
		Map<String, Object> body = new LinkedHashMap<>();
		if (pool == null) {
			body.put("pooled", false);
			body.put("virtualThread", Thread.currentThread().isVirtual());
			return Mono.just(body);
		}
		body.put("pooled", true);
		pool.getMetrics().ifPresent(metrics -> addMetrics(body, metrics));
		body.put("virtualThread", Thread.currentThread().isVirtual());
		return Mono.just(body);
	}

	private static void addMetrics(Map<String, Object> body, PoolMetrics metrics) {
		body.put("allocatedSize", metrics.allocatedSize());
		body.put("acquiredSize", metrics.acquiredSize());
		body.put("idleSize", metrics.idleSize());
		body.put("pendingAcquireSize", metrics.pendingAcquireSize());
		body.put("maxAllocatedSize", metrics.getMaxAllocatedSize());
		body.put("maxPendingAcquireSize", metrics.getMaxPendingAcquireSize());
	}

	private static ConnectionPool unwrapPool(ConnectionFactory factory) {
		Object current = factory;
		while (current != null) {
			if (current instanceof ConnectionPool pool) {
				return pool;
			}
			if (current instanceof Wrapped<?> wrapped) {
				current = wrapped.unwrap();
			}
			else {
				return null;
			}
		}
		return null;
	}

	private static String firstLine(String text) {
		if (text == null) {
			return "";
		}
		int newline = text.indexOf('\n');
		return (newline >= 0 ? text.substring(0, newline) : text).trim();
	}

}
