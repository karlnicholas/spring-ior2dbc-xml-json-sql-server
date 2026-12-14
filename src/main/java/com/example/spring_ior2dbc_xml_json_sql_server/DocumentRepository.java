package com.example.spring_ior2dbc_xml_json_sql_server;

import io.r2dbc.spi.Clob;
import io.r2dbc.spi.Parameters;
import io.r2dbc.spi.R2dbcType;
import io.r2dbc.spi.Result;
import org.reactivestreams.Publisher;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reactive access to {@code dbo.documents} through Spring's {@link DatabaseClient}
 * and {@code io.r2dbc:r2dbc-mssql} (Netty), tuned for BFF workloads:
 * <ul>
 *   <li>All {@code row.get(...)} reads execute synchronously inside {@code Result.map}
 *       before {@code io.r2dbc} releases the row buffer.</li>
 *   <li>Materialized reads ({@link #findById}) read {@code String} directly to avoid
 *       unnecessary {@code Clob} assembly overhead.</li>
 *   <li>Streaming endpoints use {@link Clob#stream()} and {@link Clob#from(Publisher)}
 *       inside {@link DatabaseClient#inConnection} / {@link DatabaseClient#inConnectionMany}.</li>
 * </ul>
 */
@Repository
public class DocumentRepository {

	private final DatabaseClient databaseClient;

	public DocumentRepository(DatabaseClient databaseClient) {
		this.databaseClient = databaseClient;
	}

	public Flux<DocumentSummary> findAll() {
		return databaseClient.sql("""
				SELECT id,
				       title,
				       CASE WHEN xml_payload IS NOT NULL THEN 1 ELSE 0 END AS has_xml,
				       CASE WHEN json_payload IS NOT NULL THEN 1 ELSE 0 END AS has_json
				FROM dbo.documents
				ORDER BY id
				""")
			.map(row -> new DocumentSummary(
				row.get("id", Integer.class),
				row.get("title", String.class),
				Integer.valueOf(1).equals(row.get("has_xml", Integer.class)),
				Integer.valueOf(1).equals(row.get("has_json", Integer.class))))
			.all();
	}

	public Mono<DocumentRecord> findById(int id) {
		return databaseClient.inConnection(connection ->
			Flux.from(connection.createStatement("""
					SELECT id,
					       title,
					       CAST(xml_payload AS NVARCHAR(MAX)) AS xml_payload,
					       json_payload
					FROM dbo.documents
					WHERE id = @id
					""")
				.bind("@id", id)
				.execute())
			.concatMap(result -> result.map((row, meta) -> new DocumentRecord(
				row.get("id", Integer.class),
				row.get("title", String.class),
				meta.getColumnMetadata("xml_payload").getType().getName(),
				row.get("xml_payload", String.class),
				meta.getColumnMetadata("json_payload").getType().getName(),
				row.get("json_payload", String.class))))
			.singleOrEmpty());
	}

	public Mono<DocumentRecord> insert(String title, String xmlPayload, String jsonPayload) {
		return databaseClient.inConnection(connection ->
			Flux.from(connection.createStatement("""
					INSERT INTO dbo.documents (title, xml_payload, json_payload)
					OUTPUT INSERTED.id
					VALUES (@title, @xml, @json)
					""")
				.bind("@title", title)
				.bind("@xml", xmlPayload == null
					? Parameters.in(R2dbcType.NVARCHAR)
					: Parameters.in(R2dbcType.NVARCHAR, xmlPayload))
				.bind("@json", jsonPayload == null
					? Parameters.in(R2dbcType.NVARCHAR)
					: Parameters.in(R2dbcType.NVARCHAR, jsonPayload))
				.execute())
			.concatMap(result -> result.map((row, meta) -> row.get("id", Integer.class)))
			.single())
			.flatMap(this::findById);
	}

	public Flux<String> streamXml(int id) {
		return streamColumn(id, "CAST(xml_payload AS NVARCHAR(MAX))", "xml_payload");
	}

	public Flux<String> streamJson(int id) {
		return streamColumn(id, "json_payload", "json_payload");
	}

	public Mono<Boolean> updateXmlStream(int id, Publisher<? extends CharSequence> xmlChunks) {
		return updateStreamColumn(id, "xml_payload", xmlChunks);
	}

	public Mono<Boolean> updateJsonStream(int id, Publisher<? extends CharSequence> jsonChunks) {
		return updateStreamColumn(id, "json_payload", jsonChunks);
	}

	public Mono<XmlInfo> queryXmlInfo(int id) {
		return databaseClient.sql("""
				SELECT id,
				       xml_payload.value('local-name(/*[1])', 'NVARCHAR(200)') AS root_element,
				       xml_payload.value('count(//*)', 'INT') AS element_count
				FROM dbo.documents
				WHERE id = :id AND xml_payload IS NOT NULL
				""")
			.bind("id", id)
			.map(row -> new XmlInfo(
				row.get("id", Integer.class),
				row.get("root_element", String.class),
				row.get("element_count", Integer.class)))
			.one();
	}

	public Mono<JsonValueResult> queryJsonValue(int id, String path) {
		return databaseClient.sql("""
				SELECT id, JSON_VALUE(json_payload, :path) AS extracted
				FROM dbo.documents
				WHERE id = :id AND json_payload IS NOT NULL
				""")
			.bind("id", id)
			.bind("path", path)
			.map(row -> new JsonValueResult(
				row.get("id", Integer.class),
				path,
				row.get("extracted", String.class)))
			.one();
	}

	public Mono<Boolean> deleteById(int id) {
		return databaseClient.sql("DELETE FROM dbo.documents WHERE id = :id")
			.bind("id", id)
			.fetch()
			.rowsUpdated()
			.map(updated -> updated > 0);
	}

	private Flux<String> streamColumn(int id, String selectExpr, String alias) {
		String sql = "SELECT " + selectExpr + " AS " + alias + " FROM dbo.documents WHERE id = @id";
		return databaseClient.inConnectionMany(connection ->
			Flux.from(connection.createStatement(sql)
				.bind("@id", id)
				.execute())
			.concatMap(result -> result.map((row, meta) -> {
				Clob clob = row.get(alias, Clob.class);
				return clob == null
					? Flux.<String>empty()
					: Flux.from(clob.stream()).map(CharSequence::toString);
			}))
			.concatMap(chunks -> chunks));
	}

	private Mono<Boolean> updateStreamColumn(
			int id, String columnName, Publisher<? extends CharSequence> chunks) {
		String sql = "UPDATE dbo.documents SET " + columnName + " = @payload WHERE id = @id";
		return databaseClient.inConnection(connection ->
			Flux.from(connection.createStatement(sql)
				.bind("@id", id)
				.bind("@payload", Clob.from(chunks))
				.execute())
			.flatMap(Result::getRowsUpdated)
			.reduce(0L, Long::sum)
			.map(updated -> updated > 0));
	}

}
