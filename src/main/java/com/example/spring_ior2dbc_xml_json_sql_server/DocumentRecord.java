package com.example.spring_ior2dbc_xml_json_sql_server;

public record DocumentRecord(
		Integer id,
		String title,
		String xmlType,
		String xmlPayload,
		String jsonType,
		String jsonPayload) {
}
