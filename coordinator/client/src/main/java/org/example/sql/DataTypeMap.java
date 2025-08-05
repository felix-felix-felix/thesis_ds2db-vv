package org.example.sql;

import java.util.HashMap;
import java.util.Map;

public class DataTypeMap {
    /*
    | PostgreSQL Type      | Kafka (Java Type)      |
    | -------------------- | ---------------------- |
    | `INTEGER`            | `Integer`              |
    | `BIGINT`             | `Long`                 |
    | `VARCHAR`, `TEXT`    | `String`               |
    | `BOOLEAN`            | `Boolean`              |
    | `DOUBLE PRECISION`   | `Double`               |
    | `NUMERIC`, `DECIMAL` | `BigDecimal`           |
    | `TIMESTAMP`          | `Instant`, `Timestamp` |
    | `BYTEA`              | `byte[]`               |
    | `JSON`, `JSONB`      | `String`, or `Map`     |
     */

    private static final Map<String, String> PSQL_TO_KAFKA = new HashMap<>();
    private static final Map<String, String> KAFKA_TO_PSQL = new HashMap<>();

    static {
        // PostgreSQL → Kafka (Java)
        PSQL_TO_KAFKA.put("INTEGER", "Integer");
        PSQL_TO_KAFKA.put("BIGINT", "Long");
        PSQL_TO_KAFKA.put("VARCHAR", "String");
        PSQL_TO_KAFKA.put("TEXT", "String");
        PSQL_TO_KAFKA.put("BOOLEAN", "Boolean");
        PSQL_TO_KAFKA.put("DOUBLE PRECISION", "Double");
        PSQL_TO_KAFKA.put("NUMERIC", "BigDecimal");
        PSQL_TO_KAFKA.put("DECIMAL", "BigDecimal");
        PSQL_TO_KAFKA.put("TIMESTAMP", "Instant");
        PSQL_TO_KAFKA.put("BYTEA", "byte[]");
        PSQL_TO_KAFKA.put("JSON", "String");
        PSQL_TO_KAFKA.put("JSONB", "String");

        // Kafka (Java) → PostgreSQL
        KAFKA_TO_PSQL.put("INTEGER", "INTEGER");
        KAFKA_TO_PSQL.put("LONG", "BIGINT");
        KAFKA_TO_PSQL.put("STRING", "TEXT");
        KAFKA_TO_PSQL.put("BOOLEAN", "BOOLEAN");
        KAFKA_TO_PSQL.put("DOUBLE", "DOUBLE PRECISION");
        KAFKA_TO_PSQL.put("BIGDECIMAL", "NUMERIC");
        KAFKA_TO_PSQL.put("INSTANT", "TIMESTAMP");
        KAFKA_TO_PSQL.put("TIMESTAMP", "TIMESTAMP");
        KAFKA_TO_PSQL.put("BYTE[]", "BYTEA");
        KAFKA_TO_PSQL.put("MAP", "JSONB");
    }

    public static String psqlDataTypeToKafka(String psqlDataType) {
        if (psqlDataType == null) return null;
        return PSQL_TO_KAFKA.getOrDefault(psqlDataType.toUpperCase(), "Object");
    }

    public static String kafkaDataTypeToPsql(String kafkaDataType) {
        if (kafkaDataType == null) return null;
        return KAFKA_TO_PSQL.getOrDefault(kafkaDataType.toUpperCase(), "TEXT");
    }
}
