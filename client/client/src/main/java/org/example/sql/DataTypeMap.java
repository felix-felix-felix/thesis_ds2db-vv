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
    | `JSON`, `JSONB`      | `String`, `Map`        |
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
        PSQL_TO_KAFKA.put("JSONB", "Map");

        // Kafka (Java) → PostgreSQL
        KAFKA_TO_PSQL.put("INTEGER", "INTEGER");
        KAFKA_TO_PSQL.put("INT", "INTEGER");
        KAFKA_TO_PSQL.put("LONG", "BIGINT");
        KAFKA_TO_PSQL.put("BIGINT", "BIGINT");
        KAFKA_TO_PSQL.put("STRING", "TEXT");
        KAFKA_TO_PSQL.put("BOOLEAN", "BOOLEAN");
        KAFKA_TO_PSQL.put("DOUBLE", "DOUBLE PRECISION");
        KAFKA_TO_PSQL.put("FLOAT", "DOUBLE PRECISION");
        KAFKA_TO_PSQL.put("BIGDECIMAL", "NUMERIC");
        KAFKA_TO_PSQL.put("INSTANT", "TIMESTAMP");
        KAFKA_TO_PSQL.put("TIMESTAMP", "TIMESTAMP");
        KAFKA_TO_PSQL.put("BYTE[]", "BYTEA");
        KAFKA_TO_PSQL.put("MAP", "JSONB");
        KAFKA_TO_PSQL.put("OBJECT", "TEXT"); // default fallback
    }

    public static String psqlDataTypeToKafka(String psqlDataType) {
        if (psqlDataType == null) return "Object";
        return PSQL_TO_KAFKA.getOrDefault(psqlDataType.toUpperCase(), "Object");
    }

    public static String kafkaDataTypeToPsql(String kafkaDataType) {
        if (kafkaDataType == null) return "TEXT";
        return KAFKA_TO_PSQL.getOrDefault(kafkaDataType.toUpperCase(), "TEXT");
    }

    public static String mapPostgresTypeToSql(String pgType) {
        return switch (pgType.toLowerCase()) {
            case "integer", "int4" -> "INTEGER";
            case "bigint", "int8" -> "BIGINT";
            case "smallint", "int2" -> "SMALLINT";
            case "numeric", "decimal" -> "DECIMAL(18,2)"; // adjust precision/scale
            case "real", "float4" -> "REAL";
            case "double precision", "float8" -> "DOUBLE";
            case "character", "char" -> "VARCHAR";
            case "character varying", "varchar", "text" -> "VARCHAR"; // default, or add (len)
            case "date" -> "DATE";
            case "timestamp without time zone", "timestamp" -> "TIMESTAMP";
            case "timestamp with time zone" -> "TIMESTAMP WITH TIME ZONE";
            case "boolean" -> "BOOLEAN";
            default -> throw new IllegalArgumentException("Unsupported Postgres type: " + pgType);
        };
    }

    /**
     * Maps Kafka types to a KSQL-compatible type for stream creation.
     * Ensures OBJECT/Map types become STRING.
     */
    public static String kafkaTypeToKsqlCompatible(String kafkaType) {
        if (kafkaType == null) return "STRING";
        return switch (kafkaType.toUpperCase()) {
            case "INTEGER", "INT" -> "INT";
            case "LONG", "BIGINT" -> "BIGINT";
            case "DOUBLE", "FLOAT" -> "DOUBLE";
            case "BOOLEAN" -> "BOOLEAN";
            case "STRING", "CHAR", "VARCHAR" -> "STRING";
            case "INSTANT", "TIMESTAMP" -> "BIGINT"; // as epoch millis
            case "BIGDECIMAL", "MAP", "OBJECT", "JSON" -> "STRING"; // generic fallback
            case "BYTE[]" -> "BYTES";
            default -> "STRING";
        };
    }
}
