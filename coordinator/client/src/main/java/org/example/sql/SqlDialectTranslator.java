package org.example.sql;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.dialect.HiveSqlDialect;
import org.apache.calcite.sql.dialect.PostgresqlSqlDialect;
import org.apache.calcite.sql.dialect.AnsiSqlDialect;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParser.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SqlDialectTranslator {

    private static final Logger log = LoggerFactory.getLogger(SqlDialectTranslator.class);

    public enum Dialect {
        NEUTRAL,
        POSTGRESQL,
        FLINK,
        KAFKA
    }

    public static String translate(String sql, String to) {
        if (sql == null || sql.isEmpty()) {
            return sql;
        }
        to = to.toLowerCase();
        if (to.contains("psql") || to.contains("postgres") || to.contains("postgresql")) {
            return translate(sql, Dialect.POSTGRESQL);
        }
        if (to.contains("kafka")) {
            return translate(sql, Dialect.KAFKA);
        }
        return sql;
    }

    public static String translate(String sql, Dialect to) {
        try {
            sql = sql.trim();
            if (sql.endsWith(";")) {
                sql = sql.substring(0, sql.length() - 1);
            }

            SqlParser.Config cfg = SqlParser.config();
            SqlParser parser = SqlParser.create(sql, cfg);
            SqlNode node = parser.parseStmt();

            SqlDialect dialect = switch (to) {
                case POSTGRESQL -> PostgresqlSqlDialect.DEFAULT;
                case FLINK -> HiveSqlDialect.DEFAULT;
                case KAFKA -> KafkaSqlDialect.DEFAULT;
                default -> AnsiSqlDialect.DEFAULT;
            };

            String translated = node.toSqlString(dialect).getSql();

            if (to == Dialect.KAFKA && node instanceof SqlSelect) {
                translated += " EMIT CHANGES;";
            }

            return translated;

        } catch (Exception e) {
            throw new RuntimeException("SQL translation error", e);
        }
    }

}
