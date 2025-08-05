
package org.example.sql;

import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.avatica.util.Quoting;
import org.apache.calcite.sql.*;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.impl.SqlParserImpl;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.example.connection.KsqlDBQueryExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class QueryParser {

    public static class TableInfo {
        Set<String> columns = new HashSet<>();
        List<String> conditions = new ArrayList<>();
    }

    private static final Logger log = LoggerFactory.getLogger(QueryParser.class);
    private String sql;
    private Map<String, TableInfo> tableData;
    private Map<String, String> subqueries = new HashMap<>();
    private SqlParser.Config config;
    private static SqlParser parser;
    private static SqlNode node;
    private static String select = "";
    private static String from = "";
    private static String where = "";
    private static String join = "";


    public QueryParser(String sql) throws Exception {
        setQuery(sql);
    }

    public QueryParser()  {
        sql = "";
    }

    public void setQuery(String sql) throws Exception {
        SqlParser.Config conf = SqlParser.configBuilder()
                        .setParserFactory(SqlParserImpl.FACTORY)
                        .setQuoting(Quoting.DOUBLE_QUOTE)
                        .setUnquotedCasing(Casing.TO_UPPER)
                        .setQuotedCasing(Casing.UNCHANGED)
                        .setConformance(SqlConformanceEnum.DEFAULT)
                        .build();
        setQuery(sql, conf);
    }
    public void setQuery(String sql, SqlParser.Config conf) throws Exception {
        this.sql = sql;
        this.config = conf;
        this.parser = SqlParser.create(sql, this.config);
        this.node = parser.parseQuery();
        this.join = "";
        this.tableData = parse(sql);
        subqueries = new HashMap<>();
        for (Map.Entry<String, TableInfo> entry : this.tableData.entrySet()) {
            String table = entry.getKey();
            TableInfo info = entry.getValue();

            log.debug(table + ":" + info.columns + ":" + info.conditions);
            String projection = info.columns.isEmpty() ? "*" : String.join(", ", info.columns);
            StringBuilder subquery = new StringBuilder("SELECT " + projection + " FROM " + table);


            if (!info.conditions.isEmpty()) {
                subquery.append(" WHERE ").append(String.join(" AND ", info.conditions));
            }
            this.subqueries.put(table, subquery.toString());

            if (!from.contains("Source:" + table)) {
                if (!from.isEmpty()) {
                    from += ", ";
                }
                from += "Source:" + table;
            }

        }
        if (subqueries.isEmpty()) {
            String patternFrom = "(?i)\\bfrom\\b\\s+(.+?)(?=\\bwhere\\b|$)";
            Matcher matcherFrom = Pattern.compile(patternFrom).matcher(sql);
            if (matcherFrom.find()) {
                from = matcherFrom.group(1).trim();
            }
            String patternWhere = "(?i)\\bwhere\\b\\s+(.+?)(?=;|$)";
            Matcher matcherWhere = Pattern.compile(patternWhere).matcher(sql);
            if (matcherWhere.find()) {
                where = matcherWhere.group(1).trim();
            }
        }

    }

    public Map<String, String> getSubqueries() {
        return subqueries;
    }

    public String getSubqueriesString() {
        if (sql.isEmpty()) {
            return "";
        }
        Map<String, String> subqueries = getSubqueries();
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT ").append(select).append("\n");
        sb.append("FROM ").append(from).append("\n");
        if (!where.isEmpty()) {
            sb.append("WHERE ").append(where).append("\n");
        }
        if (!join.isEmpty()) {
            sb.append(where.isEmpty() ? "WHERE " : "AND " ).append(join).append("\n\n");
        }
        subqueries.forEach((table, query) -> {
            sb.append("--Source:").append(table).append("\n");
            sb.append(query).append(";\n\n");
        });

        return sb.toString();
    }

    private static Map<String, TableInfo> parse(String sql) throws Exception {

        Map<String, TableInfo> tableMap = new HashMap<>();

        node.accept(new SqlShuttle() {
            @Override
            public SqlNode visit(SqlIdentifier id) {
                if (id.names.size() == 2) {
                    String table = id.names.get(0);
                    String column = id.names.get(1);
                    tableMap.computeIfAbsent(table, k -> new TableInfo()).columns.add(column);
                }
                return super.visit(id);
            }

            @Override
            public SqlNode visit(SqlCall call) {
                if (call instanceof SqlJoin join) {
                    SqlNode condition = join.getCondition();
                    if (condition != null) {
                        parseWhere(condition, tableMap);
                    }
                }
                return super.visit(call);
            }
        });

        if (node instanceof SqlSelect selectNode) {
            // SELECT clause
            List<SqlNode> selectList = selectNode.getSelectList().getList();
            List<String> projections = new ArrayList<>();
            for (SqlNode s : selectList) {
                if (s instanceof SqlIdentifier id && id.isStar()) {
                    projections.add("*");
                } else {
                    projections.add(s.toString());
                }
            }
            log.debug(projections.toString());
            select = String.join(", ", projections);

            // WHERE clause
            SqlNode whereNode = selectNode.getWhere();
            SqlNode whereClause = selectNode.getWhere();
            if (whereClause != null) {
                parseWhere(whereClause, tableMap);
                log.debug(whereClause.toString());
            }
        }

        return tableMap;
    }

    private static void parseWhere(SqlNode condition, Map<String, TableInfo> tableMap) {
        if (condition instanceof SqlBasicCall call) {
            if (call.getOperator().getKind() == SqlKind.AND || call.getOperator().getKind() == SqlKind.OR) {
                for (SqlNode operand : call.getOperandList()) {
                    parseWhere(operand, tableMap);
                }
            } else {
                Set<String> tablesInvolved = new HashSet<>();

                for (SqlNode operand : call.getOperandList()) {
                    if (operand instanceof SqlIdentifier id && id.names.size() == 2) {
                        tablesInvolved.add(id.names.get(0));
                    }
                    log.debug(operand.toString());
                }

                if (tablesInvolved.size() == 1) {
                    String table = tablesInvolved.iterator().next();
                    tableMap.computeIfAbsent(table, k -> new TableInfo()).conditions.add(call.toString());
                } else if (tablesInvolved.size() > 1) {
                    log.debug("Join condition: " + call.toString());
                    if (join.isEmpty()) {
                        join = call.toString();
                    } else {
                        join  += ", " + call.toString();
                    }
                }
            }
        }
    }

    /*
    public static void main(String[] args) throws Exception {
        QueryParser parser = new QueryParser();

        String sql1 = "select * from a where a is not null";
        parser.setQuery(sql1);
        System.out.println("\nquery : " + sql1 + "\nresult :\n" + parser.getSubqueriesString());

        String sql2 = "select a.name, b.thing from a,b where a.id=b.a_id";
        parser.setQuery(sql2);
        System.out.println("\nquery : " + sql2 + "\nresult :\n" + parser.getSubqueriesString());

        String sql3 = "select a.name, b.thing from a join b on a.id=b.a_id";
        parser.setQuery(sql3);

    }*/
}
