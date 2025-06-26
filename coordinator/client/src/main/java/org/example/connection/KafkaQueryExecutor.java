package org.example.connection;

import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.RelConversionException;
import org.apache.calcite.tools.ValidationException;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.schema.SchemaPlus;

import java.io.FileReader;
import java.sql.*;
import java.util.Properties;

public class KafkaQueryExecutor implements QueryExecutor {

    private Connection connection;

    @Override
    public Connection getConnection() {
        return connection;
    }

    @Override
    public void connect() throws Exception {
        Properties info = new Properties();
        info.setProperty("model", "src/main/resources/kafka.json");

        connection = DriverManager.getConnection("jdbc:calcite:", info);
    }

    @Override
    public ResultSet execute(String sql) throws Exception {
        if (connection == null) throw new IllegalStateException("Not connected.");

        Statement stmt = connection.createStatement();
        return stmt.executeQuery(sql);
    }

    @Override
    public void close() throws Exception {
        if (connection != null) {
            connection.close();
            connection = null;
        }
    }
}
