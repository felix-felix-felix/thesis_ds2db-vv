package org.example.sql;

import org.example.connection.QueryExecutor;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class Subquery implements Sql {
    private Table source = null;
    private List<Variable> variables = new ArrayList<>();
    private Conditions conditions = null;
    public Subquery(Table source, List<Variable> variables, Conditions conditions) {
        this.source = source;
        this.variables = variables;
        this.conditions = conditions;
    }
    @Override
    public List<Variable> getSelect() {
        return variables;
    }


    @Override
    public List<String> getSelectNames() {
        return variables.stream().map(Variable::getName).collect(Collectors.toList());
    }

    @Override
    public List<String> getSelectAlias() {
        return variables.stream().map(Variable::getAlias).collect(Collectors.toList());
    }
    @Override
    public List<Table> getFrom() {
        List<Table> tables = new ArrayList<>();
        tables.add(source);
        return tables;
    }

    @Override
    public void execute(QueryExecutor queryExecutor) throws Exception {
        queryExecutor.execute(this.toString());
    }

    public Table getSource() {
        return source;
    }
    public List<Variable> getVariables() {
        return variables;
    }
    public Conditions getWhere() {
        return conditions;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT ");
        for (Variable v : variables) sb.append("  ").append(v).append("\n");

        sb.append("FROM " + source+ "\n");

        if (conditions != null) {
            sb.append("WHERE ").append(conditions).append("\n");
        }
        return sb.toString();
    }
}
