package org.example.sql;

import org.example.conf.Config;
import org.example.connection.Executors.QueryExecutor;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;


public class SemiJoinTable implements Sql {

    private final Config config = new Config();
    private Table source = null;
    private Table target = null;
    private Variable sourceKey = null;
    private Variable targetKey = null;
    private List<Variable> variables = null;
    private Conditions conditions = null;
    private String whereExsits = null;

    public SemiJoinTable(Table source, Table target, Variable sourceKey, Variable targetKey,  List<Variable> variables, Conditions where) {
        this.source = source;
        this.target = target;
        this.sourceKey = sourceKey;
        this.targetKey = targetKey;
        this.variables = variables;
        this.conditions = where;
    }

    @Override
    public List<Variable> getSelect() {
        return variables;
    }

    @Override
    public List<String> getSelectNames(boolean withPrefix) {
        return variables.stream().map(withPrefix ? Variable::getName : Variable::getNameWithoutPrefix).collect(Collectors.toList());
    }

    @Override
    public List<String> getSelectAlias() {
        return variables.stream().map(Variable::getAlias).collect(Collectors.toList());
    }

   public String getSource() {
        return source.getSystem();
   }
    @Override
    public List<Table> getFrom() {
        List<Table> tables = new ArrayList<>();
        tables.add(source);
        return tables;
    }

    @Override
    public Conditions getWhere() {
        return conditions;
    }

    @Override
    public void setWhere(Conditions conditions) {
    }

    @Override
    public String getWhereExsits() {
        switch (source.getSystem()) {
            case "kafka" -> {
                return String.format("JOIN %s AS %s ON %s.%s = %s.%s",
                        target.getName() ,target.getAlias(),
                        target.getAlias(), targetKey,
                        source.getAlias(), sourceKey);
            }
            case "postgresql" -> {
               return String.format("WHERE EXISTS (SELECT 1 FROM %s AS %s WHERE %s.%s = %s.%s)",
                       target.getName(), target.getAlias(),
                       target.getAlias(), targetKey,
                       source.getAlias(), sourceKey);
            }
            default -> throw new IllegalStateException("Unexpected value: " + source.getSystem());
        }
    }

    @Override
    public Float getTimeout() {
        return 0f;
    }

    @Override
    public Integer getLimit() {
        return 0;
    }

    @Override
    public void execute(QueryExecutor queryExecutor) throws Exception {

    }

    @Override
    public void setWhere(Object o) {

    }
}
