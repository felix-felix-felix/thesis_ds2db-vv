package org.example.sql;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class Conditions{
     private static final Logger log = LoggerFactory.getLogger(SqlQuerey.class);
    private List<Condition> conditions = new ArrayList<>();
    private List<String> andOrs = new ArrayList<>();
    public Conditions() {
    }
    public Conditions(List<Condition> conditions, List<String> andOrs) {
        this.conditions = conditions;
        this.andOrs = andOrs;
    }
    public void add(Condition c) {
        if (conditions.size() == 0) {
            conditions.add(c);
        } else {
            log.error("inserting condition in no emty conditions without AND or OR");
        }
    }
    public void add(Condition c, String andOr) {
        andOr = andOr.toLowerCase();
        if (conditions.size() != 0 && (andOr.equals("and") || andOr.equals("or"))) {
            conditions.add(new Condition(c.getLeftVar(), c.getRightVar(), c.getOperator()));
            andOrs.add(andOr);
        } else {
            if (andOr.equals("and") || andOr.equals("or")) {
                log.error("inserting condition in emty conditions with AND or OR");
            } else {
                log.error("provided and/or condition is not supported");
            }
        }
    }
    public List<Condition> getConditions() {
        return conditions;
    }
    public void remove(Condition c) {
        conditions.remove(c);
    }
    public List<String> getAndOrs() {
        return andOrs;
    }
     @Override
     public String toString() {
         StringBuilder sb = new StringBuilder();
         for (int i = 0; i < conditions.size(); i++) {
             sb.append(conditions.get(i));
             if (i < andOrs.size()) {
                 sb.append(" ").append(andOrs.get(i).toUpperCase()).append(" ");
             }
         }
         return sb.toString();
     }
     public List<Condition> getOrConditions() {
        List<Condition> orConditions = new ArrayList<>();
        for (int i = 0; i < andOrs.size(); i++) {
            if (andOrs.get(i).equals("or")) {
                if (!orConditions.contains(conditions.get(i))) orConditions.add(conditions.get(i));
                orConditions.add(conditions.get(i+1));
            }
        }
        return orConditions;
     }
     public List<Condition> getAndConditions() {
        List<Condition> andConditions = new ArrayList<>();
        for (int i = 0; i < andOrs.size(); i++) {
            if (andOrs.get(i).equals("and")) andConditions.add(conditions.get(i));
            andConditions.add(conditions.get(i+1));
        }
        return andConditions;
     }
}
