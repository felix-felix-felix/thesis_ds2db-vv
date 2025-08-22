package org.example.sql;

public class Condition {
    private Variable leftVar = null;
    private Variable rightVar = null;
    private String operator = "";
    public Condition(Variable leftVar, Variable rightVar, String operator) {
        assert leftVar != null && rightVar != null && operator != null && !operator.trim().isEmpty();
        this.leftVar = leftVar;
        this.rightVar = rightVar;
        if (operator.equals("=") || operator.equals(">") || operator.equals("<") || operator.equals("<=") || operator.equals(">=") || operator.equals("!=")) {
            this.operator = operator;
        }
    }
    public Variable getLeftVar() {
        return leftVar;
    }
    public Variable getRightVar() {
        return rightVar;
    }
    public String getOperator() {
        return operator;
    }
     @Override
     public String toString() {
         return leftVar + " " + operator + " " + rightVar;
     }
}
