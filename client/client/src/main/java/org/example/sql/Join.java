package org.example.sql;

public class Join {
    Table leftSource = null;
    Table rightSource = null;
    Variable leftVar = null;
    Variable rightVar = null;
    public Join(Table leftSource, Variable leftVar, Table rightSource, Variable rightVar) {
        this.leftSource = leftSource;
        this.rightSource = rightSource;
        this.leftVar = leftVar;
        this.rightVar = rightVar;
    }
    public Table getLeftSource() {
        return leftSource;
    }
    public Table getRightSource() {
        return rightSource;
    }
    public Variable getLeftVar() {
        return leftVar;
    }
    public Variable getRightVar() {
        return rightVar;
    }
    public Variable getVar(Table table) {
        if (table.equals(leftSource)) return leftVar;
        if (table.equals(rightSource)) return rightVar;
        return null;
    }
     @Override
     public String toString() {
         return " JOIN " + rightSource + " ON " + leftSource.getAlias() + "." + leftVar +
                 " = " + rightSource.getAlias() + "." + rightVar + " ";
     }
}
