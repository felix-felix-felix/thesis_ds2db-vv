package org.example.sql;

public class Table{
    String system = null;
    String db = null;
    String name = null;
    String alias = null;

    SqlQuerey querey = null;

     public Table(String system, String db, String name) {
         this.system = system;
         this.db = db;
         this.name = name;
     }
    public Table(String system, String db, String name, String alias) {
        this.system = system;
        this.db = db;
        this.name = name;
        this.alias = alias;
    }

    public String getName() {
        return name;
    }
    public String getAlias() {
        return alias;
    }
    public String getSystem() {
        return system;
    }
    public String getDb() {
        return db;
    }
     @Override
     public String toString() {
         String base = system + "." + db + "." + name;
         return alias != null ? base + " AS " + alias : base;
     }
}
