package org.example.sql;

import java.util.List;
import java.util.Objects;

public class Table{
    String system = null;
    boolean isStream = false;
    String db = null;
    String name = null;
    String alias = null;

    SqlQuerey querey = null;

     public Table(String system, String db, String name) {
         this.system = system;
         this.isStream = List.of("kafka", "spark", "flink", "nebula_stream").contains(system);
         this.db = db;
         this.name = name;
     }
    public Table(String system, String db, String name, String alias) {
        this.system = system;
        this.isStream = List.of("kafka", "spark", "flink", "nebula_stream").contains(system);
        this.db = db;
        this.name = name;
        this.alias = alias;
    }

    public String getName() {
        return name;
    }
    public boolean isStream() {
         return isStream;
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
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        Table table = (Table) o;

        return Objects.equals(system, table.system)
                && Objects.equals(db, table.db)
                && Objects.equals(name, table.name);
    }

    @Override
     public String toString() {
         String base = system + "." + db + "." + name;
         return alias != null ? base + " AS " + alias : base;
     }
}
