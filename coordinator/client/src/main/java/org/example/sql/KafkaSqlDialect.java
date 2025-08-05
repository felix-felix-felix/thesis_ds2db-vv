package org.example.sql;

import org.apache.calcite.sql.SqlDialect;

public class KafkaSqlDialect extends SqlDialect {

    public static final SqlDialect DEFAULT = new KafkaSqlDialect(EMPTY_CONTEXT);

    public KafkaSqlDialect(Context context) {
        super(context);
    }

    @Override
    public boolean supportsCharSet() {
        return false;
    }


    @Override
    public String quoteIdentifier(String val) {
        return "`" + val + "`";
    }

}
