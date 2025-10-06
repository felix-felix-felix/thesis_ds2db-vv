package org.example.sql;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

public class Variable {
    private String prefix = "";
    private final String name;
    private String alias;
    private String type;
    private boolean isLiteral;

    public Variable(String name, String alias, String type) {
        this(name, alias);
        this.type = type;
    }
    public Variable(String name, String alias) {
        this(name);
        assert name != null && alias != null && !name.trim().isEmpty() && !alias.trim().isEmpty();
        this.alias = alias;
    }
    public Variable(String name) {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("Variable name cannot be null or empty");
        }
        name = name.trim();
        if (!name.contains(".")) {
            throw new IllegalArgumentException("Variable name must be qualified (e.g., alias.column): " + name);
        }
        name = name.trim();
        List<String> split = Arrays.asList(name.split("\\."));
        if (split.size() >= 2) {

            StringBuilder prefixBuilder = new StringBuilder();
            prefixBuilder.append(split.getFirst());
            for (int i = 1; i < split.size()-1; i++) {
                prefixBuilder.append(".");
                prefixBuilder.append(split.get(i));
            }
            this.prefix = prefixBuilder.toString();
            this.name = split.getLast();
        } else {
            this.name = name;
        }
    }
    public Variable(String name, boolean isLiteral) {
        this.name = name;
        this.isLiteral = isLiteral;

        if (!isLiteral && (!this.name.contains("."))) {
            throw new IllegalArgumentException("Variable name must be qualified (e.g., alias.column): " + this.name);
        }
    }
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Variable variable = (Variable) o;
        return Objects.equals(name, variable.name) &&
                Objects.equals(alias, variable.alias) &&
                Objects.equals(type, variable.type);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, alias, type);
    }
    public String getName() {
        return prefix.isEmpty() ?  (isLiteral ? name : name.toLowerCase()) : (prefix + "." + (isLiteral ? name : name.toLowerCase()));
    }
    public String getAlias() {
        return alias;
    }
    public String getPrefix() {
        return prefix;
    }
    public String getNameWithoutPrefix() {
        return (isLiteral ? name : name.toLowerCase());
    }
    public String getType() {
        return type;
    }
    public boolean isLiteral() {
        return isLiteral;
    }
    @Override
    public String toString() {
        return alias != null ? (isLiteral ? name : name.toLowerCase()) + " AS " + alias : (isLiteral ? name : name.toLowerCase());
    }
}
