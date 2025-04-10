# Zu meinem Stand
## Psql -> Flink join auf stream seite 
psql in Flink zu registrieren funktioniert und kann gejoint werden.

## Flink -> Psql joi auf db seite
Ich glaube, es ist nicht möglich, ohne Hive Flink in psql zu registrieren.  
Flink unterstützt JDBC als eingehenden Connector, hat aber keinen JDBC-Endpoint.  
[Flink JDBC Driver](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/jdbcdriver/)

Für den Endpoint sehe ich zwei Optionen:

---

### 1. Hive-Endpoint wieder integrieren
d.h. sql gateway nutz hive als endpoint, psql regisitriet hive catalog 
**Pro:**
- Habe ich bereits programmiert, müsste es nur noch in Docker integrieren.

**Contra:**
- (Noch unklar – ggf. Overhead, zusätzliche Abhängigkeit)

---

### 2. Flink REST-Endpoint nutzen und individuellen FDW erstellen  
Rest kann nicht direkt als fdw in psql registiret werden, aber scheinbar möglich mit [Multicorn](https://dba.stackexchange.com/questions/37664/rest-webservice-as-a-foreign-data-wrapper-in-postgresql)
**Pro:**
- Kein Hive notwendig

**Contra:**
- PostgreSQL unterstützt REST nicht direkt als FDW
---

### 3. Einen eigenen Catalog erstellen, der über JDBC auf Flink zugreift, für Read-Only in PostgreSQL  
**Pro:**
- Beide Joins können denselben Catalog verwenden

**Contra:**
- Sehr aufwändig umzusetzen

---
