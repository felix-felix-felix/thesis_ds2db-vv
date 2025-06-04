#### fetch flink 

```shell 

sessionHandle=$(docker exec sql-client curl -s -X POST http://localhost:8085/v1/sessions | jq -r '.sessionHandle')
operationHandle=$( docker exec sql-client curl -s -X POST   "http://localhost:8085/v1/sessions/$SESSION_HANDLE/statements"   -H "Content-Type: application/json"   --data '{"statement": "SELECT * FROM stream_table;"}'  | jq -r '.operationHandle')
docker exec sql-client curl --request GET "http://localhost:8085/v1/sessions/${sessionHandle}/operations/${operationHandle}/result/0"

```
```output

```

```shell 
OPERATION_HANDLE=$( docker exec sql-client curl -s -X POST \
  http://localhost:8085/v1/sessions/$SESSION_HANDLE/statements \
  -H "Content-Type: application/json" \
  --data '{"statement": "SELECT * FROM stream_table;"}' )

```

```shell 
docker exec sql-client curl --request GET http://localhost:8085/v1/sessions/${sessionHandle}/operations/${operationHandle}/result/0

```
```shell 
                                 Dload  Upload   Total   Spent    Left  Speed
  0     0    0     0    0     0      0      0 --:--:-- --:--:-- --:--:--     0100  6349  100  6349    0     0   974k      0 --:--:-- --:--:-- --:--:-- 1033k
```
```output
  % Total    % Received % Xferd  Average Speed   Time    Time     Time  Current
                                 Dload  Upload   Total   Spent    Left  Speed

```
```output
Error response from daemon: No such container: sal-client

```
```output
/bin/bash: line 1: doker: command not found

```
```
```shell 
```
```shell 
```
```shell 
```
