#!/bin/bash
set -e

echo "Starting session..."
sessionHandle=$(docker exec coordinator curl --request POST http://flink:8083/v1/sessions | jq -r '.sessionHandle')
echo "Session Handle: $sessionHandle"

wait_for_completion() {
  local statement_id="$1"
  local status=""
  while [[ "$status" != "FINISHED" && "$status" != "ERROR" && "$status" != "CANCELED" ]]; do
    sleep 1
    status_response=$(docker exec coordinator curl --silent \
      "http://flink:8083/v1/sessions/${sessionHandle}/statements/${statement_id}")
    status=$(echo "$status_response" | jq -r '.status')
    echo "Status of statement $statement_id: $status"
  done

  if [[ "$status" == "ERROR" ]]; then
    echo "Statement failed:"
    echo "$status_response" | jq '.'
    exit 1
  fi
}

run_statement() {
  local query="$1"
  local response
  response=$(docker exec coordinator curl --silent --request POST \
    "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
    -H "Content-Type: application/json" \
    --data "{\"statement\": \"$query\"}")
  #echo "$response" | jq
  echo "$response" | jq -r '.operationHandle'

}
fetch_results() {
  local statement_id="$1"
  local max_retries="${2:-5}"
  local retries=0

  echo "Fetching results for statement $statement_id..."

  local fetch_url="http://flink:8083/v1/sessions/${sessionHandle}/operations/${statement_id}/result/0"

  while [[ $retries -lt $max_retries && -n "$fetch_url" ]]; do
    echo "Fetching page $((retries+1)) from $fetch_url"
    response=$(docker exec coordinator curl --silent --request GET "$fetch_url")

    echo "Result page $((retries+1)):"
    echo "$response" | jq .

    # Extract nextResultUri if present
    nextResultUri=$(echo "$response" | jq -r '.nextResultUri // empty')

    # Check if there is data
    data_count=$(echo "$response" | jq '.results.data | length // 0')
    echo "Data count in this page: $data_count"

    if [[ -z "$nextResultUri" ]]; then
      echo "No more pages to fetch."
      break
    fi

    if [[ "$nextResultUri" == /* ]]; then
      fetch_url="http://flink:8083${nextResultUri}"
    else
      fetch_url="$nextResultUri"
    fi
    if [[ "$fetch_url" != "$last_fetch_url" ]]; then
      last_fetch_url="$fetch_url"
    else
      retries=$((retries + 1))
      echo "Fetch URL did not change — exiting loop to avoid repeat."
      break
    fi
    sleep 1
  done

  if [[ $retries -ge $max_retries ]]; then
    echo "Max retries ($max_retries) reached."
  fi
}

flink_run_query() {
  local query="$1"
  echo "Running: $query"
  stmt_id=$(run_statement "$query")
  echo "stmtid : $stmt_id"
  #wait_for_completion "$stmt_id"
  
  if [[ "$query" =~ ^(SHOW|SELECT) ]]; then
    #sleep 2
    #wait_for_completion "$stmt_id"
    fetch_results "$stmt_id"
  #else
    # For others (e.g. USE, CREATE), just wait until done
    #wait_for_completion "$stmt_id"
    #sleep 2
  fi
}
psql_run_query() {
  local query="$1"
  echo "Running psql query: $query"

  docker exec -i postgres psql -U postgres -d pgdb -c "$query"
}


#flink_run_query "SELECT 1"

#flink_run_query "SHOW CATALOGS"

#flink_run_query "SHOW DATABASES IN default_catalog"

# Run USE statements separately
flink_run_query "USE CATALOG default_catalog"

flink_run_query "USE default_database"

flink_run_query "CREATE TEMPORARY TABLE sink(a INT) WITH ('connector' = 'print')"

flink_run_query "INSERT INTO sink VALUES (1), (2), (3)"

#flink_run_query "SHOW TABLES"

flink_run_query "CREATE TABLE stream_table ( stream_id INT, val STRING, \`event_time\` TIMESTAMP(3) ) WITH ( 'connector' = 'datagen', 'rows-per-second' = '1', 'fields.stream_id.kind' = 'sequence', 'fields.stream_id.start' = '1', 'fields.stream_id.end' = '1000', 'fields.val.length' = '10' );" 
flink_run_query "SHOW TABLES"
flink_run_query "SELECT * FROM stream_table LIMIT 2"

psql_run_query "CREATE EXTENSION IF NOT EXISTS jdbc_fdw;"

psql_run_query "DROP SERVER IF EXISTS flink_server CASCADE;"

psql_run_query "
CREATE SERVER flink_server
FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
  drivername 'org.apache.calcite.avatica.remote.Driver',
  url 'jdbc:avatica:remote:url=http://sql-client:8083',
  querytimeout '10'
);
"

psql_run_query "
CREATE USER MAPPING FOR CURRENT_USER
SERVER flink_server
OPTIONS (
  username '', -- or 'admin'
  password ''
);
"

psql_run_query "
CREATE FOREIGN TABLE stream_job (
  stream_id INTEGER,
  val TEXT,
  event_time TIMESTAMP
)
SERVER flink_server
OPTIONS (
  table_name 'stream_table'
);
"

psql_run_query "SELECT CURRENT_TIME;"
# this s the initialization similar to multicorn fdw 
# the query of strem table dosent return valid result's
# when i open jdbc via sql gateway the stream_job is also not avialable
# i belive this is due to an issue with flink sessions 
# the table also dosent exsist in sqlline
psql_run_query "SELECT stream_id FROM stream_job WHERE stream_id IS NOT NULL LIMIT 1;"
psql_run_query "SELECT * FROM stream_job LIMIT 5;"

#  docker exec -it sqlline bash
#  root@b2d59d7d5664:/# java -cp "flink-sql-jdbc-driver-bundle.jar" org.apache.flink.table.client.SqlClient
#  Exception in thread "main" java.lang.NoClassDefFoundError: org/slf4j/LoggerFactory
        #  at org.apache.flink.table.client.SqlClient.<clinit>(SqlClient.java:69)
#  Caused by: java.lang.ClassNotFoundException: org.slf4j.LoggerFactory
        #  at java.net.URLClassLoader.findClass(URLClassLoader.java:387)
        #  at java.lang.ClassLoader.loadClass(ClassLoader.java:418)
        #  at sun.misc.Launcher$AppClassLoader.loadClass(Launcher.java:352)
        #  at java.lang.ClassLoader.loadClass(ClassLoader.java:351)
        #  ... 1 more
#  root@b2d59d7d5664:/# java -cp "sqlline.jar:slf4j-api.jar:slf4j-simple.jar:flink-sql-jdbc-driver-bundle.jar" sqlline.SqlLine
#  sqlline version 1.12.0
#  sqlline> !connect jdbc:flink://flink:8083
#  Enter username for jdbc:flink://flink:8083:
#  Enter password for jdbc:flink://flink:8083:
#  [main] INFO org.apache.flink.table.client.gateway.ExecutorImpl - Open session to http://flink:8083 with connection version: V2.
#  Error: FlinkConnection#setReadOnly is not supported yet. (state=,code=0)
#  Error: FlinkDatabaseMetaData#getDefaultTransactionIsolation is not supported (state=,code=0)
#  0: jdbc:flink://flink:8083> select * from stream_job;
#  >
#  org.apache.flink.table.client.gateway.SqlExecutionException: Failed to get response for the operation e78ebd9c-d335-4ab0-8828-2bc8ffe77377.
        #  at org.apache.flink.table.client.gateway.ExecutorImpl.getFetchResultResponse(ExecutorImpl.java:489)
        #  at org.apache.flink.table.client.gateway.ExecutorImpl.fetchUtilResultsReady(ExecutorImpl.java:449)
        #  at org.apache.flink.table.client.gateway.ExecutorImpl.executeStatement(ExecutorImpl.java:310)
        #  at org.apache.flink.table.jdbc.FlinkStatement.executeInternal(FlinkStatement.java:137)
        #  at org.apache.flink.table.jdbc.FlinkStatement.execute(FlinkStatement.java:122)
        #  at sqlline.Commands.executeSingleQuery(Commands.java:1130)
        #  at sqlline.Commands.execute(Commands.java:1079)
        #  at sqlline.Commands.sql(Commands.java:1033)
        #  at sqlline.SqlLine.dispatch(SqlLine.java:822)
        #  at sqlline.SqlLine.begin(SqlLine.java:596)
        #  at sqlline.SqlLine.start(SqlLine.java:269)
        #  at sqlline.SqlLine.main(SqlLine.java:208)
#  Caused by: org.apache.flink.runtime.rest.util.RestClientException: [Internal server error., <Exception on server side:
#  org.apache.flink.table.gateway.api.utils.SqlGatewayException: org.apache.flink.table.gateway.api.utils.SqlGatewayException: Failed to fetchResults.
        #  at org.apache.flink.table.gateway.rest.handler.statement.FetchResultsHandler.handleRequest(FetchResultsHandler.java:91)
        #  at org.apache.flink.table.gateway.rest.handler.AbstractSqlGatewayRestHandler.respondToRequest(AbstractSqlGatewayRestHandler.java:84)
        #  at org.apache.flink.table.gateway.rest.handler.AbstractSqlGatewayRestHandler.respondToRequest(AbstractSqlGatewayRestHandler.java:52)
        #  at org.apache.flink.runtime.rest.handler.AbstractHandler.respondAsLeader(AbstractHandler.java:196)
        #  at org.apache.flink.runtime.rest.handler.LeaderRetrievalHandler.lambda$channelRead0$0(LeaderRetrievalHandler.java:88)
        #  at java.base/java.util.Optional.ifPresent(Optional.java:183)
        #  at org.apache.flink.util.OptionalConsumer.ifPresent(OptionalConsumer.java:45)
        #  at org.apache.flink.runtime.rest.handler.LeaderRetrievalHandler.channelRead0(LeaderRetrievalHandler.java:85)
        #  at org.apache.flink.runtime.rest.handler.LeaderRetrievalHandler.channelRead0(LeaderRetrievalHandler.java:50)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler.channelRead(SimpleChannelInboundHandler.java:99)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:444)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:420)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.fireChannelRead(AbstractChannelHandlerContext.java:412)
        #  at org.apache.flink.runtime.rest.handler.router.RouterHandler.routed(RouterHandler.java:115)
        #  at org.apache.flink.runtime.rest.handler.router.RouterHandler.channelRead0(RouterHandler.java:94)
        #  at org.apache.flink.runtime.rest.handler.router.RouterHandler.channelRead0(RouterHandler.java:55)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler.channelRead(SimpleChannelInboundHandler.java:99)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:444)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:420)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.fireChannelRead(AbstractChannelHandlerContext.java:412)
        #  at org.apache.flink.shaded.netty4.io.netty.handler.codec.MessageToMessageDecoder.channelRead(MessageToMessageDecoder.java:103)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:444)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:420)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.fireChannelRead(AbstractChannelHandlerContext.java:412)
        #  at org.apache.flink.runtime.rest.FileUploadHandler.channelRead0(FileUploadHandler.java:233)
        #  at org.apache.flink.runtime.rest.FileUploadHandler.channelRead0(FileUploadHandler.java:70)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.SimpleChannelInboundHandler.channelRead(SimpleChannelInboundHandler.java:99)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:444)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:420)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.fireChannelRead(AbstractChannelHandlerContext.java:412)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.CombinedChannelDuplexHandler$DelegatingChannelHandlerContext.fireChannelRead(CombinedChannelDuplexHandler.java:436)
        #  at org.apache.flink.shaded.netty4.io.netty.handler.codec.ByteToMessageDecoder.fireChannelRead(ByteToMessageDecoder.java:346)
        #  at org.apache.flink.shaded.netty4.io.netty.handler.codec.ByteToMessageDecoder.channelRead(ByteToMessageDecoder.java:318)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.CombinedChannelDuplexHandler.channelRead(CombinedChannelDuplexHandler.java:251)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:442)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:420)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.fireChannelRead(AbstractChannelHandlerContext.java:412)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.DefaultChannelPipeline$HeadContext.channelRead(DefaultChannelPipeline.java:1410)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:440)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.AbstractChannelHandlerContext.invokeChannelRead(AbstractChannelHandlerContext.java:420)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.DefaultChannelPipeline.fireChannelRead(DefaultChannelPipeline.java:919)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.nio.AbstractNioByteChannel$NioByteUnsafe.read(AbstractNioByteChannel.java:166)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoop.processSelectedKey(NioEventLoop.java:788)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoop.processSelectedKeysOptimized(NioEventLoop.java:724)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoop.processSelectedKeys(NioEventLoop.java:650)
        #  at org.apache.flink.shaded.netty4.io.netty.channel.nio.NioEventLoop.run(NioEventLoop.java:562)
        #  at org.apache.flink.shaded.netty4.io.netty.util.concurrent.SingleThreadEventExecutor$4.run(SingleThreadEventExecutor.java:997)
        #  at org.apache.flink.shaded.netty4.io.netty.util.internal.ThreadExecutorMap$2.run(ThreadExecutorMap.java:74)
        #  at java.base/java.lang.Thread.run(Thread.java:829)
#  Caused by: org.apache.flink.table.gateway.api.utils.SqlGatewayException: Failed to fetchResults.
        #  at org.apache.flink.table.gateway.service.SqlGatewayServiceImpl.fetchResults(SqlGatewayServiceImpl.java:229)
        #  at org.apache.flink.table.gateway.rest.handler.statement.FetchResultsHandler.handleRequest(FetchResultsHandler.java:89)
        #  ... 48 more
#  Caused by: org.apache.flink.table.gateway.service.utils.SqlExecutionException: Failed to execute the operation e78ebd9c-d335-4ab0-8828-2bc8ffe77377.
        #  at org.apache.flink.table.gateway.service.operation.OperationManager$Operation.processThrowable(OperationManager.java:414)
        #  at org.apache.flink.table.gateway.service.operation.OperationManager$Operation.lambda$run$0(OperationManager.java:267)
        #  at java.base/java.util.concurrent.Executors$RunnableAdapter.call(Executors.java:515)
        #  at java.base/java.util.concurrent.FutureTask.run(FutureTask.java:264)
        #  at java.base/java.util.concurrent.Executors$RunnableAdapter.call(Executors.java:515)
        #  at java.base/java.util.concurrent.FutureTask.run(FutureTask.java:264)
        #  at java.base/java.util.concurrent.ThreadPoolExecutor.runWorker(ThreadPoolExecutor.java:1128)
        #  at java.base/java.util.concurrent.ThreadPoolExecutor$Worker.run(ThreadPoolExecutor.java:628)
        #  ... 1 more
#  Caused by: org.apache.flink.table.api.ValidationException: SQL validation failed. From line 1, column 15 to line 1, column 24: Object 'stream_job' not found
        #  at org.apache.flink.table.planner.calcite.FlinkPlannerImpl.org$apache$flink$table$planner$calcite$FlinkPlannerImpl$$validate(FlinkPlannerImpl.scala:200)
        #  at org.apache.flink.table.planner.calcite.FlinkPlannerImpl.validate(FlinkPlannerImpl.scala:117)
        #  at org.apache.flink.table.planner.operations.SqlNodeToOperationConversion.convert(SqlNodeToOperationConversion.java:259)
        #  at org.apache.flink.table.planner.delegation.ParserImpl.parse(ParserImpl.java:106)
        #  at org.apache.flink.table.gateway.service.operation.OperationExecutor.executeStatement(OperationExecutor.java:210)
        #  at org.apache.flink.table.gateway.service.SqlGatewayServiceImpl.lambda$executeStatement$1(SqlGatewayServiceImpl.java:212)
        #  at org.apache.flink.table.gateway.service.operation.OperationManager.lambda$submitOperation$1(OperationManager.java:119)
        #  at org.apache.flink.table.gateway.service.operation.OperationManager$Operation.lambda$run$0(OperationManager.java:258)
        #  ... 7 more
#  Caused by: org.apache.calcite.runtime.CalciteContextException: From line 1, column 15 to line 1, column 24: Object 'stream_job' not found
        #  at java.base/jdk.internal.reflect.NativeConstructorAccessorImpl.newInstance0(Native Method)
        #  at java.base/jdk.internal.reflect.NativeConstructorAccessorImpl.newInstance(NativeConstructorAccessorImpl.java:62)
        #  at java.base/jdk.internal.reflect.DelegatingConstructorAccessorImpl.newInstance(DelegatingConstructorAccessorImpl.java:45)
        #  at java.base/java.lang.reflect.Constructor.newInstance(Constructor.java:490)
        #  at org.apache.calcite.runtime.Resources$ExInstWithCause.ex(Resources.java:505)
        #  at org.apache.calcite.sql.SqlUtil.newContextException(SqlUtil.java:932)
        #  at org.apache.calcite.sql.SqlUtil.newContextException(SqlUtil.java:917)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.newValidationError(SqlValidatorImpl.java:5276)
        #  at org.apache.calcite.sql.validate.IdentifierNamespace.resolveImpl(IdentifierNamespace.java:183)
        #  at org.apache.calcite.sql.validate.IdentifierNamespace.validateImpl(IdentifierNamespace.java:188)
        #  at org.apache.calcite.sql.validate.AbstractNamespace.validate(AbstractNamespace.java:89)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateNamespace(SqlValidatorImpl.java:1059)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateQuery(SqlValidatorImpl.java:1034)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateFrom(SqlValidatorImpl.java:3319)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateFrom(SqlValidatorImpl.java:3301)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateSelect(SqlValidatorImpl.java:3628)
        #  at org.apache.calcite.sql.validate.SelectNamespace.validateImpl(SelectNamespace.java:64)
        #  at org.apache.calcite.sql.validate.AbstractNamespace.validate(AbstractNamespace.java:89)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateNamespace(SqlValidatorImpl.java:1059)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateQuery(SqlValidatorImpl.java:1034)
        #  at org.apache.calcite.sql.SqlSelect.validate(SqlSelect.java:248)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validateScopedExpression(SqlValidatorImpl.java:1009)
        #  at org.apache.calcite.sql.validate.SqlValidatorImpl.validate(SqlValidatorImpl.java:758)
        #  at org.apache.flink.table.planner.calcite.FlinkPlannerImpl.org$apache$flink$table$planner$calcite$FlinkPlannerImpl$$validate(FlinkPlannerImpl.scala:196)
        #  ... 14 more
#  Caused by: org.apache.calcite.sql.validate.SqlValidatorException: Object 'stream_job' not found
        #  at java.base/jdk.internal.reflect.NativeConstructorAccessorImpl.newInstance0(Native Method)
        #  at java.base/jdk.internal.reflect.NativeConstructorAccessorImpl.newInstance(NativeConstructorAccessorImpl.java:62)
        #  at java.base/jdk.internal.reflect.DelegatingConstructorAccessorImpl.newInstance(DelegatingConstructorAccessorImpl.java:45)
        #  at java.base/java.lang.reflect.Constructor.newInstance(Constructor.java:490)
        #  at org.apache.calcite.runtime.Resources$ExInstWithCause.ex(Resources.java:505)
        #  at org.apache.calcite.runtime.Resources$ExInst.ex(Resources.java:599)
        #  ... 33 more
#  
#  End of exception on server side>]
        #  at org.apache.flink.runtime.rest.RestClient.parseResponse(RestClient.java:644)
        #  at org.apache.flink.runtime.rest.RestClient.lambda$submitRequest$6(RestClient.java:628)
        #  at java.util.concurrent.CompletableFuture.uniCompose(CompletableFuture.java:966)
        #  at java.util.concurrent.CompletableFuture$UniCompose.tryFire(CompletableFuture.java:940)
        #  at java.util.concurrent.CompletableFuture$Completion.run(CompletableFuture.java:456)
        #  at java.util.concurrent.ThreadPoolExecutor.runWorker(ThreadPoolExecutor.java:1149)
        #  at java.util.concurrent.ThreadPoolExecutor$Worker.run(ThreadPoolExecutor.java:624)
        #  at java.lang.Thread.run(Thread.java:750)
#  0: jdbc:flink://flink:8083> show catalogs;
#  +-----------------+
#  |  catalog name   |
#  +-----------------+
#  | default_catalog |
#  +-----------------+
#  1 row selected (0.173 seconds)
#  0: jdbc:flink://flink:8083> show databases;
#  +------------------+
#  |  database name   |
#  +------------------+
#  | default_database |
#  +------------------+
#  1 row selected (0.134 seconds)
#  0: jdbc:flink://flink:8083> show tables;
#  +------------+
#  | table name |
#  +------------+
#  No rows selected (0.116 seconds)
#  0: jdbc:flink://flink:8083>
