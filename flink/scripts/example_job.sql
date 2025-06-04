SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming'; -- execution mode either 'batch' or 'streaming'
-- SET 'sql-client.execution.result-mode' = 'table'; -- available values: 'table', 'changelog' and 'tableau'
-- SET 'sql-client.execution.max-table-result.rows' = '10000'; -- optional: maximum number of maintained rows
-- SET 'parallelism.default' = '1'; -- optional: Flink's parallelism (1 by default)
-- SET 'pipeline.auto-watermark-interval' = '200'; --optional: interval for periodic watermarks
-- SET 'pipeline.max-parallelism' = '10'; -- optional: Flink's maximum parallelism
-- SET 'table.exec.state.ttl' = '1000'; -- optional: table program's idle state time
-- SET 'restart-strategy' = 'fixed-delay';

-- Configuration options for adjusting and tuning table programs.

SET 'table.optimizer.join-reorder-enabled' = 'true';
SET 'table.exec.spill-compression.enabled' = 'true';
SET 'table.exec.spill-compression.block-size' = '128kb';
CREATE TABLE war_and_peace (
  row_num INT,
  row_len INT,
  row_txt STRING
) WITH (
  'connector' = 'filesystem',
  'path' = '/tmp/data/war_and_peace.csv',

  'format' = 'csv'
);

SELECT * FROM war_and_peace;
