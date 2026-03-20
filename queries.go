// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package snowflakereceiver // import "github.com/npcomplete777/snowflakereceiver-v2"

const (
	// queryQueryHistory aggregates query metrics by warehouse and execution status
	// over the lookback window. Uses ACCOUNT_USAGE.QUERY_HISTORY which has up to
	// 45 minutes of latency.
	queryQueryHistory = `
SELECT
	COALESCE(warehouse_name, 'NO_WAREHOUSE') as warehouse_name,
	execution_status,
	COUNT(*) as query_count,
	SUM(execution_time) as total_execution_time_ms,
	SUM(bytes_scanned) as total_bytes_scanned,
	SUM(rows_produced) as total_rows_produced,
	SUM(compilation_time) as total_compilation_time_ms,
	SUM(queued_overload_time) as total_queued_overload_time_ms,
	SUM(transaction_blocked_time) as total_blocked_time_ms
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('second', ?, CURRENT_TIMESTAMP())
GROUP BY warehouse_name, execution_status`

	// queryWarehouseCredits aggregates warehouse credit consumption over the
	// lookback window. Uses ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY.
	queryWarehouseCredits = `
SELECT
	warehouse_name,
	SUM(credits_used) as credits_used,
	SUM(credits_used_cloud_services) as credits_cloud_services
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('second', ?, CURRENT_TIMESTAMP())
GROUP BY warehouse_name`

	// queryStorageUsage gets the most recent storage usage for the account.
	// Uses ACCOUNT_USAGE.STORAGE_USAGE.
	queryStorageUsage = `
SELECT
	storage_bytes,
	stage_bytes,
	failsafe_bytes
FROM SNOWFLAKE.ACCOUNT_USAGE.STORAGE_USAGE
ORDER BY usage_date DESC
LIMIT 1`

	// queryDatabaseStorage gets the most recent per-database storage usage.
	// Uses ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY.
	queryDatabaseStorage = `
SELECT
	database_name,
	average_database_bytes,
	average_failsafe_bytes
FROM SNOWFLAKE.ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY
WHERE usage_date = (
	SELECT MAX(usage_date)
	FROM SNOWFLAKE.ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY
)`

	// queryLoginHistory aggregates login attempts by status and client type
	// over the lookback window. Uses ACCOUNT_USAGE.LOGIN_HISTORY.
	queryLoginHistory = `
SELECT
	CASE WHEN is_success = 'YES' THEN 'SUCCESS' ELSE 'FAILED_LOGIN' END as login_status,
	COALESCE(reported_client_type, 'UNKNOWN') as client_type,
	COUNT(*) as login_count
FROM SNOWFLAKE.ACCOUNT_USAGE.LOGIN_HISTORY
WHERE event_timestamp >= DATEADD('second', ?, CURRENT_TIMESTAMP())
GROUP BY login_status, client_type`

	// queryWarehouseLoad aggregates warehouse load metrics over the lookback
	// window. Uses ACCOUNT_USAGE.WAREHOUSE_LOAD_HISTORY.
	queryWarehouseLoad = `
SELECT
	warehouse_name,
	AVG(avg_running) as avg_running,
	AVG(avg_queued_load) as avg_queued_load,
	AVG(avg_blocked) as avg_blocked
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_LOAD_HISTORY
WHERE start_time >= DATEADD('second', ?, CURRENT_TIMESTAMP())
GROUP BY warehouse_name`

	// queryAutoClusteringCredits aggregates auto-clustering credit usage
	// over the lookback window. Uses ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY.
	queryAutoClusteringCredits = `
SELECT
	table_name,
	database_name,
	schema_name,
	SUM(credits_used) as credits_used
FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
WHERE start_time >= DATEADD('second', ?, CURRENT_TIMESTAMP())
GROUP BY table_name, database_name, schema_name`

	// queryPipeCredits aggregates Snowpipe credit usage over the lookback
	// window. Uses ACCOUNT_USAGE.PIPE_USAGE_HISTORY.
	queryPipeCredits = `
SELECT
	pipe_name,
	SUM(credits_used) as credits_used
FROM SNOWFLAKE.ACCOUNT_USAGE.PIPE_USAGE_HISTORY
WHERE start_time >= DATEADD('second', ?, CURRENT_TIMESTAMP())
GROUP BY pipe_name`
)
