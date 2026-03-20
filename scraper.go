// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package snowflakereceiver // import "github.com/npcomplete777/snowflakereceiver-v2"

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	sf "github.com/snowflakedb/gosnowflake"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/npcomplete777/snowflakereceiver-v2/internal/metadata"
)

type snowflakeScraper struct {
	config *Config
	db     *sql.DB
	logger *zap.Logger
	mb     *metadata.MetricsBuilder
	mu     sync.Mutex
}

func newSnowflakeScraper(settings receiver.Settings, config *Config) *snowflakeScraper {
	return &snowflakeScraper{
		config: config,
		logger: settings.Logger,
		mb:     metadata.NewMetricsBuilder(config.MetricsBuilderConfig, settings),
	}
}

func (s *snowflakeScraper) Start(ctx context.Context, _ component.Host) error {
	s.logger.Info("Starting Snowflake receiver")

	dsn, err := sf.DSN(&sf.Config{
		Account:   s.config.Account,
		User:      s.config.Username,
		Password:  string(s.config.Password),
		Warehouse: s.config.Warehouse,
		Database:  s.config.Database,
		Schema:    s.config.Schema,
		Role:      s.config.Role,
	})
	if err != nil {
		return fmt.Errorf("failed to build Snowflake DSN: %w", err)
	}

	db, err := sql.Open("snowflake", dsn)
	if err != nil {
		return fmt.Errorf("failed to open Snowflake connection: %w", err)
	}

	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(10 * time.Minute)

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return fmt.Errorf("failed to ping Snowflake: %w", err)
	}

	s.mu.Lock()
	s.db = db
	s.mu.Unlock()

	s.logger.Info("Successfully connected to Snowflake")
	return nil
}

func (s *snowflakeScraper) Shutdown(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *snowflakeScraper) ScrapeMetrics(ctx context.Context) (pmetric.Metrics, error) {
	s.mu.Lock()
	db := s.db
	s.mu.Unlock()

	if db == nil {
		return pmetric.NewMetrics(), fmt.Errorf("database connection not initialized")
	}

	now := pcommon.NewTimestampFromTime(time.Now())
	lookbackSeconds := -int64(s.config.MetricsLookback.Seconds())
	var errs []error

	if err := s.scrapeQueryHistory(ctx, db, now, lookbackSeconds); err != nil {
		errs = append(errs, fmt.Errorf("query history: %w", err))
	}
	if err := s.scrapeWarehouseCredits(ctx, db, now, lookbackSeconds); err != nil {
		errs = append(errs, fmt.Errorf("warehouse credits: %w", err))
	}
	if err := s.scrapeStorageUsage(ctx, db, now); err != nil {
		errs = append(errs, fmt.Errorf("storage usage: %w", err))
	}
	if err := s.scrapeDatabaseStorage(ctx, db, now); err != nil {
		errs = append(errs, fmt.Errorf("database storage: %w", err))
	}
	if err := s.scrapeLoginHistory(ctx, db, now, lookbackSeconds); err != nil {
		errs = append(errs, fmt.Errorf("login history: %w", err))
	}
	if err := s.scrapeWarehouseLoad(ctx, db, now, lookbackSeconds); err != nil {
		errs = append(errs, fmt.Errorf("warehouse load: %w", err))
	}
	if err := s.scrapeAutoClusteringCredits(ctx, db, now, lookbackSeconds); err != nil {
		errs = append(errs, fmt.Errorf("auto clustering credits: %w", err))
	}
	if err := s.scrapePipeCredits(ctx, db, now, lookbackSeconds); err != nil {
		errs = append(errs, fmt.Errorf("pipe credits: %w", err))
	}

	rb := s.mb.NewResourceBuilder()
	rb.SetDbSystemNameSnowflake()

	if len(errs) > 0 {
		return s.mb.Emit(metadata.WithResource(rb.Emit())), fmt.Errorf("scrape errors: %v", errs)
	}
	return s.mb.Emit(metadata.WithResource(rb.Emit())), nil
}

func (s *snowflakeScraper) scrapeQueryHistory(ctx context.Context, db *sql.DB, now pcommon.Timestamp, lookbackSeconds int64) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryQueryHistory, lookbackSeconds)
	if err != nil {
		return fmt.Errorf("query query_history: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var warehouse, status sql.NullString
		var queryCount, bytesScanned, rowsProduced sql.NullInt64
		var execTimeMS, compTimeMS, queuedTimeMS, blockedTimeMS sql.NullInt64

		err := rows.Scan(&warehouse, &status, &queryCount,
			&execTimeMS, &bytesScanned, &rowsProduced,
			&compTimeMS, &queuedTimeMS, &blockedTimeMS)
		if err != nil {
			s.logger.Error("Failed to scan query history row", zap.Error(err))
			continue
		}

		wh := nullStr(warehouse)
		st := nullStr(status)

		if queryCount.Valid {
			s.mb.RecordSnowflakeQueryCountDataPoint(now, queryCount.Int64, wh, st)
		}
		if execTimeMS.Valid {
			s.mb.RecordSnowflakeQueryExecutionTimeTotalDataPoint(now, float64(execTimeMS.Int64)/1000.0, wh, st)
		}
		if bytesScanned.Valid {
			s.mb.RecordSnowflakeQueryBytesScannedTotalDataPoint(now, bytesScanned.Int64, wh)
		}
		if rowsProduced.Valid {
			s.mb.RecordSnowflakeQueryRowsProducedTotalDataPoint(now, rowsProduced.Int64, wh)
		}
		if compTimeMS.Valid {
			s.mb.RecordSnowflakeQueryCompilationTimeTotalDataPoint(now, float64(compTimeMS.Int64)/1000.0, wh)
		}
		if queuedTimeMS.Valid {
			s.mb.RecordSnowflakeQueryQueuedOverloadTimeTotalDataPoint(now, float64(queuedTimeMS.Int64)/1000.0, wh)
		}
		if blockedTimeMS.Valid {
			s.mb.RecordSnowflakeQueryBlockedTimeTotalDataPoint(now, float64(blockedTimeMS.Int64)/1000.0, wh)
		}
	}
	return rows.Err()
}

func (s *snowflakeScraper) scrapeWarehouseCredits(ctx context.Context, db *sql.DB, now pcommon.Timestamp, lookbackSeconds int64) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryWarehouseCredits, lookbackSeconds)
	if err != nil {
		return fmt.Errorf("query warehouse credits: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var warehouse sql.NullString
		var creditsUsed, creditsCloudServices sql.NullFloat64

		err := rows.Scan(&warehouse, &creditsUsed, &creditsCloudServices)
		if err != nil {
			s.logger.Error("Failed to scan warehouse credits row", zap.Error(err))
			continue
		}

		wh := nullStr(warehouse)
		if creditsUsed.Valid {
			s.mb.RecordSnowflakeWarehouseCreditsUsedDataPoint(now, creditsUsed.Float64, wh)
		}
		if creditsCloudServices.Valid {
			s.mb.RecordSnowflakeWarehouseCreditsCloudServicesDataPoint(now, creditsCloudServices.Float64, wh)
		}
	}
	return rows.Err()
}

func (s *snowflakeScraper) scrapeStorageUsage(ctx context.Context, db *sql.DB, now pcommon.Timestamp) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	var storageBytes, stageBytes, failsafeBytes sql.NullInt64
	err := db.QueryRowContext(ctx, queryStorageUsage).Scan(&storageBytes, &stageBytes, &failsafeBytes)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil
		}
		return fmt.Errorf("query storage usage: %w", err)
	}

	if storageBytes.Valid {
		s.mb.RecordSnowflakeStorageBytesDataPoint(now, storageBytes.Int64)
	}
	if stageBytes.Valid {
		s.mb.RecordSnowflakeStorageStageBytesDataPoint(now, stageBytes.Int64)
	}
	if failsafeBytes.Valid {
		s.mb.RecordSnowflakeStorageFailsafeBytesDataPoint(now, failsafeBytes.Int64)
	}
	return nil
}

func (s *snowflakeScraper) scrapeDatabaseStorage(ctx context.Context, db *sql.DB, now pcommon.Timestamp) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryDatabaseStorage)
	if err != nil {
		return fmt.Errorf("query database storage: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var dbName sql.NullString
		var avgDBBytes, avgFailsafeBytes sql.NullFloat64

		err := rows.Scan(&dbName, &avgDBBytes, &avgFailsafeBytes)
		if err != nil {
			s.logger.Error("Failed to scan database storage row", zap.Error(err))
			continue
		}

		name := nullStr(dbName)
		if avgDBBytes.Valid {
			s.mb.RecordSnowflakeDatabaseStorageBytesDataPoint(now, avgDBBytes.Float64, name)
		}
		if avgFailsafeBytes.Valid {
			s.mb.RecordSnowflakeDatabaseFailsafeBytesDataPoint(now, avgFailsafeBytes.Float64, name)
		}
	}
	return rows.Err()
}

func (s *snowflakeScraper) scrapeLoginHistory(ctx context.Context, db *sql.DB, now pcommon.Timestamp, lookbackSeconds int64) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryLoginHistory, lookbackSeconds)
	if err != nil {
		return fmt.Errorf("query login history: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var loginStatus, clientType sql.NullString
		var loginCount sql.NullInt64

		err := rows.Scan(&loginStatus, &clientType, &loginCount)
		if err != nil {
			s.logger.Error("Failed to scan login history row", zap.Error(err))
			continue
		}

		if loginCount.Valid {
			s.mb.RecordSnowflakeLoginsTotalDataPoint(now, loginCount.Int64, nullStr(loginStatus), nullStr(clientType))
		}
	}
	return rows.Err()
}

func (s *snowflakeScraper) scrapeWarehouseLoad(ctx context.Context, db *sql.DB, now pcommon.Timestamp, lookbackSeconds int64) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryWarehouseLoad, lookbackSeconds)
	if err != nil {
		return fmt.Errorf("query warehouse load: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var warehouse sql.NullString
		var avgRunning, avgQueued, avgBlocked sql.NullFloat64

		err := rows.Scan(&warehouse, &avgRunning, &avgQueued, &avgBlocked)
		if err != nil {
			s.logger.Error("Failed to scan warehouse load row", zap.Error(err))
			continue
		}

		wh := nullStr(warehouse)
		if avgRunning.Valid {
			s.mb.RecordSnowflakeWarehouseQueryActiveAvgDataPoint(now, avgRunning.Float64, wh)
		}
		if avgQueued.Valid {
			s.mb.RecordSnowflakeWarehouseQueryQueuedAvgDataPoint(now, avgQueued.Float64, wh)
		}
		if avgBlocked.Valid {
			s.mb.RecordSnowflakeWarehouseQueryBlockedAvgDataPoint(now, avgBlocked.Float64, wh)
		}
	}
	return rows.Err()
}

func (s *snowflakeScraper) scrapeAutoClusteringCredits(ctx context.Context, db *sql.DB, now pcommon.Timestamp, lookbackSeconds int64) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryAutoClusteringCredits, lookbackSeconds)
	if err != nil {
		return fmt.Errorf("query auto clustering credits: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var tableName, dbName, schemaName sql.NullString
		var creditsUsed sql.NullFloat64

		err := rows.Scan(&tableName, &dbName, &schemaName, &creditsUsed)
		if err != nil {
			s.logger.Error("Failed to scan auto clustering credits row", zap.Error(err))
			continue
		}

		if creditsUsed.Valid {
			s.mb.RecordSnowflakeAutoClusteringCreditsUsedDataPoint(now, creditsUsed.Float64,
				nullStr(dbName), nullStr(schemaName), nullStr(tableName))
		}
	}
	return rows.Err()
}

func (s *snowflakeScraper) scrapePipeCredits(ctx context.Context, db *sql.DB, now pcommon.Timestamp, lookbackSeconds int64) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.QueryTimeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, queryPipeCredits, lookbackSeconds)
	if err != nil {
		return fmt.Errorf("query pipe credits: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var pipeName sql.NullString
		var creditsUsed sql.NullFloat64

		err := rows.Scan(&pipeName, &creditsUsed)
		if err != nil {
			s.logger.Error("Failed to scan pipe credits row", zap.Error(err))
			continue
		}

		if creditsUsed.Valid {
			s.mb.RecordSnowflakePipeCreditsUsedDataPoint(now, creditsUsed.Float64, nullStr(pipeName))
		}
	}
	return rows.Err()
}

func nullStr(ns sql.NullString) string {
	if !ns.Valid {
		return ""
	}
	return ns.String
}
