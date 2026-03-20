// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package snowflakereceiver // import "github.com/npcomplete777/snowflakereceiver-v2"

import (
	"fmt"
	"time"

	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/npcomplete777/snowflakereceiver-v2/internal/metadata"
)

// Config defines the configuration for the Snowflake receiver.
type Config struct {
	scraperhelper.ControllerConfig `mapstructure:",squash"`

	// Account is the Snowflake account identifier (e.g., "xy12345.us-east-1").
	Account string `mapstructure:"account"`

	// Username is the Snowflake username.
	Username string `mapstructure:"username"`

	// Password is the Snowflake password.
	Password configopaque.String `mapstructure:"password"`

	// Warehouse is the Snowflake warehouse to use for queries.
	Warehouse string `mapstructure:"warehouse"`

	// Database is the Snowflake database to query. Defaults to "SNOWFLAKE".
	Database string `mapstructure:"database"`

	// Schema is the Snowflake schema. Defaults to "ACCOUNT_USAGE".
	Schema string `mapstructure:"schema"`

	// Role is the Snowflake role. Defaults to "ACCOUNTADMIN".
	Role string `mapstructure:"role"`

	// QueryTimeout is the maximum duration for a single query.
	QueryTimeout time.Duration `mapstructure:"query_timeout"`

	// MetricsLookback is the lookback window for time-based ACCOUNT_USAGE queries.
	// ACCOUNT_USAGE views have up to 45 minutes of latency, so this should be
	// at least 1 hour. Defaults to 2 hours.
	MetricsLookback time.Duration `mapstructure:"metrics_lookback"`

	// MetricsBuilderConfig controls which metrics are enabled.
	metadata.MetricsBuilderConfig `mapstructure:",squash"`
}

func (cfg *Config) Validate() error {
	if cfg.Account == "" {
		return fmt.Errorf("account is required")
	}
	if cfg.Username == "" {
		return fmt.Errorf("username is required")
	}
	if cfg.Password == "" {
		return fmt.Errorf("password is required")
	}
	if cfg.ControllerConfig.CollectionInterval <= 0 {
		return fmt.Errorf("collection_interval must be positive")
	}
	if cfg.QueryTimeout < 0 {
		return fmt.Errorf("query_timeout cannot be negative")
	}
	if cfg.MetricsLookback < time.Hour {
		return fmt.Errorf("metrics_lookback must be at least 1 hour due to ACCOUNT_USAGE view latency (got %s)", cfg.MetricsLookback)
	}
	return nil
}
