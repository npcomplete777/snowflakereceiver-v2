// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package snowflakereceiver

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap/confmaptest"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/npcomplete777/snowflakereceiver-v2/internal/metadata"
)

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		config  Config
		wantErr bool
		errMsg  string
	}{
		{
			name: "valid config",
			config: Config{
				Account:  "xy12345.us-east-1",
				Username: "user",
				Password: "pass",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 5 * time.Minute,
				},
				QueryTimeout:    60 * time.Second,
				MetricsLookback: 2 * time.Hour,
			},
			wantErr: false,
		},
		{
			name: "missing account",
			config: Config{
				Username: "user",
				Password: "pass",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 5 * time.Minute,
				},
				QueryTimeout:    60 * time.Second,
				MetricsLookback: 2 * time.Hour,
			},
			wantErr: true,
			errMsg:  "account is required",
		},
		{
			name: "missing username",
			config: Config{
				Account:  "xy12345.us-east-1",
				Password: "pass",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 5 * time.Minute,
				},
				QueryTimeout:    60 * time.Second,
				MetricsLookback: 2 * time.Hour,
			},
			wantErr: true,
			errMsg:  "username is required",
		},
		{
			name: "missing password",
			config: Config{
				Account:  "xy12345.us-east-1",
				Username: "user",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 5 * time.Minute,
				},
				QueryTimeout:    60 * time.Second,
				MetricsLookback: 2 * time.Hour,
			},
			wantErr: true,
			errMsg:  "password is required",
		},
		{
			name: "zero collection interval",
			config: Config{
				Account:  "xy12345.us-east-1",
				Username: "user",
				Password: "pass",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 0,
				},
				QueryTimeout:    60 * time.Second,
				MetricsLookback: 2 * time.Hour,
			},
			wantErr: true,
			errMsg:  "collection_interval must be positive",
		},
		{
			name: "negative query timeout",
			config: Config{
				Account:  "xy12345.us-east-1",
				Username: "user",
				Password: "pass",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 5 * time.Minute,
				},
				QueryTimeout:    -1 * time.Second,
				MetricsLookback: 2 * time.Hour,
			},
			wantErr: true,
			errMsg:  "query_timeout cannot be negative",
		},
		{
			name: "metrics_lookback too short",
			config: Config{
				Account:  "xy12345.us-east-1",
				Username: "user",
				Password: "pass",
				ControllerConfig: scraperhelper.ControllerConfig{
					CollectionInterval: 5 * time.Minute,
				},
				QueryTimeout:    60 * time.Second,
				MetricsLookback: 30 * time.Minute,
			},
			wantErr: true,
			errMsg:  "metrics_lookback must be at least 1 hour",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	factory := NewFactory()
	cfg := factory.CreateDefaultConfig()

	sub, err := cm.Sub(component.NewIDWithName(metadata.Type, "").String())
	require.NoError(t, err)
	require.NoError(t, sub.Unmarshal(cfg))

	expected := factory.CreateDefaultConfig().(*Config)
	expected.Account = "xy12345.us-east-1"
	expected.Username = "otel_user"
	expected.Password = "secret"
	expected.Warehouse = "COMPUTE_WH"
	expected.ControllerConfig.CollectionInterval = 5 * time.Minute
	expected.QueryTimeout = 60 * time.Second
	expected.MetricsLookback = 2 * time.Hour
	assert.Equal(t, expected, cfg)
}

func TestLoadConfigAll(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	factory := NewFactory()
	cfg := factory.CreateDefaultConfig()

	sub, err := cm.Sub(component.NewIDWithName(metadata.Type, "all").String())
	require.NoError(t, err)
	require.NoError(t, sub.Unmarshal(cfg))

	sfCfg := cfg.(*Config)
	assert.Equal(t, "xy12345.us-east-1", sfCfg.Account)
	assert.Equal(t, "otel_user", sfCfg.Username)
	assert.Equal(t, "COMPUTE_WH", sfCfg.Warehouse)
	assert.Equal(t, "SNOWFLAKE", sfCfg.Database)
	assert.Equal(t, "ACCOUNT_USAGE", sfCfg.Schema)
	assert.Equal(t, "SYSADMIN", sfCfg.Role)
	assert.Equal(t, 10*time.Minute, sfCfg.ControllerConfig.CollectionInterval)
	assert.Equal(t, 120*time.Second, sfCfg.QueryTimeout)
	assert.Equal(t, 4*time.Hour, sfCfg.MetricsLookback)
	assert.True(t, sfCfg.Metrics.SnowflakeAutoClusteringCreditsUsed.Enabled)
	assert.True(t, sfCfg.Metrics.SnowflakePipeCreditsUsed.Enabled)
}
