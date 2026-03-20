// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package snowflakereceiver

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/npcomplete777/snowflakereceiver-v2/internal/metadata"
)

func TestNewSnowflakeScraper(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.Account = "xy12345.us-east-1"
	cfg.Username = "testuser"
	cfg.Password = "testpass"

	params := receivertest.NewNopSettings(metadata.Type)
	scraper := newSnowflakeScraper(params, cfg)
	require.NotNil(t, scraper)
	assert.NotNil(t, scraper.mb)
	assert.NotNil(t, scraper.logger)
}

func TestScrapeWithoutConnection(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.Account = "xy12345.us-east-1"
	cfg.Username = "testuser"
	cfg.Password = "testpass"

	params := receivertest.NewNopSettings(metadata.Type)
	scraper := newSnowflakeScraper(params, cfg)

	// Scraping without a connection should return an error.
	_, err := scraper.ScrapeMetrics(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "database connection not initialized")
}

func TestShutdownWithoutConnection(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.Account = "xy12345.us-east-1"
	cfg.Username = "testuser"
	cfg.Password = "testpass"

	params := receivertest.NewNopSettings(metadata.Type)
	scraper := newSnowflakeScraper(params, cfg)

	// Shutdown without a connection should succeed.
	err := scraper.Shutdown(context.Background())
	require.NoError(t, err)
}

func TestNullStr(t *testing.T) {
	assert.Equal(t, "", nullStr(sql.NullString{Valid: false}))
	assert.Equal(t, "", nullStr(sql.NullString{Valid: true, String: ""}))
	assert.Equal(t, "test", nullStr(sql.NullString{Valid: true, String: "test"}))
}
