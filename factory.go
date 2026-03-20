// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package snowflakereceiver // import "github.com/npcomplete777/snowflakereceiver-v2"

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/npcomplete777/snowflakereceiver-v2/internal/metadata"
)

// NewFactory creates a new receiver factory for Snowflake.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
	)
}

func createDefaultConfig() component.Config {
	cfg := scraperhelper.NewDefaultControllerConfig()
	cfg.CollectionInterval = 5 * time.Minute

	return &Config{
		ControllerConfig:     cfg,
		Database:             "SNOWFLAKE",
		Schema:               "ACCOUNT_USAGE",
		Role:                 "ACCOUNTADMIN",
		QueryTimeout:         60 * time.Second,
		MetricsLookback:      2 * time.Hour,
		MetricsBuilderConfig: metadata.DefaultMetricsBuilderConfig(),
	}
}

func createMetricsReceiver(
	_ context.Context,
	params receiver.Settings,
	rConf component.Config,
	consumer consumer.Metrics,
) (receiver.Metrics, error) {
	cfg := rConf.(*Config)

	ns := newSnowflakeScraper(params, cfg)

	return scraperhelper.NewMetricsController(
		&cfg.ControllerConfig,
		params,
		consumer,
		scraperhelper.AddScraper(metadata.Type, ns),
	)
}
