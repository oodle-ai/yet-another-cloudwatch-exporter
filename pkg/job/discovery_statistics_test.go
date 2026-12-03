// Copyright 2026 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package job

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/model"
)

func TestGetStatistics(t *testing.T) {
	tests := []struct {
		metricName string
		want       []string
	}{
		{metricName: "Latency", want: defaultStatisticsForLatencyMetric},
		{metricName: "ELBAuthLatency", want: defaultStatisticsForLatencyMetric},
		{metricName: "Duration", want: defaultStatisticsForLatencyMetric},
		{metricName: "TargetResponseTime", want: defaultStatisticsForLatencyMetric},
		{metricName: "ExecutionTime", want: defaultStatisticsForLatencyMetric},
		{metricName: "RequestCount", want: defaultStatistics},
		{metricName: "VolumeIdleTime", want: defaultStatistics},
		{metricName: "JVMGCOldCollectionTime", want: defaultStatistics},
		{metricName: "ReadLatencyLogVolume", want: defaultStatistics},
	}
	for _, tt := range tests {
		t.Run(tt.metricName, func(t *testing.T) {
			got := getStatistics(&model.Metric{MetricName: tt.metricName})
			assert.Equal(t, tt.want, got)
		})
	}
}
