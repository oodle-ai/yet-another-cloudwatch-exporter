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
	"context"
	"testing"

	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus-community/yet-another-cloudwatch-exporter/pkg/model"
)

// requestedWindows gives the length and delay of each query, by metric name.
func requestedWindows(requests []*model.CloudwatchData) map[string]metricWindow {
	windows := make(map[string]metricWindow, len(requests))
	for _, request := range requests {
		windows[request.MetricName] = metricWindow{
			length: request.GetMetricDataProcessingParams.Length,
			delay:  request.GetMetricDataProcessingParams.Delay,
		}
	}
	return windows
}

func TestRunDiscoveryJobWindow(t *testing.T) {
	metrics := []*model.Metric{
		{MetricName: "CPUUtilization", Namespace: "AWS/EC2", Dimensions: []model.Dimension{{Name: "InstanceId", Value: "i-1"}}},
		{MetricName: "NetworkIn", Namespace: "AWS/EC2", Dimensions: []model.Dimension{{Name: "InstanceId", Value: "i-1"}}},
	}
	// CPUUtilization has its own config, and IncludeAllMetrics adds
	// NetworkIn.
	baseJob := model.DiscoveryJob{
		Namespace:         "AWS/EC2",
		IncludeAllMetrics: true,
		Metrics: []*model.MetricConfig{
			{Name: "CPUUtilization", Statistics: []string{"Average"}, Period: 60, Length: 900, Delay: 120},
		},
	}

	tests := []struct {
		name   string
		length int64
		delay  int64
		want   map[string]metricWindow
	}{
		{
			name: "zero keeps the defaults",
			want: map[string]metricWindow{
				"CPUUtilization": {length: 900, delay: 120},
				"NetworkIn":      {length: 600, delay: 300},
			},
		},
		{
			name:   "job window applies only to added metrics",
			length: 780,
			delay:  120,
			want: map[string]metricWindow{
				"CPUUtilization": {length: 900, delay: 120},
				"NetworkIn":      {length: 780, delay: 120},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := baseJob
			job.Length = tt.length
			job.Delay = tt.delay
			processor := &recordingProcessor{}
			_, _ = runDiscoveryJob(
				context.Background(),
				promslog.NewNopLogger(),
				job,
				"us-east-1",
				keepQueryTaggingClient{},
				keepQueryCloudwatchClient{metrics: metrics},
				processor,
			)
			require.Equal(t, tt.want, requestedWindows(processor.requests))
		})
	}
}
