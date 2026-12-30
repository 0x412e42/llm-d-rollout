// Package prom reads Endpoint Picker and model-server metrics from Prometheus.
package prom

import (
	"context"
	"fmt"
	"math"
	"time"

	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
)

type API interface {
	Query(ctx context.Context, query string, at time.Time, opts ...promv1.Option) (model.Value, promv1.Warnings, error)
}

type Client struct {
	API API
	Now func() time.Time
}

func (c Client) number(ctx context.Context, query string, at time.Time) (*float64, error) {
	result, err := c.query(ctx, query, at)
	if err != nil {
		return nil, err
	}
	var number float64
	switch result := result.(type) {
	case *model.Scalar:
		number = float64(result.Value)
	case model.Vector:
		if len(result) == 0 {
			return nil, nil
		}
		if len(result) > 1 {
			return nil, fmt.Errorf("query %s returned %d series, want one", query, len(result))
		}
		number = float64(result[0].Value)
	default:
		return nil, fmt.Errorf("query %s returned %s, want one number", query, result.Type())
	}
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return nil, nil
	}
	return &number, nil
}

func (c Client) vector(ctx context.Context, query string, at time.Time) (model.Vector, error) {
	result, err := c.query(ctx, query, at)
	if err != nil {
		return nil, err
	}
	vector, ok := result.(model.Vector)
	if !ok {
		return nil, fmt.Errorf("query %s returned %s, want a vector", query, result.Type())
	}
	return vector, nil
}

func (c Client) query(ctx context.Context, query string, at time.Time) (model.Value, error) {
	result, _, err := c.API.Query(ctx, query, at)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", query, err)
	}
	return result, nil
}

func promDuration(d time.Duration) string {
	return fmt.Sprintf("%dms", d.Milliseconds())
}

func ratio(part, whole float64) float64 {
	if whole <= 0 {
		return 0
	}
	return part / whole
}
