// Package testprom has a fake Prometheus for tests.
package testprom

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"

	"github.com/prometheus/common/model"
)

func NewServer(answer func(ctx context.Context, query string) (model.Vector, error)) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		result, err := answer(request.Context(), request.FormValue("query"))
		if err != nil {
			http.Error(response, err.Error(), http.StatusInternalServerError)
			return
		}
		response.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(response).Encode(map[string]any{
			"status": "success", "data": map[string]any{"resultType": "vector", "result": result},
		})
	}))
}

func Number(value float64) model.Vector {
	return model.Vector{{Metric: model.Metric{}, Value: model.SampleValue(value), Timestamp: model.Now()}}
}
