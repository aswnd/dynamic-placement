package relocationpolicy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"prototype/internal/activationtypes"
)

type Forecast struct {
	Scenario   string           `json:"scenario"`
	IssueIndex int64            `json:"issue_index"`
	Samples    []ForecastSample `json:"samples"`
}

type ForecastSample struct {
	OffsetSeconds float64            `json:"offset_seconds"`
	Rates         map[string]float64 `json:"rates"`
}

type Forecaster interface {
	Forecast(context.Context, activationtypes.Key, time.Duration, time.Duration) (Forecast, error)
}

type HTTPForecaster struct {
	baseURL string
	client  *http.Client
}

func NewHTTPForecaster(baseURL string) *HTTPForecaster {
	return &HTTPForecaster{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: 3 * time.Second},
	}
}

func (f *HTTPForecaster) Forecast(
	ctx context.Context,
	key activationtypes.Key,
	horizon time.Duration,
	step time.Duration,
) (Forecast, error) {
	endpoint, err := url.Parse(f.baseURL + "/v1/forecast")
	if err != nil {
		return Forecast{}, fmt.Errorf("build forecast URL: %w", err)
	}
	query := endpoint.Query()
	query.Set("object_kind", key.Kind)
	query.Set("object_id", strconv.FormatUint(key.ID, 10))
	query.Set("horizon_seconds", strconv.FormatFloat(horizon.Seconds(), 'f', -1, 64))
	query.Set("step_seconds", strconv.FormatFloat(step.Seconds(), 'f', -1, 64))
	endpoint.RawQuery = query.Encode()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return Forecast{}, fmt.Errorf("create forecast request: %w", err)
	}
	response, err := f.client.Do(request)
	if err != nil {
		return Forecast{}, fmt.Errorf("get forecast: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return Forecast{}, fmt.Errorf("get forecast: service returned %s", response.Status)
	}
	var forecast Forecast
	if err := json.NewDecoder(response.Body).Decode(&forecast); err != nil {
		return Forecast{}, fmt.Errorf("decode forecast: %w", err)
	}
	if len(forecast.Samples) == 0 {
		return Forecast{}, fmt.Errorf("decode forecast: response has no samples")
	}
	return forecast, nil
}
