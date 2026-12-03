package restapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/prom"
	st "github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/settings"
	"github.com/gin-gonic/gin"
	"github.com/goccy/go-json"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func metricCodeCount(t *testing.T, method, path, code string) float64 {
	t.Helper()
	var metric dto.Metric
	if err := prom.RestapiCodes.WithLabelValues(method, path, code).Write(&metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetCounter().GetValue()
}

func metricLatencyCount(t *testing.T, method, path string) uint64 {
	t.Helper()
	var metric dto.Metric
	observer := prom.RestapiTimes.WithLabelValues(method, path)
	if err := observer.(prometheus.Metric).Write(&metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetHistogram().GetSampleCount()
}

func TestMetricHandlerRecordsResponseStatus(t *testing.T) {
	originalOK, originalErr := st.ChLogRestapiOk, st.ChLogRestapiErr
	t.Cleanup(func() {
		st.ChLogRestapiOk, st.ChLogRestapiErr = originalOK, originalErr
	})

	for _, tc := range []struct {
		name    string
		status  int
		method  string
		body    string
		handler gin.HandlerFunc
	}{
		{"implicit-ok", 200, http.MethodGet, "", func(c *gin.Context) {}},
		{"partial-content", 206, http.MethodGet, "chunk", func(c *gin.Context) {
			c.Data(http.StatusPartialContent, "application/octet-stream", []byte("chunk"))
		}},
		{"redirect", 302, http.MethodGet, "", func(c *gin.Context) { c.Status(http.StatusFound) }},
		{"bad-request", 400, http.MethodPost, `{"error":"invalid"}`, func(c *gin.Context) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid"})
		}},
		{"head-not-found", 404, http.MethodHead, "", func(c *gin.Context) { c.Status(http.StatusNotFound) }},
		{"unprocessable", 422, http.MethodPost, "invalid", func(c *gin.Context) {
			c.String(http.StatusUnprocessableEntity, "invalid")
		}},
		{"server-error", 500, http.MethodGet, "failed", func(c *gin.Context) {
			c.String(http.StatusInternalServerError, "failed")
		}},
		{"committed-status", 201, http.MethodPost, "created", func(c *gin.Context) {
			c.String(http.StatusCreated, "created")
			c.Status(http.StatusInternalServerError)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st.ChLogRestapiOk = make(chan []byte, 2)
			st.ChLogRestapiErr = make(chan []byte, 2)
			path := "/metric-regression/" + tc.name
			router := gin.New()
			router.Handle(tc.method, path, MetricHandler(path, func(c *gin.Context) {
				c.Header("X-Test-Handler", tc.name)
				tc.handler(c)
			}))

			code := strconv.Itoa(tc.status)
			before200 := metricCodeCount(t, tc.method, path, "200")
			beforeActual := metricCodeCount(t, tc.method, path, code)
			beforeLatency := metricLatencyCount(t, tc.method, path)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(tc.method, path, nil))
			delta200 := metricCodeCount(t, tc.method, path, "200") - before200
			deltaActual := metricCodeCount(t, tc.method, path, code) - beforeActual
			deltaLatency := metricLatencyCount(t, tc.method, path) - beforeLatency

			var raw []byte
			var channel string
			select {
			case raw = <-st.ChLogRestapiOk:
				channel = "ok"
			case raw = <-st.ChLogRestapiErr:
				channel = "err"
			default:
				t.Fatal("missing access log")
			}
			if len(st.ChLogRestapiOk)+len(st.ChLogRestapiErr) != 0 {
				t.Fatal("duplicate access log")
			}
			var line RestapiLogLine
			if err := json.Unmarshal(raw, &line); err != nil {
				t.Fatal(err)
			}
			t.Logf("HTTP=%d counter_200_delta=%g counter_actual_delta=%g histogram_delta=%d log_channel=%s log_status=%d",
				response.Code, delta200, deltaActual, deltaLatency, channel, line.Status)

			if response.Code != tc.status || response.Body.String() != tc.body ||
				response.Header().Get("X-Test-Handler") != tc.name {
				t.Errorf("HTTP response: got %d %q with headers %v, want %d %q and test header %q",
					response.Code, response.Body.String(), response.Header(), tc.status, tc.body, tc.name)
			}
			want200Delta := 0.0
			if tc.status == http.StatusOK {
				want200Delta = 1
			}
			if delta200 != want200Delta || deltaActual != 1 || deltaLatency != 1 {
				t.Errorf("want counter_200_delta=%g, counter_actual_delta=1 and histogram_delta=1", want200Delta)
			}
			wantChannel := "ok"
			if tc.status >= http.StatusBadRequest {
				wantChannel = "err"
			}
			if channel != wantChannel || line.Status != tc.status || line.Method != tc.method ||
				line.Route != path || line.Path != path || len(line.ResponseBody) != 0 {
				t.Errorf("access log: got %s %s, want %s %s %s %s with no captured body",
					channel, raw, wantChannel, fmt.Sprint(tc.status), tc.method, path)
			}
		})
	}
}
