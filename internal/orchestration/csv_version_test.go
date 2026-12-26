package orchestration

import (
	"testing"
)

func TestCSVVersionGatewayFailures(t *testing.T) {
	for _, status := range []int{400, 409, 422} {
		r := CSVVersionResponse(GatewayResponse{Status: status, Body: []byte(`{"status":"REJECTED","code":"CSV_KEY_CHANGE","instruction":"private"}`)})
		if len(r.Body) > 0 || r.Problem == nil || r.Problem.Code != "CSV_KEY_CHANGE" || ExchangeTransient(r.Status, nil) {
			t.Fatal(status, r)
		}
	}
	for _, status := range []int{429, 500, 501, 502, 503, 504, 599} {
		r := CSVVersionResponse(GatewayResponse{Status: status, RetryAfter: "3600", Body: []byte(`{"status":"REJECTED","code":"CSV_BASE_CHANGED"}`)})
		if r.Problem == nil || len(r.Body) > 0 || r.Problem.Code == "CSV_BASE_CHANGED" || r.RetryAfter != "3600" {
			t.Fatal(status, r)
		}
	}
}
