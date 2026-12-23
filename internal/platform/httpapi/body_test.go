package httpapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPublicEndpointsRejectOversizedBodies(t *testing.T) {
	for _, endpoint := range []string{"/login", "/login/google/callback"} {
		for _, length := range []int64{MaxRequestBytes + 1, -1} {
			req := httptest.NewRequest("POST", endpoint, strings.NewReader(strings.Repeat("x", MaxRequestBytes+1)))
			req.ContentLength = length
			rec := httptest.NewRecorder()
			NewRouter().ServeHTTP(rec, req)
			if rec.Code != http.StatusRequestEntityTooLarge {
				t.Errorf("%s length %d: status %d", endpoint, length, rec.Code)
			}
		}
	}
}

func TestRequestBodyLimitPreservesAcceptedBodies(t *testing.T) {
	for _, size := range []int{0, 128, MaxRequestBytes} {
		body := strings.Repeat("x", size)
		called := false
		handler := limitRequestBody(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			actual, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			if string(actual) != body {
				t.Fatal("body changed")
			}
		}))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest("POST", "/", strings.NewReader(body)))
		if !called {
			t.Fatal("allowed request rejected")
		}
	}
}
