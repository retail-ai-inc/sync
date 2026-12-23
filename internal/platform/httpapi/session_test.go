package httpapi

import (
	"github.com/retail-ai-inc/sync/internal/identity/app"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPasswordChangeAndLogoutInvalidateHTTPAuthorization(t *testing.T) {
	db := useTempDB(t)
	t.Setenv("SYNC_PASSWORD_ITERATIONS", "1")
	insertUser(t, db, "alice", "secret", "Alice", "admin")
	_, _, token, err := app.Login("alice", "secret")
	if err != nil {
		t.Fatal(err)
	}
	router := NewRouter()
	call := func(method, path, body, token string) int {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := call("PUT", "/updatePassword", `{"oldPassword":"secret","newPassword":"changed"}`, token); code != 200 {
		t.Fatalf("password change status %d", code)
	}
	if code := call("GET", "/currentUser", "", token); code != 401 {
		t.Fatalf("old session status %d", code)
	}
	_, _, token, err = app.Login("alice", "changed")
	if err != nil {
		t.Fatal(err)
	}
	if code := call("GET", "/currentUser", "", token); code != 200 {
		t.Fatalf("fresh session status %d", code)
	}
	if code := call("POST", "/logout", "", token); code != 200 {
		t.Fatalf("logout status %d", code)
	}
	if code := call("GET", "/currentUser", "", token); code != 401 {
		t.Fatalf("logged-out session status %d", code)
	}
}
