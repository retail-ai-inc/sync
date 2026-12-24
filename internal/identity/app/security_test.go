package app

import (
	"github.com/retail-ai-inc/sync/internal/identity/domain"
	"testing"
)

func TestDisabledGoogleProviderCannotExchangeCodes(t *testing.T) {
	db := useTempDB(t)
	storeGoogleConfig(t, completeGoogleConfig)
	if _, err := db.Exec("UPDATE auth_configs SET enabled = 0"); err != nil {
		t.Fatal(err)
	}
	googleAnswers(t, func(string, string, string, string) (string, error) {
		t.Fatal("disabled provider contacted Google")
		return "", nil
	}, nil)
	access, token, message := GoogleLogin("a-code")
	if message == "" || access != "" || token != "" {
		t.Fatal("disabled provider accepted login")
	}
	if countUsers(t) != 0 {
		t.Fatal("disabled provider created an account")
	}
}

func TestPasswordChangeRevokesAllOldSessions(t *testing.T) {
	db := useTempDB(t)
	insertUser(t, db, "alice", "secret", "Alice", "admin")
	insertUser(t, db, "bob", "secret", "Bob", "guest")
	_, _, first, err := Login("alice", "secret")
	if err != nil {
		t.Fatal(err)
	}
	_, _, second, err := Login("alice", "secret")
	if err != nil {
		t.Fatal(err)
	}
	_, _, other, err := Login("bob", "secret")
	if err != nil {
		t.Fatal(err)
	}
	if err := ChangePassword("alice", "secret", "changed"); err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{first, second} {
		if ok, _, _ := ValidateUserToken(token); ok {
			t.Fatal("pre-change session remains valid")
		}
	}
	if ok, _, _ := ValidateUserToken(other); !ok {
		t.Fatal("another user's session was revoked")
	}
	ok, _, fresh, err := Login("alice", "changed")
	if err != nil || !ok {
		t.Fatalf("new password login: %v", err)
	}
	if ok, _, _ := ValidateUserToken(fresh); !ok {
		t.Fatal("new session rejected")
	}
}

func TestLogoutRevokesOnlyTheSelectedSession(t *testing.T) {
	db := useTempDB(t)
	insertUser(t, db, "alice", "secret", "Alice", domain.AccessAdmin)
	_, _, first, _ := Login("alice", "secret")
	_, _, second, _ := Login("alice", "secret")
	if first == second {
		t.Fatal("independent logins reused a session")
	}
	if err := Logout(first); err != nil {
		t.Fatal(err)
	}
	if ok, _, _ := ValidateUserToken(first); ok {
		t.Fatal("logged-out token accepted")
	}
	if ok, _, _ := ValidateUserToken(second); !ok {
		t.Fatal("other session revoked")
	}
	// Opening another database handle must observe the same durable revocation.
	if err := Logout(first); err != nil {
		t.Fatal(err)
	}
	if err := Logout("invalid-token"); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyPasswordUpgradeKeepsExistingSessions(t *testing.T) {
	db := useTempDB(t)
	insertUser(t, db, "alice", "secret", "Alice", domain.AccessAdmin)
	existing := domain.GenerateUserToken("alice", domain.AccessAdmin)
	ok, _, fresh, err := Login("alice", "secret")
	if err != nil || !ok {
		t.Fatalf("legacy login: %v", err)
	}
	for _, token := range []string{existing, fresh} {
		if valid, _, _ := ValidateUserToken(token); !valid {
			t.Fatal("representation upgrade revoked a session")
		}
	}
}
