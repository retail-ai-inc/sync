//go:build integration

package directionlock

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/test/harness"
)

// The claim is what stops both ends being written at once, so the stores that
// hold it are exercised against the real servers rather than a fake: what is
// being checked is that a claim written on one connection is read back by
// another, which is the whole mechanism.

func mongoStore(t *testing.T) *MongoStore {
	t.Helper()
	host, port := harness.SplitHostPort(t, harness.MongoTarget)
	uri := "mongodb://" + host + ":" + port + "/?directConnection=true"

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect to mongo: %v", err)
	}
	database := harness.UniqueName("dirlock")
	t.Cleanup(func() {
		_ = client.Database(database).Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	return &MongoStore{Database: client.Database(database), Address: harness.MongoTarget}
}

func redisStore(t *testing.T) *RedisStore {
	t.Helper()
	client := goredis.NewClient(&goredis.Options{Addr: harness.RedisTarget})
	t.Cleanup(func() {
		_ = client.Del(context.Background(), RedisKey).Err()
		_ = client.Close()
	})
	return &RedisStore{Client: client, Address: harness.RedisTarget}
}

func mysqlStore(t *testing.T) *SQLStore {
	t.Helper()
	host, port := harness.SplitHostPort(t, harness.MySQLSource)
	db, err := sql.Open("mysql", dsn.BuildDSNByType("mysql", map[string]string{
		"user": "root", "password": "root", "host": host, "port": port}))
	if err != nil {
		t.Fatal(err)
	}
	schema := harness.UniqueName("claims")
	if _, err := db.Exec("CREATE DATABASE " + schema); err != nil {
		t.Fatalf("create the schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec("DROP DATABASE " + schema)
		_ = db.Close()
	})
	return &SQLStore{DB: db, Schema: schema, Address: harness.MySQLSource}
}

func postgresStore(t *testing.T) *SQLStore {
	t.Helper()
	host, port := harness.SplitHostPort(t, harness.PostgresTarget)
	db, err := sql.Open("postgres", fmt.Sprintf(
		"host=%s port=%s user=root password=root dbname=target_db sslmode=disable", host, port))
	if err != nil {
		t.Fatal(err)
	}
	schema := harness.UniqueName("claims")
	if _, err := db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatalf("create the schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec("DROP SCHEMA " + schema + " CASCADE")
		_ = db.Close()
	})
	return &SQLStore{DB: db, Schema: schema, Address: harness.PostgresTarget, NumberedPlaceholders: true}
}

// stores is every backend the claim has to behave the same way on. Each test
// below runs against all of them.
var stores = map[string]func(*testing.T) Store{
	"mongo":      func(t *testing.T) Store { return mongoStore(t) },
	"redis":      func(t *testing.T) Store { return redisStore(t) },
	"mysql":      func(t *testing.T) Store { return mysqlStore(t) },
	"postgresql": func(t *testing.T) Store { return postgresStore(t) },
}

func TestEveryStoreHoldsAClaimTheSameWay(t *testing.T) {
	for name, build := range stores {
		t.Run(name, func(t *testing.T) {
			s := build(t)
			ctx := context.Background()

			if s.Endpoint() == "" {
				t.Error("the store does not say which endpoint it speaks for")
			}
			claims, err := s.Claims(ctx)
			if err != nil {
				t.Fatalf("Claims on an empty store: %v", err)
			}
			if len(claims) != 0 {
				t.Fatalf("an empty store held %d claims", len(claims))
			}

			at := time.Now().UTC().Truncate(time.Second)
			mine := Claim{TaskID: 41, Role: RoleTarget, Peer: "tokyo:3306",
				Owner: "host-a", UpdatedAt: at}
			if err := s.Put(ctx, mine); err != nil {
				t.Fatalf("Put: %v", err)
			}

			claims, err = s.Claims(ctx)
			if err != nil {
				t.Fatalf("Claims: %v", err)
			}
			if len(claims) != 1 {
				t.Fatalf("read back %d claims, want 1", len(claims))
			}
			got := claims[0]
			if got.TaskID != 41 || got.Role != RoleTarget ||
				got.Peer != "tokyo:3306" || got.Owner != "host-a" {
				t.Errorf("the claim read back as %+v", got)
			}
			// The time is what tells a stale claim from a live one, so it has to
			// survive the round trip rather than come back zero.
			if !got.UpdatedAt.Equal(at) {
				t.Errorf("the claim's time read back as %v, want %v", got.UpdatedAt, at)
			}

			// The holder refreshing its own claim replaces rather than adds: two
			// claims for one task is two answers to which end may be written.
			// Another owner is refused, which is TestOnlyOneOfTwoStartersTakesTheClaim.
			mine.Peer = "tokyo:3307"
			mine.UpdatedAt = time.Now().UTC().Truncate(time.Second)
			if err := s.Put(ctx, mine); err != nil {
				t.Fatalf("the holder could not refresh its own claim: %v", err)
			}
			claims, _ = s.Claims(ctx)
			if len(claims) != 1 {
				t.Fatalf("refreshing left %d claims", len(claims))
			}
			if claims[0].Peer != "tokyo:3307" {
				t.Errorf("the refresh did not replace the first: %+v", claims[0])
			}

			// Another task's claim shares the store and must not be disturbed. A
			// different task is not a competing claim, whoever owns it.
			if err := s.Put(ctx, Claim{TaskID: 42, Role: RoleSource,
				Peer: "osaka:3306", Owner: "host-c", UpdatedAt: at}); err != nil {
				t.Fatalf("Put another task: %v", err)
			}
			if err := s.Remove(ctx, 41); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			claims, err = s.Claims(ctx)
			if err != nil {
				t.Fatalf("Claims after a removal: %v", err)
			}
			if len(claims) != 1 || claims[0].TaskID != 42 {
				t.Errorf("after removing task 41 the store holds %+v", claims)
			}

			// Removing what is not there is not a failure: a task deleted twice
			// must not report one.
			if err := s.Remove(ctx, 999); err != nil {
				t.Errorf("removing a claim that is not there reported %v", err)
			}
		})
	}
}

// Two processes starting together both read no claim. Whichever writes second
// used to overwrite the first, leaving two writers on one target -- the single
// thing this lock exists to prevent.
func TestOnlyOneOfTwoStartersTakesTheClaim(t *testing.T) {
	for name, build := range stores {
		t.Run(name, func(t *testing.T) {
			s := build(t)
			ctx := context.Background()
			at := time.Now().UTC().Truncate(time.Second)

			first := Claim{TaskID: 41, Role: RoleTarget, Peer: "tokyo:3306",
				Owner: "host-a", UpdatedAt: at}
			if err := s.Put(ctx, first); err != nil {
				t.Fatalf("the first claim was refused: %v", err)
			}

			second := first
			second.Owner = "host-b"
			err := s.Put(ctx, second)
			if err == nil {
				t.Fatal("a second process took a claim another one holds")
			}
			if !errors.Is(err, ErrClaimHeld) {
				t.Fatalf("the refusal is not ErrClaimHeld, so the caller cannot tell "+
					"it apart from a failure to write: %v", err)
			}

			claims, err := s.Claims(ctx)
			if err != nil {
				t.Fatalf("Claims: %v", err)
			}
			if len(claims) != 1 {
				t.Fatalf("the store holds %d claims for one task", len(claims))
			}
			if claims[0].Owner != "host-a" {
				t.Errorf("the claim now reads %q, so the second write went through",
					claims[0].Owner)
			}
		})
	}
}

// The holder refreshing its own claim is not a competing claim.
func TestTheHolderKeepsRefreshingItsOwnClaim(t *testing.T) {
	for name, build := range stores {
		t.Run(name, func(t *testing.T) {
			s := build(t)
			ctx := context.Background()

			mine := Claim{TaskID: 41, Role: RoleTarget, Peer: "tokyo:3306",
				Owner: "host-a", UpdatedAt: time.Now().UTC()}
			for i := 0; i < 3; i++ {
				mine.UpdatedAt = time.Now().UTC()
				if err := s.Put(ctx, mine); err != nil {
					t.Fatalf("refresh %d was refused: %v", i, err)
				}
			}
		})
	}
}

// A run may end after another of its process has taken its task over, and what
// it gives up then is its own claim and not the other's.
func TestAReplacedRunCannotTouchTheClaimOfTheNext(t *testing.T) {
	for name, build := range stores {
		t.Run(name, func(t *testing.T) {
			s := build(t)
			ctx := context.Background()
			claim := func(run, replaces string) Claim {
				return Claim{TaskID: 41, Role: RoleTarget, Peer: "tokyo:3306", UpdatedAt: time.Now().UTC(),
					Owner: "host-a/" + run, Replaces: replaces}
			}
			if err := s.Put(ctx, claim("first", "")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := s.Put(ctx, claim("next", "host-a/first")); err != nil {
				t.Fatalf("the task could not be taken over: %v", err)
			}

			for what, late := range map[string]Claim{
				"a refresh by the replaced run":                    claim("first", ""),
				"one that starts and read the claim before it was": claim("third", "host-a/first"),
			} {
				if err := s.Put(ctx, late); !errors.Is(err, ErrClaimHeld) {
					t.Errorf("%s got %v, want ErrClaimHeld", what, err)
				}
			}
			if err := s.Release(ctx, 41, "host-a/first"); err != nil {
				t.Errorf("Release: %v", err)
			}
			if claims, err := s.Claims(ctx); err != nil || len(claims) != 1 || claims[0].Owner != "host-a/next" {
				t.Fatalf("the store holds %+v (%v), want the claim of the run that took over", claims, err)
			}

			// Its own claim a run refreshes, and gives up.
			if err := s.Put(ctx, claim("next", "")); err != nil {
				t.Errorf("the run that took over could not refresh its claim: %v", err)
			}
			for range 2 { // the second time there is none, which is no failure
				if err := s.Release(ctx, 41, "host-a/next"); err != nil {
					t.Errorf("Release: %v", err)
				}
				if claims, _ := s.Claims(ctx); len(claims) != 0 {
					t.Errorf("after its release the store holds %+v", claims)
				}
			}
		})
	}
}

// A claim nobody has refreshed for long enough is abandoned, and the next
// process may take it -- otherwise a crashed syncer would block its own task
// for ever.
func TestAnAbandonedClaimCanBeTakenOver(t *testing.T) {
	for name, build := range stores {
		for _, unreadable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, with a time that cannot be read: %v", name, unreadable), func(t *testing.T) {
				s := build(t)
				ctx := context.Background()

				abandoned := Claim{TaskID: 41, Role: RoleTarget, Peer: "tokyo:3306",
					Owner: "gone", UpdatedAt: time.Now().UTC().Add(-10 * ConcurrentAfter)}
				if err := s.Put(ctx, abandoned); err != nil {
					t.Fatalf("Put: %v", err)
				}
				if unreadable {
					spoil(t, s)
				}

				taking := abandoned
				taking.Owner = "host-b"
				taking.UpdatedAt = time.Now().UTC()
				if err := s.Put(ctx, taking); err != nil {
					t.Fatalf("an abandoned claim was not taken over: %v", err)
				}

				claims, _ := s.Claims(ctx)
				if len(claims) != 1 || claims[0].Owner != "host-b" {
					t.Errorf("after the takeover the store holds %+v", claims)
				}
			})
		}
	}
}

// spoil gives the claims of task 41 a time that cannot be read, and that comes
// after any other as a text.
func spoil(t *testing.T, s Store) {
	t.Helper()

	const at = "9999-99-99T99:99:99Z"
	ctx := context.Background()
	var err error
	switch s := s.(type) {
	case *SQLStore:
		_, err = s.DB.ExecContext(ctx, "UPDATE "+s.qualified()+" SET updated_at = '"+at+"'")
	case *MongoStore:
		_, err = s.Database.Collection(tableName).UpdateByID(ctx, 41,
			bson.M{"$set": bson.M{"updated_at": at, "updated_unix": at}})
	case *RedisStore:
		err = s.Client.HSet(ctx, RedisKey, "41", `{"task_id":41,"owner":"gone","updated_at":"`+at+`"}`,
			"41:at", at).Err()
	}
	if err != nil {
		t.Fatalf("spoil the claim: %v", err)
	}
}

// Clearing a claim that is not there locks the gap it would be in, and tasks
// starting together then wait for each other's gap. MySQL ends that by failing
// one of them, which used to stop the task until the supervisor restarted it.
func TestTasksStartingTogetherOnMySQLAllTakeTheirClaims(t *testing.T) {
	const tasks, rounds = 8, 10
	store := mysqlStore(t)
	for round := 0; round < rounds; round++ {
		start, failures := make(chan struct{}), make(chan error, tasks)
		for i := 1; i <= tasks; i++ {
			go func() {
				<-start
				failures <- store.Put(context.Background(), Claim{TaskID: round*tasks + i,
					Role: RoleSource, Peer: "p", Owner: "o", UpdatedAt: time.Now()})
			}()
		}
		close(start)
		for i := 0; i < tasks; i++ {
			if err := <-failures; err != nil {
				t.Errorf("round %d: %v", round, err)
			}
		}
	}
	claims, err := store.Claims(context.Background())
	if err != nil || len(claims) != tasks*rounds {
		t.Errorf("%d claims were recorded (%v), want %d", len(claims), err, tasks*rounds)
	}
}
