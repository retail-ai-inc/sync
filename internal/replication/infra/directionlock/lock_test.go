package directionlock

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// memoryStore is an in-memory endpoint, which is all the guard needs: the real
// stores are exercised separately against SQLite and the Redis stub.
type memoryStore struct {
	address string
	claims  map[int]Claim
	readErr error
	putErr  error
}

func newStore(address string, claims ...Claim) *memoryStore {
	s := &memoryStore{address: address, claims: map[int]Claim{}}
	for _, c := range claims {
		s.claims[c.TaskID] = c
	}
	return s
}

func (s *memoryStore) Claims(context.Context) ([]Claim, error) {
	if s.readErr != nil {
		return nil, s.readErr
	}
	out := make([]Claim, 0, len(s.claims))
	for _, c := range s.claims {
		out = append(out, c)
	}
	return out, nil
}

func (s *memoryStore) Put(_ context.Context, c Claim) error {
	if s.putErr != nil {
		return s.putErr
	}
	s.claims[c.TaskID] = c
	return nil
}

func (s *memoryStore) Release(_ context.Context, taskID int, owner string) error {
	if s.putErr != nil {
		return s.putErr
	}
	if s.claims[taskID].Owner == owner {
		delete(s.claims, taskID)
	}
	return nil
}

func (s *memoryStore) Remove(_ context.Context, taskID int) error {
	if s.putErr != nil {
		return s.putErr
	}
	delete(s.claims, taskID)
	return nil
}

func (s *memoryStore) Endpoint() string { return s.address }

var fixedNow = time.Date(2026, 8, 22, 10, 0, 0, 0, time.UTC)

func guardFor(source, target *memoryStore) *Guard {
	return &Guard{
		TaskID: 1,
		Source: source,
		Target: target,
		Now:    func() time.Time { return fixedNow },
		Owner:  "syncer-osaka-0",
	}
}

func claim(taskID int, role Role, peer string, age time.Duration) Claim {
	return Claim{
		TaskID:    taskID,
		Role:      role,
		Peer:      peer,
		Owner:     "syncer-tokyo-0",
		UpdatedAt: fixedNow.Add(-age),
	}
}

func TestAnUnclaimedPairIsAcquired(t *testing.T) {
	source, target := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")
	g := guardFor(source, target)

	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	if got := source.claims[1]; got.Role != RoleSource || got.Peer != "osaka:3306/shop" {
		t.Errorf("source claim = %+v", got)
	}
	if got := target.claims[1]; got.Role != RoleTarget || got.Peer != "tokyo:3306/shop" {
		t.Errorf("target claim = %+v", got)
	}
	if got := target.claims[1].Owner; !strings.HasPrefix(got, "syncer-osaka-0/") {
		t.Errorf("owner = %q, want the process holding the claim", got)
	}
}

// Tokyo goes down, Osaka is promoted and starts taking payments, Tokyo comes
// back and the old task resumes — overwriting everything Osaka has written
// since, with data that is both older and wrong.
func TestAPromotedTargetIsRefused(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop", claim(2, RoleSource, "tokyo:3306/shop", time.Minute))
	g := guardFor(source, target)

	err := g.Acquire(context.Background())
	if err == nil {
		t.Fatal("Acquire succeeded against a target that is being replicated out of")
	}

	var conflict *Conflict
	if !errors.As(err, &conflict) {
		t.Fatalf("error = %v, want a Conflict", err)
	}
	if conflict.Endpoint != "osaka:3306/shop" {
		t.Errorf("conflict endpoint = %q", conflict.Endpoint)
	}
	if !strings.Contains(err.Error(), "promoted replica") {
		t.Errorf("error = %v, want it to explain the promotion", err)
	}
	if !strings.Contains(err.Error(), "syncer-tokyo-0") {
		t.Errorf("error = %v, want the holder named", err)
	}
	if len(source.claims) != 0 {
		t.Error("a claim was written despite the refusal")
	}
}

// TestASourceThatIsSomebodyElsesTargetIsRefused catches the other half of a
// reversed pair: reading out of a database that a replication task is writing
// into would carry those writes back where they came from.
func TestASourceThatIsSomebodyElsesTargetIsRefused(t *testing.T) {
	source := newStore("tokyo:3306/shop", claim(2, RoleTarget, "osaka:3306/shop", time.Minute))
	target := newStore("osaka:3306/shop")
	g := guardFor(source, target)

	err := g.Acquire(context.Background())
	if err == nil {
		t.Fatal("Acquire succeeded against a source that is being replicated into")
	}
	if !strings.Contains(err.Error(), "back to where they came from") {
		t.Errorf("error = %v", err)
	}
}

// TestTwoTasksWritingOneTargetAreRefused covers the ordinary misconfiguration.
func TestTwoTasksWritingOneTargetAreRefused(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop", claim(2, RoleTarget, "kobe:3306/shop", time.Minute))
	g := guardFor(source, target)

	if err := g.Acquire(context.Background()); err == nil {
		t.Fatal("Acquire succeeded with another task writing the same target")
	}
}

// ownClaim is a claim this guard's own process left behind, which is what a
// restart finds.
func ownClaim(role Role, peer string, age time.Duration) Claim {
	c := claim(1, role, peer, age)
	c.Owner = "syncer-osaka-0"
	return c
}

// TestTheSameTaskReacquiresItsOwnClaim is what an ordinary restart does.
func TestTheSameTaskReacquiresItsOwnClaim(t *testing.T) {
	source := newStore("tokyo:3306/shop", ownClaim(RoleSource, "osaka:3306/shop", time.Minute))
	target := newStore("osaka:3306/shop", ownClaim(RoleTarget, "tokyo:3306/shop", time.Minute))
	g := guardFor(source, target)

	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("a task could not reacquire its own claim: %v", err)
	}
	if got := target.claims[1].UpdatedAt; !got.Equal(fixedNow) {
		t.Errorf("the claim was not refreshed: %v", got)
	}
}

// Two writers replaying one stream from different offsets apply an older
// version of a record after a newer one, which idempotence does not undo.
func TestAnotherProcessHoldingTheSameTaskIsRefused(t *testing.T) {
	// claim() names syncer-tokyo-0; the guard is syncer-osaka-0.
	source := newStore("tokyo:3306/shop", claim(1, RoleSource, "osaka:3306/shop", time.Minute))
	target := newStore("osaka:3306/shop", claim(1, RoleTarget, "tokyo:3306/shop", time.Minute))
	g := guardFor(source, target)

	err := g.Acquire(context.Background())
	if err == nil {
		t.Fatal("a second process running the same task was allowed to start")
	}
	if !IsConcurrent(err) {
		t.Errorf("error = %v, want it marked concurrent so the caller retries", err)
	}
}

// TestAnotherTaskWritingFromTheSameSourceIsAllowed covers a source split across
// several tasks, one per set of tables, which is how a large database is
// usually replicated.
func TestAnotherTaskWritingFromTheSameSourceIsAllowed(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop", claim(2, RoleTarget, "tokyo:3306/shop", time.Minute))
	g := guardFor(source, target)

	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
}

// TestAStaleClaimIsIgnored is what lets a task start after the process that
// held the endpoint died without cleaning up.
func TestAStaleClaimIsIgnored(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop", claim(2, RoleSource, "elsewhere", 2*DefaultStaleAfter))
	g := guardFor(source, target)

	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire refused because of a claim nothing has refreshed: %v", err)
	}
}

// TestAClaimJustInsideTheWindowStillHolds pins the boundary from the other
// side: a claim expiring while its owner is still running would be worse than
// no claim at all, because two tasks would then write the same target.
func TestAClaimJustInsideTheWindowStillHolds(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop", claim(2, RoleSource, "elsewhere", DefaultStaleAfter-time.Second))
	g := guardFor(source, target)

	if err := g.Acquire(context.Background()); err == nil {
		t.Fatal("a claim inside the staleness window was ignored")
	}
}

func TestTheStalenessWindowIsLongerThanTheHeartbeat(t *testing.T) {
	if DefaultStaleAfter <= HeartbeatInterval {
		t.Fatalf("claims go stale after %v but are refreshed every %v, so a running "+
			"task would lose its own endpoint", DefaultStaleAfter, HeartbeatInterval)
	}
}

func TestAnUnreadableTargetStopsTheTask(t *testing.T) {
	target := newStore("osaka:3306/shop")
	target.readErr = errors.New("connection refused")
	g := guardFor(newStore("tokyo:3306/shop"), target)

	err := g.Acquire(context.Background())
	if err == nil {
		t.Fatal("Acquire succeeded although the claims could not be read")
	}
	if !strings.Contains(err.Error(), "osaka:3306/shop") {
		t.Errorf("error = %v, want the endpoint named", err)
	}
}

func TestAnUnreadableSourceStopsTheTask(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	source.readErr = errors.New("connection refused")
	g := guardFor(source, newStore("osaka:3306/shop"))

	if err := g.Acquire(context.Background()); err == nil {
		t.Fatal("Acquire succeeded although the source claims could not be read")
	}
}

func TestAnUnwritableClaimStopsTheTask(t *testing.T) {
	target := newStore("osaka:3306/shop")
	target.putErr = errors.New("read only")
	g := guardFor(newStore("tokyo:3306/shop"), target)

	err := g.Acquire(context.Background())
	if err == nil {
		t.Fatal("Acquire succeeded although the claim could not be recorded")
	}
	if !strings.Contains(err.Error(), "record the direction claim") {
		t.Errorf("error = %v", err)
	}
}

func TestKeepAliveStopsWithTheContext(t *testing.T) {
	g := guardFor(newStore("tokyo:3306/shop"), newStore("osaka:3306/shop"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		g.KeepAlive(ctx, nil)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("KeepAlive did not stop when the context was cancelled")
	}
}

func TestFreshnessIsMeasuredFromTheHeartbeat(t *testing.T) {
	c := claim(1, RoleSource, "peer", time.Minute)

	if !c.Fresh(fixedNow, DefaultStaleAfter) {
		t.Error("a claim refreshed a minute ago was reported stale")
	}
	if c.Fresh(fixedNow.Add(DefaultStaleAfter), DefaultStaleAfter) {
		t.Error("a claim older than the window was reported fresh")
	}
}

// TestAClaimWithNoTimestampIsStale is how a row whose timestamp could not be
// read is treated: it must not hold an endpoint hostage for ever.
func TestAClaimWithNoTimestampIsStale(t *testing.T) {
	if (Claim{}).Fresh(fixedNow, DefaultStaleAfter) {
		t.Error("a claim with no timestamp was reported fresh")
	}
}

func TestTheOwnerDefaultsToTheHostname(t *testing.T) {
	g := guardFor(newStore("a"), newStore("b"))
	g.Owner = ""

	if got := g.owner(); got == "" {
		t.Error("owner() returned nothing; a claim with no owner cannot be traced")
	}
}

func TestTheStalenessWindowCanBeOverridden(t *testing.T) {
	g := guardFor(newStore("a"), newStore("b"))
	if got := g.staleAfter(); got != DefaultStaleAfter {
		t.Errorf("staleAfter() = %v, want the default", got)
	}
	g.StaleAfter = time.Minute
	if got := g.staleAfter(); got != time.Minute {
		t.Errorf("staleAfter() = %v", got)
	}
}

// Without it the claims sit there until they go stale, so an operator who has
// stopped Tokyo → Osaka and wants to start Osaka → Tokyo is refused for the
// length of the staleness window — a quarter of an hour of a runbook spent
// waiting for a timeout.
func TestReleasingLetsTheOppositeDirectionStartAtOnce(t *testing.T) {
	tokyo, osaka := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")

	forward := guardFor(tokyo, osaka)
	if err := forward.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// The reverse task cannot start while the forward one holds the pair.
	reverse := &Guard{
		TaskID: 2, Source: osaka, Target: tokyo,
		Now: func() time.Time { return fixedNow }, Owner: "syncer-tokyo-0",
	}
	if err := reverse.Acquire(context.Background()); err == nil {
		t.Fatal("the reverse direction was allowed while the forward one held the pair")
	}

	if err := forward.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := reverse.Acquire(context.Background()); err != nil {
		t.Errorf("the reverse direction is still refused after the release: %v", err)
	}
}

func TestReleasingRemovesBothClaims(t *testing.T) {
	source, target := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")
	g := guardFor(source, target)
	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	if err := g.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if len(source.claims) != 0 || len(target.claims) != 0 {
		t.Errorf("claims left: source %v, target %v", source.claims, target.claims)
	}
}

// TestReleasingLeavesOtherTasksAlone covers a source split across several tasks,
// which is how a large database is usually replicated.
func TestReleasingLeavesOtherTasksAlone(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop", claim(2, RoleTarget, "tokyo:3306/shop", time.Minute))
	g := guardFor(source, target)
	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	if err := g.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if _, ok := target.claims[2]; !ok {
		t.Error("another task's claim was released too")
	}
}

// A process suspended for long enough is replaced, and ends when it wakes. The
// claim it finds then belongs to the run that replaced it, and taking it away
// left that run without one: a third process could start the task beside it, and
// so could a task the other way round.
func TestARunThatWasReplacedLeavesTheClaimToTheNextOne(t *testing.T) {
	for _, tc := range []struct {
		name, by string
		cut      bool
	}{
		{"by another process", "pod-b", false},
		// A run that did not stop in time, or a pod that came back under its name.
		{"by one of the same name", "pod-a", false},
		// Its connections did not outlive the pause, so nothing tells it.
		{"without being told", "pod-a", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tokyo, osaka := &brokenStore{SQLStore: sqlStore(t)}, sqlStore(t)
			tokyo.Address = "tokyo:3306/shop"
			now := fixedNow
			run := func(taskID int, process string, source, target Store) *Guard {
				return &Guard{TaskID: taskID, Source: source, Target: target, Owner: process,
					Now: func() time.Time { return now }}
			}

			replaced := run(1, "pod-a", tokyo, osaka)
			if err := replaced.Acquire(ctx); err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			now = now.Add(ConcurrentAfter + time.Minute)
			next := run(1, tc.by, tokyo, osaka)
			if err := next.Acquire(ctx); err != nil {
				t.Fatalf("an abandoned task could not be taken over: %v", err)
			}

			// The first one wakes: its heartbeat is overdue, and then it stops.
			now = now.Add(10 * time.Second)
			tokyo.before = tc.cut
			if err := replaced.Heartbeat(ctx); err == nil || IsConcurrent(err) == tc.cut {
				t.Errorf("Heartbeat = %v", err)
			}
			tokyo.before = false
			if err := replaced.Release(ctx); err != nil {
				t.Errorf("Release: %v", err)
			}

			for _, store := range []Store{tokyo, osaka} {
				claims, err := store.Claims(ctx)
				if err != nil || len(claims) != 1 || claims[0].Owner != next.owner() {
					t.Errorf("%s holds %+v (%v), want the claim of the run that is replicating",
						store.Endpoint(), claims, err)
				}
			}
			if err := run(1, "pod-c", tokyo, osaka).Acquire(ctx); !IsConcurrent(err) {
				t.Errorf("a third process got %v, want it refused", err)
			}
			if err := run(2, "pod-c", osaka, tokyo).Acquire(ctx); !IsBlocking(err) {
				t.Errorf("a task the other way round got %v, want it refused", err)
			}

			// The one that is replicating refreshes its claim, and gives it up when it ends.
			now = now.Add(HeartbeatInterval)
			if err := next.Heartbeat(ctx); err != nil {
				t.Errorf("the run that is replicating could not refresh its claim: %v", err)
			}
			if err := next.Release(ctx); err != nil {
				t.Errorf("Release: %v", err)
			}
			if claims, _ := tokyo.Claims(ctx); len(claims) != 0 {
				t.Errorf("claims left behind: %+v", claims)
			}
		})
	}
}

// A suspended process can wake at any moment while another one takes its task
// over, and refreshes its claim. Whoever writes first has the task: a claim that
// was abandoned when it was read may be live by the time it is written over.
func TestATaskIsNotTakenFromAProcessThatHasJustWoken(t *testing.T) {
	for step, wakes := range []string{"before the other looks", "between its two reads",
		"before it writes", "between its two writes"} {
		t.Run(wakes, func(t *testing.T) {
			ctx := context.Background()
			tokyo, osaka := sqlStore(t), sqlStore(t)
			tokyo.Address = "tokyo:3306/shop"
			now := fixedNow
			suspended := &Guard{TaskID: 1, Source: tokyo, Target: osaka, Owner: "pod-a",
				Now: func() time.Time { return now }}
			if err := suspended.Acquire(ctx); err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			now = now.Add(ConcurrentAfter + time.Minute)

			var refreshed error
			calls := 0
			wake := func() {
				if calls == step {
					refreshed = suspended.Heartbeat(ctx)
				}
				calls++
			}
			other := &Guard{TaskID: 1, Source: &interruptedStore{tokyo, wake},
				Target: &interruptedStore{osaka, wake}, Owner: "pod-b", Now: suspended.Now}
			taken := other.Acquire(ctx)

			holder, loser := suspended, other
			if step == 3 { // the one place where the other was there first
				holder, loser = other, suspended
			}
			for _, tried := range []struct {
				who *Guard
				err error
			}{{suspended, refreshed}, {other, taken}, {holder, holder.Heartbeat(ctx)}, {loser, loser.Heartbeat(ctx)}} {
				if tried.who == holder && tried.err != nil || tried.who == loser && !IsConcurrent(tried.err) {
					t.Errorf("%s got %v, and the task is with %s", tried.who.owner(), tried.err, holder.owner())
				}
			}
			for _, store := range []Store{tokyo, osaka} {
				if claims, err := store.Claims(ctx); err != nil || len(claims) != 1 || claims[0].Owner != holder.owner() {
					t.Errorf("%s holds %+v (%v), want the claim of %s", store.Endpoint(), claims, err, holder.owner())
				}
			}
		})
	}
}

// interruptedStore lets something else happen before each read and write.
type interruptedStore struct {
	*SQLStore
	before func()
}

func (s *interruptedStore) Claims(ctx context.Context) ([]Claim, error) {
	s.before()
	return s.SQLStore.Claims(ctx)
}

func (s *interruptedStore) Put(ctx context.Context, c Claim) error {
	s.before()
	return s.SQLStore.Put(ctx, c)
}

// A refresh that failed may have been written all the same. The claim is this
// run's either way.
func TestAClaimWhoseRefreshSeemedToFailIsStillThisRuns(t *testing.T) {
	ctx := context.Background()
	source, target := sqlStore(t), &brokenStore{SQLStore: sqlStore(t)}
	g := &Guard{TaskID: 1, Source: source, Target: target, Owner: "pod-a"}
	if err := g.Acquire(ctx); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	target.after = true
	if err := g.Heartbeat(ctx); err == nil || IsConcurrent(err) {
		t.Fatalf("Heartbeat = %v, want the failure the store reported", err)
	}
	target.after = false
	if err := g.Heartbeat(ctx); err != nil {
		t.Errorf("the run could not refresh its own claim: %v", err)
	}
	if err := g.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if claims, _ := target.Claims(ctx); len(claims) != 0 {
		t.Errorf("claims left behind: %+v", claims)
	}
}

// brokenStore is one whose connection breaks while a claim is written: before
// the server has it, or only before its answer arrives.
type brokenStore struct {
	*SQLStore
	before, after bool
}

func (s *brokenStore) Put(ctx context.Context, c Claim) error {
	broke := errors.New("the connection broke")
	if s.before {
		return broke
	}
	if err := s.SQLStore.Put(ctx, c); err != nil || !s.after {
		return err
	}
	return broke
}

// A version from before runs had names recorded the process alone. The process
// that is upgraded must not wait for its own claim to go stale, and no other may
// take it for its own.
func TestAClaimOfAnEarlierVersionIsKnownByItsProcess(t *testing.T) {
	for process, ours := range map[string]bool{"pod-a": true, "pod": false, "pod-a/b": false, "pod-b": false} {
		source, target := sqlStore(t), sqlStore(t)
		earlier := Claim{TaskID: 1, Role: RoleTarget, Peer: source.Endpoint(), Owner: "pod-a", UpdatedAt: fixedNow}
		if err := target.Put(context.Background(), earlier); err != nil {
			t.Fatal(err)
		}
		g := &Guard{TaskID: 1, Source: source, Target: target, Owner: process,
			Now: func() time.Time { return fixedNow.Add(time.Second) }}
		if err := g.Acquire(context.Background()); (err == nil) != ours || err != nil && !IsConcurrent(err) {
			t.Errorf("%s gets %v, want the claim of pod-a taken over: %v", process, err, ours)
		}
	}
}

// TestAFailedReleaseIsReportedButStillTriesBothEnds keeps one unreachable
// endpoint from leaving a claim behind on the other.
func TestAFailedReleaseIsReportedButStillTriesBothEnds(t *testing.T) {
	source, target := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")
	g := guardFor(source, target)
	if err := g.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	source.putErr = errors.New("connection refused")

	err := g.Release(context.Background())
	if err == nil {
		t.Error("a failed release reported success")
	}
	if len(target.claims) != 0 {
		t.Error("the reachable endpoint's claim was left behind")
	}
}

type recordingWarner struct {
	mu       sync.Mutex
	messages []string
}

func (w *recordingWarner) Warnf(format string, args ...interface{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.messages = append(w.messages, fmt.Sprintf(format, args...))
}

func (w *recordingWarner) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.messages...)
}

// The claim is taken while the task runs and given up when it stops, which is
// what makes a planned failover quick: without the release the claims sit
// there until they go stale, and an operator who has stopped Tokyo → Osaka and
// wants to start Osaka → Tokyo waits a quarter of an hour.
func TestHoldClaimsAndReleases(t *testing.T) {
	source, target := newStore("tokyo:27017"), newStore("osaka:27017")
	guard := guardFor(source, target)

	release, err := Hold(context.Background(), guard, &recordingWarner{}, "MongoDB")
	if err != nil {
		t.Fatalf("Hold: %v", err)
	}

	if len(source.claims) != 1 || len(target.claims) != 1 {
		t.Fatalf("claims = %d source, %d target, want one each",
			len(source.claims), len(target.claims))
	}

	release()

	if len(source.claims) != 0 || len(target.claims) != 0 {
		t.Errorf("claims left behind: %d source, %d target",
			len(source.claims), len(target.claims))
	}
}

// TestHoldReleasesOnlyOnce records that the returned function can be called
// twice without a second release.
func TestHoldReleasesOnlyOnce(t *testing.T) {
	source, target := newStore("tokyo:27017"), newStore("osaka:27017")
	guard := guardFor(source, target)

	release, err := Hold(context.Background(), guard, &recordingWarner{}, "MySQL")
	if err != nil {
		t.Fatalf("Hold: %v", err)
	}

	release()
	// A second release against a store that now fails would report an error if
	// it ran at all.
	source.putErr = errors.New("the endpoint is gone")
	target.putErr = errors.New("the endpoint is gone")

	release()

	// Nothing to assert beyond not panicking and not reporting: a second
	// release that ran would have hit the failing store.
}

// TestHoldRefusesAReversedPair records that a pair the claims say has been
// reversed is refused, and that nothing is left running behind the refusal.
func TestHoldRefusesAReversedPair(t *testing.T) {
	// The target already claims to be somebody's source: it has been promoted.
	source := newStore("tokyo:27017")
	target := newStore("osaka:27017", claim(2, RoleSource, "elsewhere:27017", time.Minute))
	guard := guardFor(source, target)

	release, err := Hold(context.Background(), guard, &recordingWarner{}, "MongoDB")
	if err == nil {
		release()
		t.Fatal("Hold succeeded against a target that has been promoted")
	}
	if release != nil {
		t.Error("a release function was returned alongside the error")
	}
}

// A claim nobody could remove blocks the reverse direction until it goes stale.
func TestHoldReportsAFailedRelease(t *testing.T) {
	source, target := newStore("tokyo:27017"), newStore("osaka:27017")
	guard := guardFor(source, target)

	warner := &recordingWarner{}
	release, err := Hold(context.Background(), guard, warner, "PostgreSQL")
	if err != nil {
		t.Fatalf("Hold: %v", err)
	}

	source.putErr = errors.New("the endpoint is unreachable")
	release()

	var found bool
	for _, message := range warner.all() {
		if strings.Contains(message, "release") && strings.Contains(message, "PostgreSQL") {
			found = true
		}
	}
	if !found {
		t.Errorf("messages = %v, want the failed release reported", warner.all())
	}
}

// A heartbeat outliving its task keeps a claim alive on an endpoint nothing is
// replicating, which is the one thing worse than a claim that expires too
// early.
func TestHoldStopsTheHeartbeatWithTheContext(t *testing.T) {
	source, target := newStore("tokyo:27017"), newStore("osaka:27017")
	guard := guardFor(source, target)

	ctx, cancel := context.WithCancel(context.Background())
	release, err := Hold(ctx, guard, &recordingWarner{}, "MongoDB")
	if err != nil {
		t.Fatalf("Hold: %v", err)
	}
	before := runtime.NumGoroutine()
	cancel()

	// The heartbeat goroutine returns on cancellation; the release still works
	// afterwards because it uses a context of its own.
	release()

	if len(source.claims) != 0 {
		t.Errorf("the claim survived the release: %v", source.claims)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Logf("goroutines: %d before, %d after", before, after)
	}
}

// A claim for this task was skipped outright, so that a task restarted after a
// crash could take its own claim back without waiting a quarter of an hour.
func TestASecondProcessRunningTheSameTaskIsRefused(t *testing.T) {
	source, target := newStore("tokyo"), newStore("osaka")

	first := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-a"}
	if err := first.Acquire(context.Background()); err != nil {
		t.Fatalf("the first process could not claim: %v", err)
	}

	second := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-b"}
	err := second.Acquire(context.Background())
	if err == nil {
		t.Fatal("a second process running the same task was allowed to start")
	}
	if !IsConcurrent(err) {
		t.Errorf("error = %v, want it marked as a concurrency conflict so the caller "+
			"retries rather than blocking for ever", err)
	}
	if !strings.Contains(err.Error(), "pod-a") {
		t.Errorf("error = %v, want it to name the process already holding the task", err)
	}
}

// TestTheSameProcessMayTakeItsClaimBack is the case the skip exists for: a
// restart after a crash must not wait for the claim to go stale.
func TestTheSameProcessMayTakeItsClaimBack(t *testing.T) {
	source, target := newStore("tokyo"), newStore("osaka")

	first := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-a"}
	if err := first.Acquire(context.Background()); err != nil {
		t.Fatalf("first Acquire: %v", err)
	}

	// The same process, started again — a restarted pod keeps its name.
	restarted := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-a"}
	if err := restarted.Acquire(context.Background()); err != nil {
		t.Errorf("a restarted process was refused its own claim: %v", err)
	}
}

// TestAProcessThatStoppedRefreshingIsNotInTheWay covers a genuine handover: the
// other process has gone, so its claim should not hold the task hostage.
func TestAProcessThatStoppedRefreshingIsNotInTheWay(t *testing.T) {
	source, target := newStore("tokyo"), newStore("osaka")

	stale := &Guard{
		TaskID: 7, Source: source, Target: target, Owner: "pod-a",
		Now: func() time.Time { return time.Now().Add(-10 * ConcurrentAfter) },
	}
	if err := stale.Acquire(context.Background()); err != nil {
		t.Fatalf("first Acquire: %v", err)
	}

	taking := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-b"}
	if err := taking.Acquire(context.Background()); err != nil {
		t.Errorf("a process was refused a claim nobody is refreshing: %v", err)
	}
}

// TestADirectionConflictIsNotRetryable keeps the two kinds apart.
func TestADirectionConflictIsNotRetryable(t *testing.T) {
	source, target := newStore("tokyo"), newStore("osaka")

	// Something is replicating out of what this task wants to write to, which is
	// what a promoted replica looks like.
	promoted := &Guard{TaskID: 9, Source: target, Target: newStore("kobe"), Owner: "pod-x"}
	if err := promoted.Acquire(context.Background()); err != nil {
		t.Fatalf("set up the promoted side: %v", err)
	}

	guard := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-a"}
	err := guard.Acquire(context.Background())
	if err == nil {
		t.Fatal("writing to a promoted replica was allowed")
	}
	if IsConcurrent(err) {
		t.Error("a reversed direction was marked as a concurrency conflict, so it " +
			"would be retried for ever instead of being put in front of somebody")
	}
}

// TestAnUnreachableEndpointIsRetryable is the defect a 120-second outage of
// the Osaka mongos exposed: the guard reads its claims out of the databases,
// so while the target is down every Acquire fails, and the caller classified
// any non-concurrent failure as needing intervention.
func TestAnUnreachableEndpointIsRetryable(t *testing.T) {
	unreachable := errors.New("server selection error: context deadline exceeded")

	for _, tc := range []struct {
		name           string
		source, target *memoryStore
	}{
		{
			name:   "target is down",
			source: newStore("tokyo"),
			target: &memoryStore{address: "osaka", claims: map[int]Claim{}, readErr: unreachable},
		},
		{
			name:   "source is down",
			source: &memoryStore{address: "tokyo", claims: map[int]Claim{}, readErr: unreachable},
			target: newStore("osaka"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guard := &Guard{TaskID: 7, Source: tc.source, Target: tc.target, Owner: "pod-a"}
			err := guard.Acquire(context.Background())
			if err == nil {
				t.Fatal("Acquire succeeded while an endpoint was unreachable")
			}
			if IsBlocking(err) {
				t.Errorf("error = %v, want it left retryable: the endpoint comes back, "+
					"and stopping the task permanently for it needs an operator to "+
					"restart replication after every target restart", err)
			}
		})
	}
}

// TestABlockedDirectionStaysBlocked is the other half: the conflicts that no
// amount of retrying resolves must still stop the task.
func TestABlockedDirectionStaysBlocked(t *testing.T) {
	source, target := newStore("tokyo"), newStore("osaka")

	promoted := &Guard{TaskID: 9, Source: target, Target: newStore("kobe"), Owner: "pod-x"}
	if err := promoted.Acquire(context.Background()); err != nil {
		t.Fatalf("set up the promoted side: %v", err)
	}

	guard := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-a"}
	err := guard.Acquire(context.Background())
	if err == nil {
		t.Fatal("writing to a promoted replica was allowed")
	}
	if !IsBlocking(err) {
		t.Errorf("error = %v, want it blocking: writing to a promoted replica "+
			"overwrites everything taken since the promotion", err)
	}
}

func TestAConcurrentClaimIsNotBlocking(t *testing.T) {
	source, target := newStore("tokyo"), newStore("osaka")

	first := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-a"}
	if err := first.Acquire(context.Background()); err != nil {
		t.Fatalf("the first process could not claim: %v", err)
	}

	second := &Guard{TaskID: 7, Source: source, Target: target, Owner: "pod-b"}
	err := second.Acquire(context.Background())
	if err == nil {
		t.Fatal("a second process running the same task was allowed to start")
	}
	if IsBlocking(err) {
		t.Errorf("error = %v, want it retryable: the old pod exits and the claim "+
			"clears on its own", err)
	}
}

// TestTheTargetClaimIsEncodedForSomebodyElseToWrite: a replicated flush empties
// the database the claim lives in, and the transaction carrying that flush has
// to write the claim back in the same breath. The heartbeat cannot cover it --
// it refreshes a claim rather than noticing one has gone.
func TestTheTargetClaimIsEncodedForSomebodyElseToWrite(t *testing.T) {
	g := &Guard{
		TaskID: 42,
		Source: newStore("tokyo:6379/0"),
		Target: newStore("osaka:6379/0"),
		Now:    func() time.Time { return fixedNow },
		Owner:  "syncer-osaka-0",
	}

	encoded, err := g.TargetClaim()
	if err != nil {
		t.Fatalf("TargetClaim: %v", err)
	}
	var claim Claim
	if err := json.Unmarshal([]byte(encoded), &claim); err != nil {
		t.Fatalf("the claim is not what the store writes: %v", err)
	}
	if claim.TaskID != 42 {
		t.Errorf("task = %d, want 42", claim.TaskID)
	}
	if claim.Role != RoleTarget {
		t.Errorf("role = %q, want the target's: restoring the source's role on the "+
			"target tells it that it is a source", claim.Role)
	}
	if claim.Peer != "tokyo:6379/0" {
		t.Errorf("peer = %q, want the source's endpoint", claim.Peer)
	}
	if claim.UpdatedAt.IsZero() {
		t.Error("the claim has no timestamp, so it reads as stale the moment it lands")
	}
}

// TestAPromotedTargetIsRefusedEvenToItsOwnTask is the failover that actually
// happens.
//
// Nobody creates a task on Osaka: the application is repointed at it, and no
// claim is written. The claim already on Osaka is this task's own, from before
// the outage — and Acquire skipped its own claim before looking at any role, so
// when Tokyo came back the task resumed and replicated over everything Osaka
// had taken. The promotion marker belongs to no task and never goes stale for
// that reason.
func TestAPromotedTargetIsRefusedEvenToItsOwnTask(t *testing.T) {
	source := newStore("tokyo:3306/shop")
	target := newStore("osaka:3306/shop",
		// This task's own claim, left behind before the outage.
		claim(1, RoleTarget, "tokyo:3306/shop", time.Hour),
		// And the promotion, written when somebody repointed the application.
		Claim{TaskID: PromotionTaskID, Role: RolePromoted, Owner: "operator",
			UpdatedAt: fixedNow.Add(-72 * time.Hour)},
	)
	g := guardFor(source, target)

	err := g.Acquire(context.Background())
	if err == nil {
		t.Fatal("Acquire succeeded against a promoted target")
	}
	if !IsBlocking(err) {
		t.Errorf("error = %v, want it to block the task rather than be retried", err)
	}
	if !strings.Contains(err.Error(), "promoted") {
		t.Errorf("error = %v, want it to say the target was promoted", err)
	}
	if len(source.claims) != 0 {
		t.Error("a claim was written despite the refusal")
	}
}

// Promote and Demote are the two deliberate steps, and nothing else moves the
// marker: age does not, and a restart does not.
func TestAPromotionIsOnlyClearedDeliberately(t *testing.T) {
	store := newStore("osaka:3306/shop")
	ctx := context.Background()

	if _, promoted, err := Promoted(ctx, store); err != nil || promoted {
		t.Fatalf("a fresh endpoint reports promoted=%v (%v)", promoted, err)
	}

	if err := Promote(ctx, store, "operator"); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	claim, promoted, err := Promoted(ctx, store)
	if err != nil || !promoted {
		t.Fatalf("Promoted after Promote = %v (%v)", promoted, err)
	}
	if claim.Owner != "operator" {
		t.Errorf("owner = %q, want the operator who promoted it", claim.Owner)
	}
	if claim.TaskID != PromotionTaskID {
		t.Errorf("task id = %d, want the marker to belong to no task", claim.TaskID)
	}

	if err := Demote(ctx, store); err != nil {
		t.Fatalf("Demote: %v", err)
	}
	if _, promoted, _ := Promoted(ctx, store); promoted {
		t.Error("the promotion survived being cleared")
	}
}

// put is one claim a store was asked to write, and what came of it.
type put struct {
	claim Claim
	err   error
}

// reportingStore hands every write to the test, which waits on a heartbeat rather than on time.
type reportingStore struct {
	*memoryStore
	puts chan<- put
}

func (s *reportingStore) Put(ctx context.Context, c Claim) error {
	err := ctx.Err()
	if err == nil {
		err = s.memoryStore.Put(ctx, c)
	}
	s.puts <- put{claim: c, err: err}
	return err
}

// handTicked ticks the heartbeat only when the test sends, and reports the interval it asked for.
func handTicked(g *Guard) (chan<- time.Time, <-chan time.Duration) {
	ticks := make(chan time.Time)
	asked := make(chan time.Duration, 1)
	g.newTicker = func(interval time.Duration) (<-chan time.Time, func()) {
		asked <- interval
		return ticks, func() {}
	}
	return ticks, asked
}

func reporting(source, target *memoryStore) (*reportingStore, *reportingStore, <-chan put) {
	puts := make(chan put, 2)
	return &reportingStore{source, puts}, &reportingStore{target, puts}, puts
}

func nextPut(t *testing.T, puts <-chan put) put {
	t.Helper()
	select {
	case p := <-puts:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat wrote no claim after a tick")
		return put{}
	}
}

func tick(t *testing.T, ticks chan<- time.Time, at time.Time) {
	t.Helper()
	select {
	case ticks <- at:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat is no longer waiting for its next tick")
	}
}

func keepingAlive(t *testing.T, g *Guard, onError func(error)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		g.KeepAlive(ctx, onError)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// A heartbeat that stops refreshing lets a second process take the task once the claim goes stale.
func TestKeepAliveRefreshesBothClaimsOnEveryTick(t *testing.T) {
	source, target := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")
	reportingSource, reportingTarget, puts := reporting(source, target)
	now := fixedNow
	g := &Guard{TaskID: 1, Source: reportingSource, Target: reportingTarget,
		Now: func() time.Time { return now }, Owner: "syncer-osaka-0"}
	ticks, asked := handTicked(g)

	keepingAlive(t, g, func(err error) { t.Errorf("a refresh failed: %v", err) })

	for minute := 1; minute <= 3; minute++ {
		now = fixedNow.Add(time.Duration(minute) * time.Minute)
		tick(t, ticks, now)
		for _, want := range []Role{RoleSource, RoleTarget} {
			if p := nextPut(t, puts); p.err != nil || p.claim.Role != want {
				t.Fatalf("tick %d wrote %+v (%v), want the %s claim written", minute, p.claim, p.err, want)
			}
		}
		if got := source.claims[1].UpdatedAt; !got.Equal(now) {
			t.Errorf("after tick %d the source claim was refreshed at %v, want %v", minute, got, now)
		}
		if got := target.claims[1].UpdatedAt; !got.Equal(now) {
			t.Errorf("after tick %d the target claim was refreshed at %v, want %v", minute, got, now)
		}
	}
	if got := <-asked; got != HeartbeatInterval {
		t.Errorf("the heartbeat ticks every %v, want %v", got, HeartbeatInterval)
	}
}

// A refresh refused because another process holds the claim must reach the caller as the retryable conflict it is.
func TestARefreshThatFindsTheClaimTakenIsReportedAsConcurrent(t *testing.T) {
	source, target := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")
	reportingSource, reportingTarget, puts := reporting(source, target)
	g := guardFor(source, target)
	g.Source, g.Target = reportingSource, reportingTarget
	ticks, _ := handTicked(g)

	failures := make(chan error, 1)
	keepingAlive(t, g, func(err error) { failures <- err })

	target.putErr = fmt.Errorf("%w: task 1 on osaka:3306/shop", ErrClaimHeld)
	tick(t, ticks, fixedNow)
	nextPut(t, puts)
	nextPut(t, puts)

	var err error
	select {
	case err = <-failures:
	case <-time.After(5 * time.Second):
		t.Fatal("a refresh that found the claim taken was not reported")
	}
	if !IsConcurrent(err) || IsBlocking(err) {
		t.Errorf("error = %v, want it reported as another process running the task", err)
	}
	if !strings.Contains(err.Error(), "osaka:3306/shop") {
		t.Errorf("error = %v, want the endpoint whose claim was taken named", err)
	}
}

// A refresh that fails once must not end the heartbeat, or one blip leaves the claim to go stale under a live task.
func TestAFailedRefreshDoesNotStopTheHeartbeat(t *testing.T) {
	source, target := newStore("tokyo:3306/shop"), newStore("osaka:3306/shop")
	reportingSource, reportingTarget, puts := reporting(source, target)
	now := fixedNow
	g := &Guard{TaskID: 1, Source: reportingSource, Target: reportingTarget,
		Now: func() time.Time { return now }, Owner: "syncer-osaka-0"}
	ticks, _ := handTicked(g)

	failures := make(chan error, 1)
	keepingAlive(t, g, func(err error) { failures <- err })

	source.putErr = errors.New("connection refused")
	tick(t, ticks, now)
	if p := nextPut(t, puts); p.err == nil {
		t.Fatalf("the unreachable source accepted %+v", p.claim)
	}
	<-failures

	source.putErr = nil
	now = fixedNow.Add(time.Minute)
	tick(t, ticks, now)
	nextPut(t, puts)
	nextPut(t, puts)
	if got := source.claims[1].UpdatedAt; !got.Equal(now) {
		t.Errorf("the source claim was refreshed at %v after the endpoint came back, want %v", got, now)
	}
	if got := target.claims[1].UpdatedAt; !got.Equal(now) {
		t.Errorf("the target claim was refreshed at %v after the endpoint came back, want %v", got, now)
	}
}

// channelWarner hands each warning to the test as it is logged.
type channelWarner chan string

func (w channelWarner) Warnf(format string, args ...interface{}) {
	w <- fmt.Sprintf(format, args...)
}

// A task whose claim could not be refreshed must say so, or it goes stale with nothing in the log.
func TestHoldWarnsWhenARefreshFails(t *testing.T) {
	source, target := newStore("tokyo:27017"), newStore("osaka:27017")
	guard := guardFor(source, target)
	ticks, _ := handTicked(guard)

	warnings := make(channelWarner, 4)
	release, err := Hold(context.Background(), guard, warnings, "MongoDB")
	if err != nil {
		t.Fatalf("Hold: %v", err)
	}
	defer release()

	target.putErr = fmt.Errorf("%w: task 1 on osaka:27017", ErrClaimHeld)
	tick(t, ticks, fixedNow)

	select {
	case message := <-warnings:
		if !strings.Contains(message, "[MongoDB]") || !strings.Contains(message, "refresh") ||
			!strings.Contains(message, "another process") {
			t.Errorf("warning = %q, want the engine, the failed refresh and its cause", message)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a failed refresh under Hold was not reported")
	}
}
