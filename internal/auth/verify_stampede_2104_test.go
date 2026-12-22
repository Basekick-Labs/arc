package auth

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// gatedHash installs a verifyHashFn that counts verifications and holds each
// one until release is closed, so a test can act while a lookup is inside its
// PBKDF2. entered receives once per verification.
func gatedHash(am *AuthManager) (calls *atomic.Int32, entered chan struct{}, release chan struct{}) {
	calls = &atomic.Int32{}
	entered = make(chan struct{}, 1024)
	release = make(chan struct{})
	real := am.verifyTokenHash
	am.verifyHashFn = func(token, hash string) bool {
		calls.Add(1)
		entered <- struct{}{}
		<-release
		return real(token, hash)
	}
	return calls, entered, release
}

func tokenID(t *testing.T, am *AuthManager, name string) int64 {
	t.Helper()
	var id int64
	if err := am.db.QueryRow(`SELECT id FROM api_tokens WHERE name = ?`, name).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func waitEntered(t *testing.T, entered chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no lookup reached the hash verification")
	}
}

// #2104: 100 sessions presenting one token to a freshly started node each ran
// their own PBKDF2 (600 000 iterations), one after another on the auth
// database's single connection, so the first writes took seconds. Concurrent
// misses for one token now share one lookup.
func TestVerifyToken_ConcurrentMissesShareOneVerification_2104(t *testing.T) {
	am, cleanup := setupTestAuthManager(t)
	defer cleanup()
	token, err := am.CreateToken(context.Background(), "stampede", "", "read,write", nil)
	if err != nil {
		t.Fatal(err)
	}
	calls, entered, release := gatedHash(am)

	const n = 50
	results := make([]*TokenInfo, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = am.VerifyToken(token)
		}(i)
	}
	waitEntered(t, entered)
	time.Sleep(100 * time.Millisecond) // let the others miss and wait
	close(release)
	wg.Wait()

	if c := calls.Load(); c != 1 {
		t.Fatalf("%d concurrent misses ran %d hash verifications, want 1", n, c)
	}
	for i, r := range results {
		if r == nil || r != results[0] {
			t.Fatalf("result %d = %p, want the shared %p", i, r, results[0])
		}
	}
	stats := am.GetCacheStats()
	if stats["cache_misses"].(int64) != 1 {
		t.Errorf("cache_misses = %v, want 1 (one lookup)", stats["cache_misses"])
	}
	// Every other request either shared the lookup or found its result.
	coalesced, hits := stats["cache_coalesced"].(int64), stats["cache_hits"].(int64)
	if coalesced < 1 || coalesced+hits != n-1 {
		t.Errorf("cache_coalesced = %d, cache_hits = %d, want them to account for the other %d requests", coalesced, hits, n-1)
	}
	if stats["total_requests"].(int64) != n {
		t.Errorf("total_requests = %v, want %d", stats["total_requests"], n)
	}
}

// A request whose cache read missed just before another request's lookup
// cached the token finds it inside the flight: no second PBKDF2.
func TestVerifyMiss_FindsTokenCachedMeanwhile_2104(t *testing.T) {
	am, cleanup := setupTestAuthManager(t)
	defer cleanup()
	token, err := am.CreateToken(context.Background(), "recheck", "", "read,write", nil)
	if err != nil {
		t.Fatal(err)
	}
	if am.VerifyToken(token) == nil { // caches it
		t.Fatal("valid token rejected")
	}
	calls, _, release := gatedHash(am)
	close(release)
	if am.verifyMiss(token, cacheKey(token), time.Now()) == nil {
		t.Fatal("valid token rejected")
	}
	if c := calls.Load(); c != 0 {
		t.Fatalf("a token cached meanwhile was verified again (%d hash verifications)", c)
	}
}

// A request that joins a lookup checks the token's expiry against its own
// clock: a token that expired while the lookup ran is not accepted for it.
func TestVerifyToken_JoinerChecksItsOwnExpiry_2104(t *testing.T) {
	am, cleanup := setupTestAuthManager(t)
	defer cleanup()
	expires := time.Now().Add(400 * time.Millisecond)
	token, err := am.CreateToken(context.Background(), "expiring", "", "read,write", &expires)
	if err != nil {
		t.Fatal(err)
	}
	_, entered, release := gatedHash(am)
	leader := make(chan *TokenInfo, 1)
	go func() { leader <- am.VerifyToken(token) }()
	waitEntered(t, entered)
	joiner := make(chan *TokenInfo, 1)
	go func() { joiner <- am.VerifyToken(token) }()
	time.Sleep(time.Until(expires) + 50*time.Millisecond)
	close(release)
	<-leader
	if got := <-joiner; got != nil {
		t.Fatal("a request that joined the lookup was authorized after the token expired")
	}
}

// TokenForForward's per-ID cache: a revoke that commits between the row
// read and the cache insert must not leave the row read before it cached.
func TestTokenForForward_RevokeBetweenReadAndInsert_2104(t *testing.T) {
	am, cleanup := setupTestAuthManager(t)
	defer cleanup()
	if _, err := am.CreateToken(context.Background(), "forwarded", "", "read,write", nil); err != nil {
		t.Fatal(err)
	}
	id := tokenID(t, am, "forwarded")
	row, err := am.GetTokenByID(id)
	if err != nil || row == nil {
		t.Fatalf("GetTokenByID: %v", err)
	}
	am.forwardReadHook = func() {
		am.forwardReadHook = nil
		if err := am.RevokeToken(context.Background(), id); err != nil {
			t.Errorf("revoke: %v", err)
		}
	}
	am.TokenForForward(id, row.Fingerprint) // read before the revoke
	if got := am.TokenForForward(id, row.Fingerprint); got != nil {
		t.Fatal("the revoked token was cached by the forward lookup that read it before the revoke")
	}
}

// The candidate rows are read and the connection released before the hash
// is verified: the auth database has one connection, and holding it through
// a PBKDF2 queued every other lookup and every other user of the database.
// Observed from inside the verification.
func TestVerifyToken_ConnectionFreeDuringHash_2104(t *testing.T) {
	am, cleanup := setupTestAuthManager(t)
	defer cleanup()
	token, err := am.CreateToken(context.Background(), "conn", "", "read,write", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, entered, release := gatedHash(am)
	done := make(chan *TokenInfo, 1)
	go func() { done <- am.VerifyToken(token) }()
	waitEntered(t, entered)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var one int
	err = am.db.QueryRowContext(ctx, `SELECT 1`).Scan(&one)
	close(release)
	if err != nil {
		t.Fatalf("the auth database was held through the hash verification: %v", err)
	}
	if <-done == nil {
		t.Fatal("valid token rejected")
	}
}

// A revoke that commits while a lookup is verifying the hash: a request that
// arrives after it must not share that lookup, and the lookup must not cache
// the row it read before the revoke.
func TestVerifyToken_RevokeDuringLookup_2104(t *testing.T) {
	am, cleanup := setupTestAuthManager(t)
	defer cleanup()
	token, err := am.CreateToken(context.Background(), "revoked", "", "read,write", nil)
	if err != nil {
		t.Fatal(err)
	}
	id := tokenID(t, am, "revoked")
	_, entered, release := gatedHash(am)

	leader := make(chan *TokenInfo, 1)
	go func() { leader <- am.VerifyToken(token) }()
	waitEntered(t, entered)

	revoked := make(chan error, 1)
	go func() { revoked <- am.RevokeToken(context.Background(), id) }()
	select {
	case err := <-revoked:
		if err != nil {
			close(release)
			t.Fatalf("revoke while a lookup verifies: %v", err)
		}
	case <-time.After(time.Second):
		close(release)
		<-revoked
		t.Fatal("the revoke waited on the auth database the lookup held through its hash verification")
	}

	after := make(chan *TokenInfo, 1)
	go func() { after <- am.VerifyToken(token) }()
	select {
	case got := <-after:
		if got != nil {
			t.Errorf("a request after the revoke was authorized")
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("a request after the revoke waited on the lookup that started before it")
	}

	close(release)
	<-leader // read before the revoke; it may authorize its own request

	if got := am.VerifyToken(token); got != nil {
		t.Fatal("the revoked token was cached by the lookup that read it before the revoke")
	}
}
