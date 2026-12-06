package auth

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// PlatformTokenName is the name of the token auth.platform_token installs
// (#2028). While the setting is on, the row with this name is the managed
// host's credential: applied at every start, and refused to every write
// through the API.
const PlatformTokenName = "arc-platform"

// platformTokenPermissions and platformTokenDescription are what the
// platform row always holds after a start with the setting on.
const (
	platformTokenPermissions = "read,write,delete,admin"
	platformTokenDescription = "Platform admin token (auth.platform_token): set at every start, cannot be changed through the API"
)

// ErrProtectedToken tags a write the platform token refuses: any change to the
// arc-platform row, and a create or rename to its name, while
// auth.platform_token is set. The token handlers map it to 403.
var ErrProtectedToken = errors.New("token is managed by auth.platform_token")

// PlatformTokenOutcome is what ApplyPlatformToken did to the arc-platform row.
type PlatformTokenOutcome int

const (
	// PlatformTokenCreated: no row had the name; one was inserted.
	PlatformTokenCreated PlatformTokenOutcome = iota + 1
	// PlatformTokenReplaced: the row held another value (a rotation, or an
	// auth database copied from another instance); its value was replaced.
	PlatformTokenReplaced
	// PlatformTokenRepaired: the row held this value, but not admin, enabled
	// and non-expiring; those were restored.
	PlatformTokenRepaired
	// PlatformTokenUnchanged: the row was already as configured.
	PlatformTokenUnchanged
)

func (o PlatformTokenOutcome) String() string {
	switch o {
	case PlatformTokenCreated:
		return "created"
	case PlatformTokenReplaced:
		return "value replaced"
	case PlatformTokenRepaired:
		return "repaired"
	case PlatformTokenUnchanged:
		return "unchanged"
	}
	return "unknown"
}

// IsReservedTokenName reports whether name is the platform token's name,
// compared case-insensitively (ASCII and Unicode simple folding) and ignoring
// surrounding whitespace. It refuses the obvious lookalikes a create or
// rename could add while the setting is on; it is not a confusables check
// (other scripts, interior or zero-width characters pass), and a row created
// while the setting was off keeps its name, so the platform token is
// identified by its ID and the "platform" flag in the token list, never by
// name alone. ApplyPlatformToken warns about existing case or whitespace
// variants.
func IsReservedTokenName(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), PlatformTokenName)
}

// platformTokenID is the arc-platform row's ID while auth.platform_token is
// set, or 0. Set once, by ApplyPlatformToken after it succeeds, which runs
// before any route is registered. Caching the ID is sound because while it is
// set nothing can change which row holds the name: the row cannot be deleted
// or renamed, and no other row can be created with or renamed to the name.
// IDs are AUTOINCREMENT, never reused.
func (am *AuthManager) platformTokenID() int64 { return am.platformID.Load() }

// PlatformTokenID is the arc-platform row's ID while auth.platform_token is
// in effect, or 0.
func (am *AuthManager) PlatformTokenID() int64 { return am.platformTokenID() }

// PlatformTokenConfigured reports whether auth.platform_token is in effect.
func (am *AuthManager) PlatformTokenConfigured() bool { return am.platformTokenID() != 0 }

// IsPlatformToken reports whether id is the protected arc-platform row.
func (am *AuthManager) IsPlatformToken(id int64) bool {
	p := am.platformTokenID()
	return p != 0 && id == p
}

// RefuseProtectedTokenWrite returns an ErrProtectedToken error when id is the
// platform token, saying it cannot be <op> through the API. Every token write
// in this package calls it; the team-membership routes, which write through
// RBACManager, call it themselves.
func (am *AuthManager) RefuseProtectedTokenWrite(id int64, op string) error {
	if !am.IsPlatformToken(id) {
		return nil
	}
	return tagError(ErrProtectedToken, fmt.Errorf("token '%s' is managed by the platform (auth.platform_token) and cannot be %s through the API", PlatformTokenName, op))
}

// refuseReservedName refuses a create or rename to the platform token's name
// while the setting is on. With it off the name is an ordinary one.
func (am *AuthManager) refuseReservedName(name string) error {
	if !am.PlatformTokenConfigured() || !IsReservedTokenName(name) {
		return nil
	}
	return tagError(ErrProtectedToken, fmt.Errorf("the token name '%s' is reserved for the platform token (auth.platform_token)", PlatformTokenName))
}

// ApplyPlatformToken makes the arc-platform row hold value, as an enabled,
// non-expiring admin token, and turns on its protection (#2028). Called at
// every start with auth.platform_token set, before the first-run bootstrap
// and before any route is registered. Standalone only: config refuses the
// key with cluster.enabled, so no Raft proposer is set yet when this runs.
//
//   - No row named arc-platform: one is inserted.
//   - The row holds value and is already canonical: nothing is written, so a
//     restart with the same value changes nothing (the hash is salted, so the
//     check is a verification, never a comparison of hashes).
//   - Otherwise the row is updated in place, keeping its ID: a new value
//     replaces the old one, which then gets 401 (a rotation, or a copy of
//     another instance's auth database), and a row revoked, downgraded or
//     given an expiry while the setting was off is restored.
//
// Any other enabled row whose hash verifies against value is disabled: it holds
// the platform's secret (typically the admin row from an auth.bootstrap_token
// with the same value), and as an unprotected row it could be expired or
// downgraded through the API to make the value stop working (VerifyToken
// returns the first row whose hash matches). Rows with the pre-prefix legacy
// marker are checked too, because VerifyToken checks them on every request.
//
// The row's team memberships are removed: it is protected from team changes
// through the API, and as a coarse admin no membership narrows it, so one
// carried over (a row adopted by name, a restored database) could only be
// stuck there.
//
// The value is never logged.
func (am *AuthManager) ApplyPlatformToken(ctx context.Context, value string) (PlatformTokenOutcome, error) {
	if len(value) < 32 {
		return 0, fmt.Errorf("platform token must be at least 32 characters long")
	}
	prefix := tokenPrefix(value)

	// Only columns that are NOT NULL or always written are scanned: a row
	// copied from an older or hand-edited database must not fail the start
	// on a column this check can make in SQL instead.
	var (
		id           int64
		storedHash   string
		storedPrefix sql.NullString
		outcome      PlatformTokenOutcome
	)
	err := am.db.QueryRowContext(ctx, `SELECT id, token_hash, token_prefix FROM api_tokens WHERE name = ?`, PlatformTokenName).
		Scan(&id, &storedHash, &storedPrefix)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		hash, err := am.hashToken(value)
		if err != nil {
			return 0, fmt.Errorf("failed to hash platform token: %w", err)
		}
		if err := am.insertToken(hash, prefix, PlatformTokenName, platformTokenDescription, platformTokenPermissions, nil); err != nil {
			return 0, fmt.Errorf("failed to create platform token: %w", err)
		}
		if err := am.db.QueryRowContext(ctx, `SELECT id FROM api_tokens WHERE name = ?`, PlatformTokenName).Scan(&id); err != nil {
			return 0, fmt.Errorf("failed to read back platform token: %w", err)
		}
		outcome = PlatformTokenCreated
	case err != nil:
		return 0, fmt.Errorf("failed to read platform token: %w", err)
	default:
		// Kept only as a PBKDF2 hash under this value's prefix: a legacy hash
		// is replaced (the FIPS build cannot verify it, and a legacy-prefixed
		// row is hash-checked on every authentication miss), and a row whose
		// prefix does not match would never be found by VerifyToken.
		keep := strings.HasPrefix(storedHash, pbkdf2Prefix) &&
			storedPrefix.Valid && storedPrefix.String == prefix &&
			am.verifyTokenHash(value, storedHash)
		var canonical int
		if err := am.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM api_tokens
			WHERE id = ? AND expires_at IS NULL AND enabled = 1 AND permissions = ? AND IFNULL(description, '') = ?
		`, id, platformTokenPermissions, platformTokenDescription).Scan(&canonical); err != nil {
			return 0, fmt.Errorf("failed to read platform token: %w", err)
		}
		if keep && canonical == 1 {
			outcome = PlatformTokenUnchanged
			break
		}
		hash := storedHash
		outcome = PlatformTokenRepaired
		if !keep {
			hash, err = am.hashToken(value)
			if err != nil {
				return 0, fmt.Errorf("failed to hash platform token: %w", err)
			}
			outcome = PlatformTokenReplaced
		}
		if _, err := am.db.ExecContext(ctx, `
			UPDATE api_tokens
			SET token_hash = ?, token_prefix = ?, permissions = ?, expires_at = NULL, enabled = 1, description = ?
			WHERE id = ?
		`, hash, prefix, platformTokenPermissions, platformTokenDescription, id); err != nil {
			return 0, fmt.Errorf("failed to update platform token: %w", err)
		}
	}

	disabled, err := am.disableOtherHolders(ctx, id, value, prefix)
	if err != nil {
		return 0, err
	}
	res, err := am.db.ExecContext(ctx, `DELETE FROM rbac_token_memberships WHERE token_id = ?`, id)
	if err != nil {
		return 0, fmt.Errorf("failed to clear the platform token's team memberships: %w", err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		am.logger.Info().Int64("token_id", id).Int64("memberships", n).
			Msg("Removed the platform token's team memberships: it cannot be changed through the API, and as an admin no team narrows it")
		if outcome == PlatformTokenUnchanged {
			outcome = PlatformTokenRepaired
		}
	}
	am.warnLookalikeNames(ctx, id)

	if outcome != PlatformTokenUnchanged || len(disabled) > 0 {
		am.InvalidateCache()
	}
	if outcome != PlatformTokenUnchanged {
		am.tokenRowChanged(id)
	}
	am.platformID.Store(id)
	am.logger.Info().Int64("token_id", id).Str("name", PlatformTokenName).Str("outcome", outcome.String()).
		Msg("Platform token (auth.platform_token) applied; it cannot be changed through the API while the setting is on")
	return outcome, nil
}

// warnLookalikeNames warns about rows whose names differ from arc-platform
// only by case or surrounding whitespace: they were created while the setting
// was off, and in a token list read by name they could be taken for it.
// Best effort: a failed read only skips the warning.
func (am *AuthManager) warnLookalikeNames(ctx context.Context, platformID int64) {
	rows, err := am.db.QueryContext(ctx, `SELECT id, name FROM api_tokens WHERE id <> ? AND LOWER(TRIM(name)) = ?`, platformID, PlatformTokenName)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var name string
		if rows.Scan(&id, &name) == nil {
			am.logger.Warn().Int64("token_id", id).Str("name", name).Int64("platform_token_id", platformID).
				Msg("A token's name differs from arc-platform only by case or spaces; the platform token is the one listed with \"platform\": true. Rename or delete the other one if it is not needed")
		}
	}
}

// disableOtherHolders disables every enabled row other than the platform row
// whose hash verifies against value, and returns their IDs. The rows are read
// in full before any is verified or written: the auth database has one
// connection.
func (am *AuthManager) disableOtherHolders(ctx context.Context, platformID int64, value, prefix string) ([]int64, error) {
	type candidate struct {
		id   int64
		name string
		hash string
	}
	rows, err := am.db.QueryContext(ctx, `SELECT id, name, token_hash FROM api_tokens WHERE (token_prefix = ? OR token_prefix = '__legacy__') AND id <> ? AND enabled = 1`, prefix, platformID)
	if err != nil {
		return nil, fmt.Errorf("failed to check other tokens for the platform token's value: %w", err)
	}
	var cands []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.name, &c.hash); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to check other tokens for the platform token's value: %w", err)
		}
		cands = append(cands, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, fmt.Errorf("failed to check other tokens for the platform token's value: %w", err)
	}

	var disabled []int64
	for _, c := range cands {
		if !am.verifyTokenHash(value, c.hash) {
			continue
		}
		if _, err := am.db.ExecContext(ctx, `UPDATE api_tokens SET enabled = 0 WHERE id = ?`, c.id); err != nil {
			return nil, fmt.Errorf("failed to disable token %d, which holds the platform token's value: %w", c.id, err)
		}
		am.tokenRowChanged(c.id)
		disabled = append(disabled, c.id)
		am.logger.Warn().Int64("token_id", c.id).Str("name", c.name).
			Msg("Disabled a token that held the auth.platform_token value: the value now authenticates only as arc-platform, which the API cannot change. Delete the disabled token through the API if it is no longer needed")
	}
	return disabled, nil
}
