package api

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// AuthHandler handles authentication-related endpoints
type AuthHandler struct {
	authManager *auth.AuthManager
	rbacManager *auth.RBACManager
	logger      zerolog.Logger
}

// NewAuthHandler creates a new auth handler
func NewAuthHandler(authManager *auth.AuthManager, logger zerolog.Logger) *AuthHandler {
	return &AuthHandler{
		authManager: authManager,
		logger:      logger.With().Str("component", "auth-handler").Logger(),
	}
}

// SetRBACManager sets the RBAC manager for token membership endpoints
func (h *AuthHandler) SetRBACManager(rbacManager *auth.RBACManager) {
	h.rbacManager = rbacManager
}

// protectedTokenResponse answers 403 for a write the platform token refuses
// (auth.ErrProtectedToken, #2028): any change to the arc-platform row, and a
// create or rename to its name. handled is false for any other error.
func protectedTokenResponse(c *fiber.Ctx, err error) (handled bool, resp error) {
	if !errors.Is(err, auth.ErrProtectedToken) {
		return false, nil
	}
	return true, c.Status(fiber.StatusForbidden).JSON(fiber.Map{
		"success": false,
		"error":   err.Error(),
	})
}

// RegisterRoutes registers auth-related endpoints
func (h *AuthHandler) RegisterRoutes(app *fiber.App) {
	authGroup := app.Group("/api/v1/auth")

	// Public endpoint - verify token
	authGroup.Get("/verify", h.verifyToken)

	// Protected endpoints - require admin permission
	authGroup.Get("/tokens", auth.RequireAdmin(h.authManager), h.listTokens)
	authGroup.Post("/tokens", auth.RequireAdmin(h.authManager), h.createToken)
	authGroup.Get("/tokens/:id", auth.RequireAdmin(h.authManager), h.getToken)
	authGroup.Patch("/tokens/:id", auth.RequireAdmin(h.authManager), h.updateToken)
	authGroup.Delete("/tokens/:id", auth.RequireAdmin(h.authManager), h.deleteToken)
	authGroup.Post("/tokens/:id/rotate", auth.RequireAdmin(h.authManager), h.rotateToken)
	authGroup.Post("/tokens/:id/revoke", auth.RequireAdmin(h.authManager), h.revokeToken)

	// Cache management
	authGroup.Get("/cache/stats", auth.RequireAdmin(h.authManager), h.getCacheStats)
	authGroup.Post("/cache/invalidate", auth.RequireAdmin(h.authManager), h.invalidateCache)
}

// verifyToken handles GET /api/v1/auth/verify
func (h *AuthHandler) verifyToken(c *fiber.Ctx) error {
	// Extract token from request headers
	token := auth.ExtractTokenFromRequest(c)

	// Public by design (#2028): it answers only what every protected route
	// answers to the same token, 401 or not. Its refusals count as auth
	// failures as theirs do, so guessing here shows in the same metric.
	if token == "" {
		metrics.Get().IncAuthFailures()
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
			"valid": false,
			"error": "No token provided",
		})
	}

	// Verify the token
	tokenInfo := h.authManager.VerifyToken(token)
	if tokenInfo == nil {
		metrics.Get().IncAuthFailures()
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
			"valid": false,
			"error": "Invalid or expired token",
		})
	}

	return c.JSON(fiber.Map{
		"valid":       true,
		"token_info":  tokenInfo,
		"permissions": tokenInfo.Permissions,
	})
}

// maxExpiresIn is the longest expires_in a token accepts: 100 years, written
// "36500d". A token that should not expire omits expires_in. The bound keeps
// the expiry within what a cluster can replicate (the Raft entry carries it as
// Unix nanoseconds, which end in 2262) and keeps a day count from overflowing
// time.Duration, which used to turn "99999999d" into an arbitrary expiry.
const maxExpiresIn = 36500 * 24 * time.Hour

// parseExpiresIn reads a token's expires_in: a Go duration ("24h", "90m") or a
// whole number of days ("7d"). The duration must be positive: a zero or
// negative one used to create, or move, a token to an expiry already in the
// past, so the route answered success for a token that could not authenticate.
// The error text is the API's response body.
func parseExpiresIn(s string) (time.Duration, error) {
	invalid := errors.New("Invalid expires_in format. Use duration like '24h' or '7d'")
	tooLong := fmt.Errorf("expires_in is too long: at most %dd (100 years); omit it for a token that does not expire", maxExpiresIn/(24*time.Hour))
	duration, err := time.ParseDuration(s)
	if err != nil {
		days, ok := strings.CutSuffix(s, "d")
		if !ok || days == "" {
			return 0, invalid
		}
		n, err := strconv.ParseInt(days, 10, 64)
		if err != nil {
			return 0, invalid
		}
		// Both bounds are checked before multiplying, so no count can
		// overflow: a negative one such as "-177004d" used to wrap round to
		// an expiry about 100 years out.
		if n <= 0 {
			return 0, errors.New("expires_in must be positive")
		}
		if n > int64(maxExpiresIn/(24*time.Hour)) {
			return 0, tooLong
		}
		duration = time.Duration(n) * 24 * time.Hour
	}
	if duration <= 0 {
		return 0, errors.New("expires_in must be positive")
	}
	if duration > maxExpiresIn {
		return 0, tooLong
	}
	return duration, nil
}

// CreateTokenRequest represents a token creation request
type CreateTokenRequest struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Permissions *[]string `json:"permissions,omitempty"` // nil = default (read,write), empty array = no permissions (RBAC-only)
	ExpiresIn   string    `json:"expires_in,omitempty"`  // e.g., "24h", "7d", "30d"
}

// createToken handles POST /api/v1/auth/tokens
func (h *AuthHandler) createToken(c *fiber.Ctx) error {
	var req CreateTokenRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid request body: " + err.Error(),
		})
	}

	if req.Name == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Token name is required",
		})
	}

	// Parse and validate permissions
	// nil = use defaults (read,write), empty array = no permissions (RBAC-only token).
	// "" would be re-defaulted to read,write by the auth manager, so an explicit
	// empty array maps to the auth.PermissionsNone sentinel to persist a true
	// RBAC-only token (no OSS permissions).
	permissions := "read,write"
	if req.Permissions != nil {
		if len(*req.Permissions) == 0 {
			permissions = auth.PermissionsNone // RBAC-only token with no OSS permissions
		} else {
			for _, p := range *req.Permissions {
				if !auth.IsValidPermission(p) {
					return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
						"success": false,
						"error":   "Invalid permission: " + p + ". Valid permissions are: read, write, delete, admin",
					})
				}
			}
			permissions = ""
			for i, p := range *req.Permissions {
				if i > 0 {
					permissions += ","
				}
				permissions += p
			}
		}
	}

	// Parse expiration
	var expiresAt *time.Time
	if req.ExpiresIn != "" {
		duration, err := parseExpiresIn(req.ExpiresIn)
		if err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"success": false,
				"error":   err.Error(),
			})
		}
		t := time.Now().Add(duration)
		expiresAt = &t
	}

	token, err := h.authManager.CreateToken(c.UserContext(), req.Name, req.Description, permissions, expiresAt)
	if err != nil {
		if handled, rerr := protectedTokenResponse(c, err); handled {
			return rerr
		}
		// A name a token the cluster does not manage holds on this node, or
		// a create withdrawn because this node could not store it (#1987).
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNameConflict) {
			return c.Status(fiber.StatusConflict).JSON(fiber.Map{
				"success": false,
				"error":   err.Error(),
			})
		}
		h.logger.Error().Err(err).Str("name", req.Name).Msg("Failed to create token")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}

	h.logger.Info().Str("name", req.Name).Msg("Created new API token")

	return c.Status(fiber.StatusCreated).JSON(fiber.Map{
		"success": true,
		"token":   token,
		"message": "Token created successfully. Store this token securely - it cannot be retrieved again.",
	})
}

// listTokens handles GET /api/v1/auth/tokens
func (h *AuthHandler) listTokens(c *fiber.Ctx) error {
	tokens, err := h.authManager.ListTokens()
	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to list tokens")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to list tokens: " + err.Error(),
		})
	}

	return c.JSON(fiber.Map{
		"success": true,
		"tokens":  tokens,
		"count":   len(tokens),
	})
}

// getToken handles GET /api/v1/auth/tokens/:id
func (h *AuthHandler) getToken(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	tokenInfo, err := h.authManager.GetTokenByID(id)
	if err != nil {
		h.logger.Error().Err(err).Int64("token_id", id).Msg("Failed to get token")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get token: " + err.Error(),
		})
	}

	if tokenInfo == nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"success": false,
			"error":   "Token not found",
		})
	}
	h.authManager.MarkNodeLocal(tokenInfo)

	return c.JSON(fiber.Map{
		"success": true,
		"token":   tokenInfo,
	})
}

// UpdateTokenRequest represents a token update request
type UpdateTokenRequest struct {
	Name        *string   `json:"name,omitempty"`
	Description *string   `json:"description,omitempty"`
	Permissions *[]string `json:"permissions,omitempty"` // nil = don't change, empty array = clear permissions (RBAC-only)
	ExpiresIn   *string   `json:"expires_in,omitempty"`
}

// updateToken handles PATCH /api/v1/auth/tokens/:id
func (h *AuthHandler) updateToken(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	// #2028: the platform token takes no change, so the refusal comes
	// before the body is read: a malformed or empty body gets the same 403.
	if err := h.authManager.RefuseProtectedTokenWrite(id, "changed"); err != nil {
		_, rerr := protectedTokenResponse(c, err)
		return rerr
	}

	var req UpdateTokenRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid request body: " + err.Error(),
		})
	}

	// Create refuses an empty name; a rename must not reach one either.
	if req.Name != nil && *req.Name == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Token name cannot be empty",
		})
	}

	// Convert permissions array to string if provided
	// nil = don't change, empty array = clear permissions (RBAC-only token)
	var permissions *string
	if req.Permissions != nil {
		permStr := ""
		if len(*req.Permissions) > 0 {
			for _, p := range *req.Permissions {
				if !auth.IsValidPermission(p) {
					return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
						"success": false,
						"error":   "Invalid permission: " + p + ". Valid permissions are: read, write, delete, admin",
					})
				}
			}
			for i, p := range *req.Permissions {
				if i > 0 {
					permStr += ","
				}
				permStr += p
			}
		}
		permissions = &permStr
	}

	// Parse expiration if provided
	var expiresAt *time.Time
	if req.ExpiresIn != nil {
		duration, err := parseExpiresIn(*req.ExpiresIn)
		if err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"success": false,
				"error":   err.Error(),
			})
		}
		t := time.Now().Add(duration)
		expiresAt = &t
	}

	res, err := h.authManager.UpdateTokenScoped(c.UserContext(), id, req.Name, req.Description, permissions, expiresAt, tokenWriteOptions(c))
	if err != nil {
		if handled, rerr := protectedTokenResponse(c, err); handled {
			return rerr
		}
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNotFound) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"success": false,
				"error":   "Token not found",
			})
		}
		if errors.Is(err, auth.ErrNameConflict) {
			return c.Status(fiber.StatusConflict).JSON(fiber.Map{
				"success": false,
				"error":   err.Error(),
			})
		}
		h.logger.Error().Err(err).Int64("token_id", id).Msg("Failed to update token")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to update token: " + err.Error(),
		})
	}

	h.logger.Info().Int64("token_id", id).Msg("Updated API token")

	return c.JSON(nodeLocalSuccess(c, fiber.Map{
		"success": true,
		"message": "Token updated successfully",
	}, res, sameTokenElsewhere))
}

// deleteToken handles DELETE /api/v1/auth/tokens/:id
func (h *AuthHandler) deleteToken(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	res, err := h.authManager.DeleteTokenScoped(c.UserContext(), id, tokenWriteOptions(c))
	if err != nil {
		if handled, rerr := protectedTokenResponse(c, err); handled {
			return rerr
		}
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNotFound) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"success": false,
				"error":   "Token not found",
			})
		}
		h.logger.Error().Err(err).Int64("token_id", id).Msg("Failed to delete token")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to delete token: " + err.Error(),
		})
	}

	h.logger.Info().Int64("token_id", id).Msg("Deleted API token")

	return c.JSON(nodeLocalSuccess(c, fiber.Map{
		"success": true,
		"message": "Token deleted successfully",
	}, res, sameTokenElsewhere))
}

// tokenRevokedRotateMessage is the 409 body of a rotate of a revoked token. A
// new token has a new ID, and governance policies and team memberships are
// keyed by token ID, so the message says to re-attach them.
const tokenRevokedRotateMessage = "Token is revoked and cannot be rotated. Create a new token; a new token has a new ID, so re-attach governance policies and team memberships"

// rotateToken handles POST /api/v1/auth/tokens/:id/rotate
func (h *AuthHandler) rotateToken(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	newToken, res, err := h.authManager.RotateTokenScoped(c.UserContext(), id, tokenWriteOptions(c))
	if err != nil {
		if handled, rerr := protectedTokenResponse(c, err); handled {
			return rerr
		}
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNotFound) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"success": false,
				"error":   "Token not found",
			})
		}
		// Revocation is permanent, so a rotated secret could never
		// authenticate. A client error, not logged. #1625.
		if errors.Is(err, auth.ErrTokenRevoked) {
			return c.Status(fiber.StatusConflict).JSON(fiber.Map{
				"success": false,
				"error":   tokenRevokedRotateMessage,
			})
		}
		h.logger.Error().Err(err).Int64("token_id", id).Msg("Failed to rotate token")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to rotate token: " + err.Error(),
		})
	}

	h.logger.Info().Int64("token_id", id).Msg("Rotated API token")

	return c.JSON(nodeLocalSuccess(c, fiber.Map{
		"success":   true,
		"new_token": newToken,
		"message":   "Token rotated successfully. Store this new token securely - it cannot be retrieved again.",
	}, res, "The new value authenticates on this node only. "+sameTokenElsewhere))
}

// revokeToken handles POST /api/v1/auth/tokens/:id/revoke
func (h *AuthHandler) revokeToken(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	res, err := h.authManager.RevokeTokenScoped(c.UserContext(), id, tokenWriteOptions(c))
	if err != nil {
		if handled, rerr := protectedTokenResponse(c, err); handled {
			return rerr
		}
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNotFound) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"success": false,
				"error":   "Token not found",
			})
		}
		h.logger.Error().Err(err).Int64("token_id", id).Msg("Failed to revoke token")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to revoke token: " + err.Error(),
		})
	}

	h.logger.Info().Int64("token_id", id).Msg("Revoked API token")

	return c.JSON(nodeLocalSuccess(c, fiber.Map{
		"success": true,
		"message": "Token revoked successfully",
	}, res, "It still authenticates on any other node that holds a copy. "+sameTokenElsewhere))
}

// getCacheStats handles GET /api/v1/auth/cache/stats
func (h *AuthHandler) getCacheStats(c *fiber.Ctx) error {
	stats := h.authManager.GetCacheStats()
	return c.JSON(fiber.Map{
		"success": true,
		"stats":   stats,
	})
}

// invalidateCache handles POST /api/v1/auth/cache/invalidate
func (h *AuthHandler) invalidateCache(c *fiber.Ctx) error {
	h.authManager.InvalidateCache()
	return c.JSON(fiber.Map{
		"success": true,
		"message": "Cache invalidated successfully",
	})
}

// RegisterTokenMembershipRoutes registers token membership endpoints (requires RBAC manager)
func (h *AuthHandler) RegisterTokenMembershipRoutes(app *fiber.App) {
	if h.rbacManager == nil {
		h.logger.Warn().Msg("RBAC manager not set, skipping token membership routes")
		return
	}

	authGroup := app.Group("/api/v1/auth")

	// Token membership endpoints - require admin permission
	authGroup.Get("/tokens/:id/teams", auth.RequireAdmin(h.authManager), h.getTokenTeams)
	authGroup.Post("/tokens/:id/teams", auth.RequireAdmin(h.authManager), h.addTokenToTeam)
	authGroup.Delete("/tokens/:id/teams/:team_id", auth.RequireAdmin(h.authManager), h.removeTokenFromTeam)
	authGroup.Get("/tokens/:id/permissions", auth.RequireAdmin(h.authManager), h.getEffectivePermissions)
}

// getTokenTeams handles GET /api/v1/auth/tokens/:id/teams
func (h *AuthHandler) getTokenTeams(c *fiber.Ctx) error {
	if h.rbacManager == nil {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"success": false,
			"error":   "RBAC is not enabled",
		})
	}

	tokenID, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	// Verify token exists
	tokenInfo, err := h.authManager.GetTokenByID(tokenID)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get token: " + err.Error(),
		})
	}
	if tokenInfo == nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"success": false,
			"error":   "Token not found",
		})
	}

	teams, err := h.rbacManager.GetTokenTeams(tokenID)
	if err != nil {
		h.logger.Error().Err(err).Int64("token_id", tokenID).Msg("Failed to get token teams")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get token teams: " + err.Error(),
		})
	}

	return c.JSON(fiber.Map{
		"success": true,
		"teams":   teams,
		"count":   len(teams),
	})
}

// addTokenToTeam handles POST /api/v1/auth/tokens/:id/teams
func (h *AuthHandler) addTokenToTeam(c *fiber.Ctx) error {
	if h.rbacManager == nil {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"success": false,
			"error":   "RBAC is not enabled",
		})
	}

	// #2028: the platform token is refused before the licence check, so the
	// refusal says why. Only a parseable ID can name it; any other request
	// keeps the order it had (licence 403, then invalid ID 400).
	if id, perr := strconv.ParseInt(c.Params("id"), 10, 64); perr == nil {
		if err := h.authManager.RefuseProtectedTokenWrite(id, "added to a team"); err != nil {
			_, rerr := protectedTokenResponse(c, err)
			return rerr
		}
	}

	if !h.rbacManager.IsRBACEnabled() {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"success": false,
			"error":   "RBAC requires an enterprise license with the 'rbac' feature enabled",
		})
	}

	tokenID, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	var req auth.AddTokenToTeamRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid request body: " + err.Error(),
		})
	}

	// Verify token exists
	tokenInfo, err := h.authManager.GetTokenByID(tokenID)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get token: " + err.Error(),
		})
	}
	if tokenInfo == nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"success": false,
			"error":   "Token not found",
		})
	}

	// A token the cluster does not manage cannot join a cluster team; on an
	// ID collision the cluster would add the cluster token instead (#1630).
	if _, err := h.authManager.ResolveTokenMembershipWrite(tokenID, tokenWriteOptions(c), false); err != nil {
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNotFound) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"success": false,
				"error":   "Token not found",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get token: " + err.Error(),
		})
	}

	membership, err := h.rbacManager.AddTokenToTeam(c.UserContext(), tokenID, req.TeamID)
	if err != nil {
		status := fiber.StatusInternalServerError
		// Both stay 400 (not 404/409) to preserve the existing contract:
		// the team ID comes from the request body, and "already a member"
		// has always been reported as a bad request here.
		if errors.Is(err, auth.ErrNotFound) || errors.Is(err, auth.ErrConflict) {
			status = fiber.StatusBadRequest
		}
		return c.Status(status).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}

	return c.Status(fiber.StatusCreated).JSON(fiber.Map{
		"success":    true,
		"membership": membership,
	})
}

// removeTokenFromTeam handles DELETE /api/v1/auth/tokens/:id/teams/:team_id
func (h *AuthHandler) removeTokenFromTeam(c *fiber.Ctx) error {
	if h.rbacManager == nil {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"success": false,
			"error":   "RBAC is not enabled",
		})
	}

	// Deliberately NOT license-gated, unlike every other RBAC mutation.
	//
	// Enforcement is license-independent, so a token's grants keep applying
	// after a license lapses — correct, because the alternative is silently
	// widening every tenant on expiry. The consequence is that a token whose
	// grants deny more than intended stays denied, and every other recovery
	// route (editing the team, the role, the grants) is license-gated. That
	// left an operator on a lapsed license with no way to un-stick a tenant
	// except rotating its credential or escalating it to admin.
	//
	// Removing a membership is the one mutation that can only ever NARROW
	// RBAC's reach: the token falls back to its coarse permissions, which the
	// route middleware already gates. So it is safe to allow unlicensed, and
	// it is the escape hatch. Adding a membership stays license-gated, since
	// that grants reach rather than removing it.
	//
	// In a cluster this proposes a Raft entry like every other RBAC mutation
	// (RemoveTokenFromTeam forwards through the proposer when one is set), so
	// the removal converges across nodes rather than applying only locally.
	// That is what makes it a usable escape hatch: clustering is itself
	// license-gated, so if a license has lapsed every node is in the same
	// state, and a removal that applied on one node only would leave the
	// token still restricted everywhere else.

	tokenID, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	teamID, err := strconv.ParseInt(c.Params("team_id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid team ID",
		})
	}

	if err := h.authManager.RefuseProtectedTokenWrite(tokenID, "removed from a team"); err != nil {
		_, rerr := protectedTokenResponse(c, err) // #2028
		return rerr
	}

	// A token the cluster does not manage has memberships on this node only,
	// which the cluster cannot remove: they are removed here, under the
	// ?node= interlock of the token writes (#1630).
	res, err := h.authManager.ResolveTokenMembershipWrite(tokenID, tokenWriteOptions(c), true)
	if err == nil {
		if res.NodeLocal {
			err = h.rbacManager.RemoveTokenFromTeamLocal(c.UserContext(), tokenID, teamID)
		} else {
			err = h.rbacManager.RemoveTokenFromTeam(c.UserContext(), tokenID, teamID)
		}
	} else if errors.Is(err, auth.ErrNotFound) {
		// No token row on this node: the route has always reported the
		// missing membership, and the cluster path still decides it.
		res, err = auth.TokenWriteResult{}, h.rbacManager.RemoveTokenFromTeam(c.UserContext(), tokenID, teamID)
	}
	if err != nil {
		if handled, rerr := tokenScopeErrorResponse(c, err); handled {
			return rerr
		}
		if errors.Is(err, auth.ErrNotFound) {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"success": false,
				"error":   "Token is not a member of this team",
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}

	return c.JSON(nodeLocalSuccess(c, fiber.Map{
		"success": true,
		"message": "Token removed from team successfully",
	}, res, sameTokenElsewhere))
}

// getEffectivePermissions handles GET /api/v1/auth/tokens/:id/permissions
func (h *AuthHandler) getEffectivePermissions(c *fiber.Ctx) error {
	if h.rbacManager == nil {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"success": false,
			"error":   "RBAC is not enabled",
		})
	}

	tokenID, err := strconv.ParseInt(c.Params("id"), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid token ID",
		})
	}

	// Get token info
	tokenInfo, err := h.authManager.GetTokenByID(tokenID)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get token: " + err.Error(),
		})
	}
	if tokenInfo == nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"success": false,
			"error":   "Token not found",
		})
	}

	perms, err := h.rbacManager.GetEffectivePermissions(tokenID, tokenInfo)
	if err != nil {
		h.logger.Error().Err(err).Int64("token_id", tokenID).Msg("Failed to get effective permissions")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to get effective permissions: " + err.Error(),
		})
	}

	return c.JSON(fiber.Map{
		"success":      true,
		"permissions":  perms,
		"rbac_enabled": h.rbacManager.IsRBACEnabled(),
	})
}
