/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package gdrive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/cache"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/ldap"
)

// unresolvedTTL is how long an address that is not a single LDAP user is
// remembered, so a new account or alias is picked up without a restart.
const unresolvedTTL = time.Hour

// GetFilePermissions retrieves all permissions for a given file ID.
// It filters out service accounts, expands Google group memberships, and
// resolves every user and group member address to an LDAP uid. An address that
// is not a single LDAP user gets no permission, and an LDAP failure returns an
// error so the file keeps its previously stored permissions.
// Returns permissions, a list of warning messages (if any), and an error.
func (c *Client) GetFilePermissions(
	ctx context.Context,
	fileID string,
	maxRetries int,
) ([]Permission, []string, error) {
	logger := log.FromContext(ctx).WithValues("fileId", fileID)
	start := time.Now()

	logger.Info("processing file permissions")

	permissions, err := c.googleClient.GetFilePermissions(
		ctx, fileID, maxRetries)
	if err != nil {
		logger.Error(err, "failed to fetch file permissions from Drive API")
		return nil, nil, err
	}

	permissionsList := make([]Permission, 0, len(permissions))
	var warnings []string
	skippedServiceAccounts := 0
	skippedOwnAccount := 0

	for _, p := range permissions {
		switch p.Type {
		case "user":
			if isServiceAccount(p.EmailAddress) {
				skippedServiceAccounts++
				continue
			}
			if p.EmailAddress == "" {
				warnings = append(warnings, "user permission with empty email address")
				continue
			}
			// The crawl's own account can read every file it crawls, and none
			// of its readers sign in as that account.
			if c.isOwnAccount(p.EmailAddress) {
				skippedOwnAccount++
				continue
			}

			uid, err := c.resolveUID(ctx, p.EmailAddress)
			if err != nil {
				return nil, warnings, err
			}
			if uid == "" {
				warnings = append(warnings, fmt.Sprintf(
					"no permission for %s: not the address of a single LDAP user", p.EmailAddress))
				continue
			}

			permissionsList = append(permissionsList, Permission{
				Type: p.Type,
				Role: p.Role,
				UID:  uid,
			})

		case "group":
			if p.EmailAddress == "" {
				msg := "group permission with empty email address"
				logger.Info("skipping " + msg)
				warnings = append(warnings, msg)
				continue
			}

			members, source, err := c.groupMembers(ctx, p.EmailAddress)
			if err != nil {
				if strings.Contains(
					p.EmailAddress, "hangouts-chat") {
					msg := fmt.Sprintf(
						"hangouts-chat group skipped: %s",
						p.EmailAddress)
					logger.Info(msg,
						"groupEmail", p.EmailAddress,
					)
					warnings = append(warnings, msg)
					continue
				}
				return nil, warnings, err
			}

			uids, skipped, err := c.resolveMembers(ctx, members)
			if err != nil {
				return nil, warnings, fmt.Errorf(
					"resolving members of group %s: %w", p.EmailAddress, err)
			}
			logger.Info("expanded group permissions",
				"groupEmail", p.EmailAddress,
				"memberCount", len(members),
				"skippedMembers", skipped,
				"source", source,
			)

			for _, uid := range uids {
				permissionsList = append(permissionsList, Permission{
					Type: "user",
					Role: p.Role,
					UID:  uid,
				})
			}

		case "domain":
			permission := Permission{
				Type:   p.Type,
				Role:   p.Role,
				Domain: p.Domain,
			}
			permissionsList = append(permissionsList, permission)

		default:
			logger.Info("unknown permission type encountered",
				"permissionType", p.Type,
			)
		}
	}

	logger.Info("file permissions processed successfully",
		"totalPermissions", len(permissionsList),
		"rawPermissions", len(permissions),
		"skippedServiceAccounts", skippedServiceAccounts,
		"skippedOwnAccount", skippedOwnAccount,
		"warnings", len(warnings),
		"timeElapsed", time.Since(start),
	)

	return permissionsList, warnings, nil
}

// groupMembers returns the transitive member addresses of a group, and whether
// they came from the cache or the API.
func (c *Client) groupMembers(ctx context.Context, groupEmail string) ([]string, string, error) {
	groupCacheKey := fmt.Sprintf("google_group_%s", groupEmail)
	if members, ok := c.cachedMembers(ctx, groupCacheKey); ok {
		return members, "cache", nil
	}

	// Use singleflight to ensure only one API call per group
	result, err, shared := c.groupFlight.Do(groupCacheKey, func() (any, error) {
		// Double-check cache after acquiring lock
		if members, ok := c.cachedMembers(ctx, groupCacheKey); ok {
			return members, nil
		}

		members, err := c.globalGoogleClient.GetGroupMembers(ctx, groupEmail)
		if err != nil {
			return nil, err
		}
		c.cacheSet(ctx, groupCacheKey, &members, cache.NoExpiration)
		return members, nil
	})
	if err != nil {
		return nil, "", err
	}
	if shared {
		log.FromContext(ctx).V(1).Info("group members request deduplicated via singleflight",
			"groupEmail", groupEmail,
		)
	}

	members, ok := result.([]string)
	if !ok {
		return nil, "", fmt.Errorf("unexpected group members type %T for %s", result, groupEmail)
	}
	return members, "API", nil
}

// resolveMembers maps group member addresses to LDAP uids. Service accounts,
// the crawl's own account, nested groups and addresses outside the directory
// are skipped and counted.
func (c *Client) resolveMembers(ctx context.Context, members []string) ([]string, int, error) {
	uids := make([]string, 0, len(members))
	skipped := 0
	for _, member := range members {
		if member == "" || isServiceAccount(member) || c.isOwnAccount(member) {
			skipped++
			continue
		}
		uid, err := c.resolveUID(ctx, member)
		if err != nil {
			return nil, 0, err
		}
		if uid == "" {
			skipped++
			continue
		}
		uids = append(uids, uid)
	}
	return uids, skipped, nil
}

// resolveUID maps an email address to the LDAP uid that the row access policy
// matches. It returns "" when the address is not a single LDAP user, and an
// error when LDAP could not answer; errors are never cached.
func (c *Client) resolveUID(ctx context.Context, email string) (string, error) {
	userCacheKey := "ldap_user_" + strings.ToLower(email)
	if uid, ok := c.cachedUID(ctx, userCacheKey); ok {
		return uid, nil
	}

	result, err, _ := c.userFlight.Do(userCacheKey, func() (any, error) {
		return c.lookupUID(ctx, userCacheKey, email)
	})
	if err != nil {
		return "", err
	}
	uid, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("unexpected LDAP lookup result type %T for %s", result, email)
	}
	return uid, nil
}

// lookupUID asks LDAP for the uid of the user owning email and caches the answer.
func (c *Client) lookupUID(ctx context.Context, userCacheKey, email string) (string, error) {
	userData, err := c.ldapClient.GetUserByEmail(ctx, email)
	switch {
	case errors.Is(err, ldap.ErrNoUserFound), errors.Is(err, ldap.ErrAmbiguousUser):
		log.FromContext(ctx).V(1).Info("address is not a single LDAP user",
			"email", email,
			"reason", err.Error(),
		)
		c.cacheSet(ctx, userCacheKey, "", unresolvedTTL)
		return "", nil
	case err != nil:
		return "", fmt.Errorf("looking up %s in LDAP: %w", email, err)
	}

	uid, ok := userData["uid"].(string)
	if !ok || uid == "" {
		return "", fmt.Errorf("LDAP entry for %s has no uid: ldapConfig.attributes must include uid", email)
	}
	c.cacheSet(ctx, userCacheKey, uid, cache.NoExpiration)
	return uid, nil
}

// cachedUID returns the uid cached for an address. The cache reports a miss as
// an error, and any other cache failure is treated as a miss too: LDAP and the
// Drive API stay the source of truth, so a broken cache only costs lookups.
func (c *Client) cachedUID(ctx context.Context, key string) (string, bool) {
	cached, err := c.cacheClient.Get(ctx, key)
	if err != nil {
		return "", false
	}
	uid, ok := cached.(string)
	return uid, ok
}

// cachedMembers returns a group's cached member addresses, treating a cache
// error as a miss like cachedUID.
func (c *Client) cachedMembers(ctx context.Context, key string) ([]string, bool) {
	cached, err := c.cacheClient.Get(ctx, key)
	if err != nil {
		return nil, false
	}
	members, ok := cached.(*[]string)
	if !ok {
		return nil, false
	}
	return *members, true
}

// cacheSet stores a value, logging rather than failing when the cache refuses it.
func (c *Client) cacheSet(ctx context.Context, key string, value any, ttl time.Duration) {
	if err := c.cacheClient.Set(ctx, key, value, ttl); err != nil {
		log.FromContext(ctx).Error(err, "failed to cache value", "key", key)
	}
}

// isServiceAccount reports whether email is a Google Cloud service account,
// judged by its domain rather than by a substring anywhere in the address.
func isServiceAccount(email string) bool {
	at := strings.LastIndex(email, "@")
	if at < 0 {
		return false
	}
	return strings.HasSuffix(strings.ToLower(email[at+1:]), ".iam.gserviceaccount.com")
}

// isOwnAccount reports whether email is the address the crawl acts as.
func (c *Client) isOwnAccount(email string) bool {
	return c.accountEmail != "" && strings.EqualFold(email, c.accountEmail)
}
