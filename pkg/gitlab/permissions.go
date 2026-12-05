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

package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"
)

// membersPerPage is the page size requested from GitLab, which is also the
// largest it allows.
const membersPerPage = 100

// maxMemberPages bounds pagination, so a server that never returns a short page
// cannot keep a reconcile looping forever. 1,000 pages is 100,000 members.
var maxMemberPages = 1000

// GetProjectMembers fetches all members of a GitLab project, including
// members inherited from parent groups, via GET /projects/:id/members/all.
// Only active, approved members who can read the repository (Reporter and
// above) are included in the result.
func (c *Client) GetProjectMembers(ctx context.Context, repoURL string) ([]Permission, error) {
	logger := log.FromContext(ctx).WithValues("repoURL", repoURL)
	start := time.Now()

	projectPath, err := ProjectPathFromURL(repoURL)
	if err != nil {
		return nil, err
	}
	encodedPath := url.PathEscape(projectPath)

	var allPermissions []Permission
	page := 1

	for {
		if page > maxMemberPages {
			return nil, fmt.Errorf("GitLab returned more than %d pages of members for %s", maxMemberPages, repoURL)
		}
		endpoint := fmt.Sprintf("/projects/%s/members/all?per_page=%d&page=%d", encodedPath, membersPerPage, page)

		resp, err := c.doRequest(ctx, endpoint)
		if err != nil {
			return nil, fmt.Errorf("GitLab API request failed for %s: %w", repoURL, err)
		}

		body, err := io.ReadAll(resp.Body)
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		if err != nil {
			return nil, fmt.Errorf("failed to read GitLab API response for %s: %w", repoURL, err)
		}

		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("GitLab API returned status %d for project %s: %s",
				resp.StatusCode, repoURL, string(body))
		}

		var members []gitlabMember
		if err := json.Unmarshal(body, &members); err != nil {
			return nil, fmt.Errorf("failed to parse GitLab members response for %s: %w", repoURL, err)
		}

		if len(members) == 0 {
			break
		}

		for _, member := range members {
			role, canReadCode := accessLevelToRole(member.AccessLevel)
			// Only an active membership grants access in GitLab.
			// An empty MembershipState comes from GitLab versions without the field.
			pending := member.MembershipState != "" && member.MembershipState != "active"
			if member.State != "active" || pending || !canReadCode {
				continue
			}
			allPermissions = append(allPermissions, Permission{
				Type:  "user",
				Role:  role,
				UID:   member.Username,
				Email: member.Email,
			})
		}

		// X-Next-Page names the next page, but GitLab can leave pagination
		// headers out, so a full page also means there may be more. The loop
		// ends on a short or empty page.
		if resp.Header.Get("X-Next-Page") == "" && len(members) < membersPerPage {
			break
		}
		page++
	}

	logger.Info("project members fetched",
		"memberCount", len(allPermissions),
		"timeElapsed", time.Since(start),
	)

	return allPermissions, nil
}

// GetProjectMembersForRepo fetches a repository's members from the GitLab
// instance that hosts it, so repositories on different instances are each
// looked up on their own host. The client shares Go's default connection
// pool, so there is nothing to close.
func GetProjectMembersForRepo(ctx context.Context, token, repoURL string) ([]Permission, error) {
	baseURL, err := BaseURLFromRepoURL(repoURL)
	if err != nil {
		return nil, err
	}
	return NewClient(baseURL, token).GetProjectMembers(ctx, repoURL)
}

// ProjectPathFromURL extracts the GitLab project path from a repository URL.
// "https://gitlab.com/group/subgroup/project.git" returns "group/subgroup/project".
func ProjectPathFromURL(repoURL string) (string, error) {
	u, err := url.Parse(repoURL)
	if err != nil {
		return "", fmt.Errorf("invalid repo URL %q: %w", repoURL, err)
	}
	projectPath := strings.TrimPrefix(u.Path, "/")
	projectPath = strings.TrimSuffix(projectPath, "/")
	projectPath = strings.TrimSuffix(projectPath, ".git")
	if projectPath == "" {
		return "", fmt.Errorf("could not extract project path from URL %q", repoURL)
	}
	return projectPath, nil
}
