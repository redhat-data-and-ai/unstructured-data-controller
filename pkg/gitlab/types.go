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

// Permission represents a resolved GitLab project member's access.
type Permission struct {
	Type  string `json:"type"`            // always "user" for GitLab members
	Role  string `json:"role"`            // reporter, developer, maintainer, owner
	UID   string `json:"uid"`             // GitLab username
	Email string `json:"email,omitempty"` // only available with admin-scoped tokens
}

// gitlabMember represents a single entry from the GitLab Members API response.
type gitlabMember struct {
	ID          int    `json:"id"`
	Username    string `json:"username"`
	Name        string `json:"name"`
	State       string `json:"state"`
	AccessLevel int    `json:"access_level"`
	Email       string `json:"email,omitempty"`
	// MembershipState is "active" when the membership grants access; GitLab's
	// other membership state, awaiting, grants none. Older GitLab versions leave
	// it out.
	MembershipState string `json:"membership_state,omitempty"`
}

// codeReaderRoles maps the GitLab access levels that can read a private
// project's repository to role names.
// https://docs.gitlab.com/user/permissions/
var codeReaderRoles = map[int]string{
	20: "reporter",
	30: "developer",
	40: "maintainer",
	50: "owner",
}

// accessLevelToRole returns the role for a member who can read the
// repository, and false for every other level: Minimal Access (5), Guest
// (10), Planner (15) and any level GitLab adds later. Leaving those out
// keeps a member from reading in Snowflake what GitLab hides from them.
func accessLevelToRole(level int) (string, bool) {
	role, ok := codeReaderRoles[level]
	return role, ok
}
