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

package google

import (
	"slices"
	"testing"

	cloudidentity "google.golang.org/api/cloudidentity/v1"
)

func TestGetMembersFromMemberRelationKeepsFullAddresses(t *testing.T) {
	relations := []*cloudidentity.MemberRelation{
		{PreferredMemberKey: []*cloudidentity.EntityKey{{Id: "jdoe@example.com"}}},
		// The domain is what tells an outsider apart from a directory user of
		// the same name, so it must survive.
		{PreferredMemberKey: []*cloudidentity.EntityKey{{Id: "jdoe@other.example"}}},
		{PreferredMemberKey: nil},
	}

	got := getMembersFromMemberRelation(relations)
	want := []string{"jdoe@example.com", "jdoe@other.example"}
	if !slices.Equal(got, want) {
		t.Errorf("getMembersFromMemberRelation() = %q, want %q", got, want)
	}
}
