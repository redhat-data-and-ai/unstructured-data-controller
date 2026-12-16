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

package filestatus

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCheckStatusFilter(t *testing.T) {
	for _, status := range []string{"", "succeeded", "failed", "inaccessible", "deleted", "skipped"} {
		assert.NoError(t, CheckStatusFilter(status), "status %q", status)
	}

	for _, status := range []string{"in_progress", "not_reached", "faild"} {
		assert.EqualError(t, CheckStatusFilter(status),
			`invalid status "`+status+`": use succeeded, failed, inaccessible, deleted or skipped`)
	}
}
