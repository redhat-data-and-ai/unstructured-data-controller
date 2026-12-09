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

package v1alpha1

import "unicode/utf8"

// maxConditionMessageBytes stays well under the 32768 characters the API allows
// a condition message: an error can carry a whole HTTP response body, and a
// status update the API rejects leaves the condition stale.
const maxConditionMessageBytes = 4096

const truncatedMarker = " ... (truncated)"

// BoundConditionMessage returns message cut to at most maxConditionMessageBytes
// on a UTF-8 boundary, ending in a marker when it was cut.
func BoundConditionMessage(message string) string {
	if len(message) <= maxConditionMessageBytes {
		return message
	}
	cut := maxConditionMessageBytes - len(truncatedMarker)
	for cut > 0 && !utf8.RuneStart(message[cut]) {
		cut--
	}
	return message[:cut] + truncatedMarker
}
