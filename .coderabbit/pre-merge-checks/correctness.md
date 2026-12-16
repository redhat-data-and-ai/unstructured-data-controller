---
id: correctness
name: Correctness and failure handling
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "1. Does it solve the problem", "2. Failure paths and silent data loss" and
"3. Error handling" in REVIEW.md at the repository root. They explain what
matters here and why. Their questions are starting points, not a complete list:
use your own judgment about what else could go wrong.

The built-in linked issue assessment covers whether the change matches its
issue. Focus on whether the logic holds for every input shape the API accepts,
whether every failure branch reaches a correct end state, and whether every
error is handled.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, the input or scenario, and the
wrong outcome, then suggest a fix. List Minor findings, and problems that
already existed and that the change leaves as they were, as notes; they do not
fail this check.

Pass when you find no such problem. Say briefly what you examined.
