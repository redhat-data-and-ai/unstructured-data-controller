---
id: tests
name: Tests
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "15. Tests" in REVIEW.md at the repository root. It explains what matters
here and why. Its questions are starting points, not a complete list: use your
own judgment about what else could go wrong.

Judge three things: whether the change is tested at the right level (unit,
envtest or end to end) and any needed end-to-end test is present; whether each
test would fail if the logic it covers broke, rather than existing for coverage;
and whether the error paths and edge cases that matter are covered.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, name the scenario that is untested
or the test that would still pass if the code were wrong, and suggest the test
to add or change. List Minor findings, and problems that already existed and
that the change leaves as they were, as notes; they do not fail this check.

Pass when you find no such problem. Say briefly what you examined.
