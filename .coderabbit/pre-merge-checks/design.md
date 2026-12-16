---
id: design
name: Design and code structure
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "8. Architecture and design", "9. Code structure and placement" and "11.
Reuse and consistency" in REVIEW.md at the repository root. They explain what
matters here and why. Their questions are starting points, not a complete list:
use your own judgment about what else could go wrong.

Judge whether the change keeps stages loosely coupled and grows by extension
rather than special cases, whether each piece lives where it belongs, and
whether it duplicates something that already exists.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, then name the cost: the next
variant or stage that would need another special case, the coupling it adds, or
the package where the code belongs. List Minor findings, and problems that
already existed and that the change leaves as they were, as notes; they do not
fail this check.

Pass when you find no such problem. Say briefly what you examined.
