---
id: docs
name: Docs and model-facing text
mode: warning
exclude:
  - "vendor/**"
  - "**/zz_generated.deepcopy.go"
  - "config/crd/bases/**"
  - "go.sum"
---

Read "18. Docs, samples and model-facing text" in REVIEW.md at the repository
root. It explains what matters here and why. Its questions are starting points,
not a complete list: use your own judgment about what else could go wrong.

Judge whether docs, samples and MCP tool descriptions match what the code now
does. Also flag deployment- or organization-specific values in samples, docs,
tests, comments and MCP tool descriptions: real hostnames other than
example.com, localhost or public services, real bucket names, folder IDs and
account identifiers, personal or fork container registries, ticket references,
and internal team or product names. Ask for placeholders instead.

Fail when you find a Blocking or Should fix problem of this kind (see "Say how
much it matters" in REVIEW.md) that this pull request introduces or makes worse,
and you can show it: cite the file and line, the input or scenario, and the
wrong outcome, then suggest a fix. List Minor findings, and problems that
already existed and that the change leaves as they were, as notes; they do not
fail this check.

Pass when you find no such problem. Say briefly what you examined.
