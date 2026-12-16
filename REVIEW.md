# Reviewing changes

This file describes what a good review of this repository looks for. It is written
for people and for AI reviewers alike: CodeRabbit reads it on every pull request,
and Claude Code's `/code-review` reads it locally. See
[docs/code-review.md](docs/code-review.md) for how that wiring works.

How we write code lives in [.claude/CLAUDE.md](.claude/CLAUDE.md) and
[.claude/rules/](.claude/rules/). This file links to those conventions rather than
restating them. It says what to pay attention to when judging a change, and why.

## How to use this file

The angles below are ordered by how much damage a miss tends to cause. Each one
says what we care about and why, then lists questions that have surfaced real
problems in this codebase before. They are starting points, not a checklist.
Follow the evidence wherever it leads, skip what does not apply, and report a
problem even if no angle mentions it.

A few habits make a review useful:

- **Show the failure.** Trace a concrete scenario through the actual code path:
  the input, the branch it takes, and the wrong result. Cite `file:line`. Back the
  claim with a test, a reproduction or a link to the authoritative doc or sibling
  code when you can, and say plainly what you could not verify.
- **Separate what the change introduces from what it inherits.** A bug the change
  adds or makes worse belongs in this review. A pre-existing one belongs in its own
  issue or pull request, unless the change cannot be correct without fixing it.
- **Say how much it matters.** Use three levels:
  - *Blocking*: wrong data, lost data, a security hole, or broken behaviour on
    merge.
  - *Should fix*: a real defect or convention break that can be fixed in this pull
    request.
  - *Minor*: worth doing, harmless to defer.

  In Claude Code's `/code-review` terms, Blocking and Should fix defects are
  *Important* and convention breaks are *Nit*. In CodeRabbit's terms, Critical and
  Major are Blocking, Minor is Should fix, and Trivial and Info are Minor.
- **Propose the fix.** One line on what is wrong, then what you would change.
  Suggested code should be complete and pass `make lint` and `make test`.
- **Defer on purpose.** Improvements that should not block the merge go to a
  tracked follow-up rather than being dropped or argued indefinitely.
- **On re-review, close the loop.** Check each open thread against the latest
  commit and say whether it is fixed, partly addressed or still open. Treat a
  previously fixed problem that comes back as blocking.

### Leave to the tools

CI enforces these on every pull request, so do not spend review attention on them
unless the tool itself is being weakened:

- formatting, vet and lint findings: `make lint` (`.golangci.yml`, `.yamllint`)
- unit and end-to-end tests passing: the workflows in `.github/workflows/`

Secret scanners also run (CodeRabbit's `gitleaks`, and the optional pre-commit
hooks), but nothing in CI blocks on them, so keep looking for secrets yourself.

Do not review generated or vendored files (`vendor/`, `zz_generated.deepcopy.go`,
`config/crd/bases/`, `go.sum`) beyond checking that they were regenerated rather
than edited by hand.

## 1. Does it solve the problem

A change earns its merge by doing what its pull request and linked issue set out
to do, for every input the API accepts, not only the example the author tried.
Shapes the code cannot handle should be rejected loudly rather than producing a
quietly wrong result.

- Does the change do what the description and linked issue ask? Is anything asked
  for missing? Does it match what was already agreed in an earlier discussion or
  design, and if it departs from that, does it say why?
- Does it hold for every configuration validation allows: several source stages,
  none at all, spec order that differs from dependency order, non-default
  providers, endpoints or regions?
- Does it only work because of a current enum value, default or ordering? Would a
  new value drop data instead of failing?
- Do counts, totals and states mean what they say? Are joins and aggregations one
  row per entity, pagination deterministic, and only real items counted?
- Can derived keys, names or hashes collide for different inputs and end up
  sharing state?

## 2. Failure paths and silent data loss

This system moves critical data, and the most damaging bugs live on the paths
where something goes wrong. Trace each failure branch to its end state.

- When a step fails midway, is completed work kept? Does every give-up branch do
  the same bookkeeping as success (record written, status updated, attempts
  bounded)?
- Can a failure be stored or reported as success: an empty file, a `Ready`
  condition, a skipped item whose only trace is a log line?
- Can a retry run forever, or can a retry or fan-out strategy cause the failure it
  is retrying?
- Are slots, task ownership and counters released exactly once, and only when the
  work really finished? What happens to them after a restart?
- Does one bad item sink the good ones, or does a systemic fault (every input
  rejected) pass as a quiet empty result?
- Can a failure marker be mistaken downstream for real output, or overwrite good
  output?

## 3. Blast radius

A change can be correct on its own and still break a downstream reader, a sibling
feature or an existing deployment. These findings are rarer than most, but they
are usually the ones that block a merge.

- Does data written by one stage reach the next? Does the watch or predicate that
  wakes the downstream controller fire for it?
- Do existing readers, queries and tools still behave when they meet new record
  types, new fields or a changed layout?
- Does the change rely on a contract with something outside this repository (a
  schema, a column, a status string, a positional pairing)? Is that contract
  written down, and has the author confirmed the other side?
- What happens to objects and data written by older versions? Is there a fallback
  or a backfill, and does an "unchanged, skip" fast path leave old data behind?
- Does a changed default alter cost or behaviour for users who did nothing?

## 4. Security and untrusted input

The project handles sensitive data and runs in environments we do not control.
Look for every path where internals, credentials or user content can escape, and
every place where outside input can steer behaviour or exhaust resources.

- Can a raw error (hosts, URLs, account details, echoed user content) reach an API
  response, an MCP tool result, CR status or a stored record that users read?
  Logs are not a free pass either: unbounded upstream bodies or user content in
  logs are a leak and a flood.
- Are user-supplied values validated or escaped before they become SQL
  identifiers, LIKE patterns, URLs, file or storage paths? Can a crafted name
  reach another pipeline's data?
- Is every new grant needed? RBAC stays namespace-scoped and minimal, and
  destructive operations are guarded and never on by default.
- Do new entry points run the same authorization as existing ones, before they
  resolve the resource? Are credentials revoked fully on failure or removal?
- Is everything driven by outside data bounded (response size, memory against pod
  limits, fan-out, retries) and does it honour context cancellation? Is data read
  back from storage treated as untrusted?
- Does the diff, a commit message or the pull request description add
  credentials, internal hostnames or URLs, or company-specific information?
- Do `Dockerfile*` and `.github/workflows/**` changes keep secrets out of build
  args and logs, pin actions, and use the narrowest permissions?

## 5. Controllers and Kubernetes conventions

Reconcilers must be level-triggered, idempotent and convergent. The details are
in [.claude/rules/controllers.md](.claude/rules/controllers.md); the questions
below are where changes most often go wrong.

- Do watches and predicates fire for every event the controller depends on:
  upstream stage writes, referenced Secrets, deletion, parent changes? Could a
  filter drop one silently?
- Does reconcile converge on updates and removals as well as creation, without
  recreating external objects on every pass?
- Does every create path have a cleanup path, through owner references or a
  project-namespaced finalizer?
- Is state observed from the real system rather than inferred from a local field?
  Does it converge when dependencies arrive late or out of order?
- Are status writes conflict-safe patches with the error recorded on the CR, and
  is skip logic kept out of `Reconcile()`?

## 6. API design

CRDs are a published contract that people write by hand and that is hard to change
later. Fields should be minimal and able to grow, and invalid specs should be
refused at admission rather than failing at reconcile. See
[.claude/rules/api-types.md](.claude/rules/api-types.md).

- Is each new field needed, not redundant with another, of the right type, and
  something a user naturally knows rather than an internal detail?
- Are collections lists of named subobjects with merge keys, so the schema can
  grow?
- Can markers or CEL enforce the constraint at admission? Conversely, does
  controller code re-check what admission already guarantees? Is each validation
  backed by a real rule rather than an assumed convention?
- Does a field's doc promise something the code does not enforce, or hide what the
  value is really used for (for example, a storage path)?
- When `api/v1alpha1/` changes, do the CRDs in `config/crd/bases/` and
  `zz_generated.deepcopy.go` change with it? Nothing in CI catches a forgotten
  `make manifests generate`.
- Do names, enums, print columns and samples follow the other CRDs?

## 7. Architecture and placement

Code that lives in the layer that owns its context stays testable and keeps
package boundaries meaningful. The layout is described under "Architecture" in
`.claude/CLAUDE.md`.

- Is the logic in the package that owns the context, or does it have to re-infer
  state it lost on the way?
- Has a generic package learned about one use case, product or vendor?
- Are shared clients created once with a clear lifecycle, rather than rebuilt on
  every reconcile or cached with no owner?
- Will the next variant plug in through an existing interface, or does this add a
  branch that grows with every variant?
- Does a change that does not fit this structure say so and explain why?

## 8. Scope and necessity

The question asked most often in review here is "why is this needed?". A pull
request should do one thing with the least code, and every speculative field,
helper or file is something more to maintain.

- Does each new type, field, file, flag or CI job earn its place now, or is it for
  a feature that has not landed?
- Is it rebuilding something the platform already gives us: owner references
  instead of a finalizer, the work queue's backoff instead of a retry loop, admission
  validation instead of controller checks?
- Is anything unrelated to the stated purpose riding along (refactors, a rework of
  a neighbouring subsystem, large generated diffs) that should be its own pull
  request?
- Does it overlap an open pull request or parallel work? Check the related pull
  requests before reviewing in depth.
- Is anything left unused: dead branches, stale TODOs, leftover debugging?

## 9. Reuse and consistency

Parallel copies drift, and the next fix then has to be applied by hand in several
places.

- Does the codebase, or a maintained upstream library, already do this?
- Is the same computation now in two places with slightly different details, so
  the two can disagree?
- Are values that must match elsewhere (status strings, source types, secret keys)
  built from shared constants, with a test pinning them where they cross packages?
- Does a new source or stage go through the shared flow and interface, and follow
  the patterns `main` uses today rather than ones it has since replaced?

## 10. Efficiency

Reconcilers and MCP tools run constantly against external services, so waste
compounds into cost, latency and rate limits.

- Are there redundant external calls, repeated decodes of the same bytes, or list
  calls on every reconcile that a cache or an existing lookup would cover?
- Does cost grow with input in a way that matters at real sizes (items times pages,
  regions times area)? If performance is the point of the change, is there a
  measurement?
- For MCP tools, is the response sized for a model's context? A larger default is
  a cost every existing caller pays.

## 11. Go and error handling

Errors are how the system tells callers and operators what went wrong, so they
must be checked, carry context, stay matchable and be classified by what they
actually say. The conventions are in `.claude/CLAUDE.md` under "Error Handling"
and "Go Style".

- Is any error dropped, discarded or hidden inside an `if err == nil` branch? If
  so, does the same pattern appear elsewhere in the change?
- Is the classification right: retryable or not, the caller's fault or ours, this
  item or the whole request? Do HTTP status codes say who is at fault?
- Do fallbacks and retries trigger only for the error they exist for, and keep the
  original cause?
- Are resources released on every exit path, nested optional pointers checked, and
  typed errors kept rather than flattened to strings?
- Is the code plain to step through, without indirection that neither shortens nor
  abstracts anything?

## 12. Naming

Names are the first documentation a reader sees. The conventions are in
`.claude/CLAUDE.md` under "Naming".

- Does the name describe what the thing does now? A getter that creates, or a type
  whose scope has outgrown its name, should be renamed.
- Do config and secret keys say which component and purpose they serve?
- After a rename, do comments, files, samples and docs still match?

## 13. Tests

Tests are how this project keeps critical data paths from regressing. A test
counts only if it covers the logic that matters and would fail if that logic
broke. See [.claude/rules/tests.md](.claude/rules/tests.md).

- Is the core logic tested directly (query builders, handlers, tools, branching
  helpers), not only the trivial pure functions around it?
- Does each fixed bug come with a test that fails without the fix? Does each error
  path assert the specific error or status?
- Would the test fail if the code were wrong? Watch for assertions on objects the
  code never touched, fixtures too uniform to catch an offset, and negative-only
  checks.
- Does behaviour that grants access or changes an external system have end-to-end
  coverage for both sides: allowed access works, denied access is denied, removal
  revokes?
- Are tests stable: no sleeps, no shared ports, nothing commented out, and no drop
  in coverage when code moves?

## 14. Docs, samples and model-facing text

Docs, samples, tool descriptions and comments are read by people and by models
that repeat them to users. They must match what the code does.

- Do docs and samples reflect the new behaviour with realistic, complete usage? Are
  statements this change makes wrong corrected?
- Do new tools and endpoints document their inputs, outputs, auth and limits as
  well as the existing ones do?
- Does a tool's description or summary match its payload, in the same units? Does
  an error message steer a model to a sensible next step rather than a dead end?
- Are upgrade effects that operators need to know about called out?
- Is there a short comment wherever the reason for the code is not obvious, and
  none where the code already says it?

## 15. Operability and portability

This is an open source operator that others deploy in environments we cannot see.
A change has to ship what it needs to run, configure itself explicitly, and be
debuggable from the outside.

- Does the code assume one organisation's environment names, prefixes or values
  that should come from configuration?
- Are features switched by explicit configuration that is validated at startup,
  rather than by whether an environment variable happens to exist?
- Is everything needed to run included: manifests, image builds, realistic resource
  sizes, `make` targets that do one job with correct prerequisites? Does it follow
  the kubebuilder scaffolding's workflows rather than working around them?
- Can an operator debug it from logs and status alone: identifiers on skip and retry
  paths, expected conditions at info level, no log floods?
