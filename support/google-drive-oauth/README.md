# Google Drive OAuth credential for a user account

This command creates the credential the controller needs to crawl Google Drive
as a Google user instead of a GCP service account. Run it from the repository
root with `go run ./support/google-drive-oauth`.

## Why a user account

A service account is outside your Google Workspace organization. If a Shared
Drive does not allow sharing outside the organization, none of its folders can be
shared with a service account. A user account in your organization can be shared
those folders like any colleague.

The credential is an `authorized_user` JSON file holding an OAuth client and a
refresh token, scoped to read-only Drive (`drive.readonly`). The controller's
Google libraries exchange the refresh token for short-lived access tokens on
their own, so nobody signs in again unless the token stops working.

## Before you start

- Go, at the version in the repository's `go.mod`. To run it on another machine,
  build it once with `go build -o google-drive-oauth ./support/google-drive-oauth`.
- The Google account to crawl as, usually a dedicated Workspace user, and someone
  who can sign in as it, including any second factor or single sign-on step.
- A Google Cloud project that belongs to the same Workspace organization. In it:
  1. Enable the **Google Drive API**.
  2. On the OAuth consent screen (Google Auth Platform), set the audience to
     **Internal**. Refresh tokens for an External app in Testing status expire
     after 7 days.
  3. Create an OAuth client of type **Desktop app** and download its JSON. Keep
     that file out of any repository.
  4. If your organization restricts third-party apps, ask a Workspace admin to
     mark the client ID as **Trusted**: Admin console > Security > Access and
     data control > API controls. Otherwise sign-in can be blocked, and a later
     restriction revokes the token.

## Mint the credential

Run it in your own terminal, because the sign-in step waits for you in a browser:

```bash
go run ./support/google-drive-oauth mint \
  --client-secrets /path/to/client_secret.json \
  --email drive-crawler@example.com \
  --out ~/secure/drive-crawler.json
```

1. The command prints a URL. Open it in a **private browser window on the same
   computer**: Google redirects back to `127.0.0.1` on this machine, and a normal
   window may sign in with a session you already have.
2. Sign in as the account and allow "See and download all your Google Drive files".
3. The browser shows "Done" and the command saves the file.

Before saving, the command checks that the token belongs to `--email`. If it
belongs to anyone else, the command revokes it and stops. It also:

- writes the file with mode 600, and never over an existing file;
- refuses to write inside a git work tree unless git ignores the path;
- never prints the authorization code, access token, refresh token or client
  secret.

The saved file is a live credential: anyone holding it can read whatever the
account can see in Drive. Keep it out of git, chat and tickets, and delete your
copy once it is stored.

## Check it later

```bash
go run ./support/google-drive-oauth verify \
  --credentials ~/secure/drive-crawler.json \
  --email drive-crawler@example.com
```

`verify` exchanges the refresh token for an access token and reports which
account it belongs to. "The token no longer works" means Google answered
`invalid_grant`; see [When to mint again](#when-to-mint-again).

## Test a Shared Drive folder

Add `--test-folder` to `mint` or `verify`, with a folder URL or ID. Pick a folder
that has at least one file directly inside it, shared with the account:

```bash
go run ./support/google-drive-oauth verify \
  --credentials ~/secure/drive-crawler.json \
  --test-folder 'https://drive.google.com/drive/folders/<folder-id>'
```

It reports:

- whether the folder is reachable, and whether it is in a Shared Drive;
- whether the account may list a file's permissions, which the controller needs
  to record who may read each document;
- the account's own role on that file, and whether its permissions run past one
  page.

If listing permissions fails with 403, share the folder with a higher role, for
example Contributor instead of Viewer, and run `verify` again. The role that
works is the one folder owners should grant.

## Use it with the controller

Share the folders to crawl with the account, then choose one of these setups.

**One account for many pipelines.** Declare it in ControllerConfig and keep the
credential in the Secret that ControllerConfig's `spec.secretRef` names:

```yaml
# ControllerConfig
spec:
  googleDriveConfig:
    workspaceUser:
      email: drive-crawler@example.com
```

```bash
# Adds GOOGLE_DRIVE_WORKSPACE_USER_JSON to the controller Secret.
kubectl -n <namespace> patch secret <controller-secret> --type merge -p \
  "{\"data\":{\"GOOGLE_DRIVE_WORKSPACE_USER_JSON\":\"$(base64 < ~/secure/drive-crawler.json | tr -d '\n')\"}}"
```

That command puts the encoded credential on its command line. If you manage
Secrets another way, add the file's contents under the same key with that tool.

Then point each pipeline's Drive crawl at the account:

```yaml
sourceCrawlerConfig:
  type: googleDrive
  googleDriveConfig:
    folders:
      - url: "https://drive.google.com/drive/folders/<folder-id>"
    credentialsFrom: controllerWorkspaceUser
```

The ControllerConfig condition `GoogleDriveWorkspaceUserReady` reports whether the
controller accepted the credential:

| Reason               | Meaning                                                                       |
| -------------------- | ----------------------------------------------------------------------------- |
| `Verified`           | Google accepts the credential and it belongs to the declared address.         |
| `CredentialMissing`  | The Secret has no `GOOGLE_DRIVE_WORKSPACE_USER_JSON`, or it is empty.         |
| `CredentialInvalid`  | The value is not an `authorized_user` credential.                             |
| `AccountMismatch`    | The token belongs to another account than `email`.                            |
| `TokenRejected`      | Google no longer accepts the token. Mint a new one.                           |
| `VerificationFailed` | The check could not finish, for example Drive was unreachable. It is retried. |

**One account for one pipeline.** Store the file in the pipeline's own Secret
under `SOURCE_GOOGLE_DRIVE_WORKSPACE_USER_JSON`, and leave `credentialsFrom` at its
default, `pipelineSecret`. That Secret must not also hold
`SOURCE_GOOGLE_DRIVE_SERVICE_ACCOUNT_JSON`: a crawl refuses to choose between two
credentials.

Drive search in the MCP server uses the same credential as the pipeline's crawler.

## When to mint again

Google stops honouring a refresh token when:

- the account removes the app, or an admin restricts it;
- the token goes unused for six months;
- the account is suspended or deleted;
- more than 100 refresh tokens exist for the same account and OAuth client, in
  which case the oldest stops working.

Changing the account's password does not revoke a Drive-only token.

To mint again, run `mint` with a new `--out` path and replace the value in the
Secret. The controller notices the Secret change, so it needs no restart.

To revoke a leaked token, sign in as the account, open
[myaccount.google.com/connections](https://myaccount.google.com/connections) and
remove the app. That revokes every token the app holds for the account; then
mint a new one.

## Troubleshooting

| Symptom                                                       | Cause and fix                                                                                       |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| "Access blocked", "app is blocked" or `admin_policy_enforced` | The app is not trusted, or its audience is not Internal. See [Before you start](#before-you-start). |
| `is a Web application client` or `redirect_uri_mismatch`      | The OAuth client is not of type Desktop app. Create one that is.                                    |
| `signed in as ..., not ...`                                   | The window reused another signed-in session. Use a fresh private window.                            |
| `timed out waiting for the browser`                           | Sign-in took longer than 5 minutes. Pass `--timeout 10m`.                                           |
| `folder reachable: no`                                        | The folder is not shared with the account, or the URL is wrong.                                     |
| `the token no longer works`                                   | Google answered `invalid_grant`. See [When to mint again](#when-to-mint-again).                     |

## Tests

`make test` runs them with the rest of the repository's tests. They cover the
loopback redirect, including a forged state and a refused consent, the sign-in
URL, token checks, revoking a token minted for the wrong account, the Shared
Drive check against a stand-in Drive API, and the output path guards.
