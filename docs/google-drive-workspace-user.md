# Crawl Google Drive as a Workspace user

A Google Drive crawl acts as a GCP service account by default. This guide sets one
up to act as a Google Workspace user instead: an account in your organization that
signs in once to grant read-only Drive access.

## Why a user account

A service account is outside your Google Workspace organization. If a Shared Drive
does not allow sharing outside the organization, none of its folders can be shared
with a service account. A user account in your organization can be shared those
folders like any colleague.

The credential is an `authorized_user` JSON file holding an OAuth client and a
refresh token, scoped to read-only Drive (`drive.readonly`). The controller
exchanges the refresh token for short-lived access tokens on its own, so nobody
signs in again unless the token stops working.

Use an account that no person signs in as: crawls leave the crawl account out of
every file's readers.

## Before you start

- The Google account to crawl as, and someone who can sign in as it, including any
  second factor or single sign-on step.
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
- [`oauth2l`](https://github.com/google/oauth2l), Google's OAuth command-line
  tool, and [`jq`](https://jqlang.org/):

  ```bash
  go install github.com/google/oauth2l@v1.3.6
  ```

## Mint the credential

Run this in your own terminal. It prints a URL: open it in a **private browser
window**, so the sign-in cannot reuse a session you already have, sign in as the
account, and allow "See and download all your Google Drive files".

```bash
(
  set -o pipefail
  mkdir -p -m 700 ~/secure
  out=$(mktemp ~/secure/drive-crawler.XXXXXX) || exit 1
  oauth2l fetch --credentials ~/path/to/client_secret.json --scope drive.readonly \
      --output_format refresh_token --cache "" --disableAutoOpenConsentPage \
      --consentPageInteractionTimeout 10 --consentPageInteractionTimeoutUnits minutes \
    | awk '/^\{/ { print; next } { print > "/dev/stderr"; fflush("/dev/stderr") }' \
    | jq -ce 'select(.type == "authorized_user" and .client_id and .client_secret and .refresh_token)
              | {type, client_id, client_secret, refresh_token}' \
    > "$out" || { rm -f -- "$out"; exit 1; }
  echo "saved $out" >&2
)
```

- `--cache ""` is required. Without it, `oauth2l` keeps the client secret and the
  refresh token in `~/.oauth2l`.
- `oauth2l` prints its prompts on standard output next to the credential, so `awk`
  moves every line but the JSON to standard error.
- `jq` keeps exactly the four fields the controller reads, and fails if any is
  missing.
- `mktemp` creates a new file that only you can read, so a run never touches an
  existing credential, and a failed run removes only the file it created.

The command prints the path it saved, written `<credential-file>` below.

The saved file is a live credential: anyone holding it can read whatever the
account can see in Drive. Keep it out of git, chat and tickets, and delete your
copy once it is stored.

To see which account the token belongs to before storing it:

```bash
oauth2l curl --credentials <credential-file> \
  --scope drive.readonly --cache "" \
  --url 'https://www.googleapis.com/drive/v3/about?fields=user(emailAddress)'
```

If it is the wrong account, delete the file and mint again from a fresh private
window. Read [Revoking a token](#revoking-a-token) before revoking it.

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
kubectl -n <namespace> get secret <controller-secret> -o json \
  | jq --rawfile credential <credential-file> \
      '.data.GOOGLE_DRIVE_WORKSPACE_USER_JSON = ($credential | @base64)' \
  | kubectl replace -f -
```

This keeps the credential off the command line. It uses `replace` rather than
`apply`, which would copy the whole Secret into an annotation. If you manage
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

```bash
kubectl -n <namespace> get controllerconfig controllerconfig \
  -o jsonpath='{.status.conditions[?(@.type=="GoogleDriveWorkspaceUserReady")].reason}'
```

| Reason               | Meaning                                                                       |
| -------------------- | ----------------------------------------------------------------------------- |
| `Verified`           | Google accepts the credential and it belongs to the declared address.         |
| `CredentialMissing`  | The Secret has no `GOOGLE_DRIVE_WORKSPACE_USER_JSON`, or it is empty.         |
| `CredentialInvalid`  | The value is not an `authorized_user` credential.                             |
| `AccountMismatch`    | The token belongs to another account than `email`.                            |
| `TokenRejected`      | Google no longer accepts the token. Mint a new one.                           |
| `VerificationFailed` | The check could not finish, for example Drive was unreachable. It is retried. |

**One account for one pipeline.** Store the file in the pipeline's own Secret under
`SOURCE_GOOGLE_DRIVE_WORKSPACE_USER_JSON`, and leave `credentialsFrom` at its
default, `pipelineSecret`. That Secret must not also hold
`SOURCE_GOOGLE_DRIVE_SERVICE_ACCOUNT_JSON`: a crawl refuses to choose between two
credentials.

Drive search in the MCP server uses the same credential as the pipeline's crawler.

## Which role to share folders with

The crawler lists each file's permissions to record who may read it. In a Shared
Drive, the role the account is shared with decides whether it may. Check once, with
a folder shared with the account that has a file directly inside it:

```bash
creds=(--credentials <credential-file> --scope drive.readonly --cache "")

# One file directly inside the folder.
oauth2l curl "${creds[@]}" --url 'https://www.googleapis.com/drive/v3/files' -- -sS -G \
  --data-urlencode "q='<folder-id>' in parents and trashed = false and mimeType != 'application/vnd.google-apps.folder'" \
  --data-urlencode 'pageSize=1' --data-urlencode 'fields=files(id)' \
  --data-urlencode 'supportsAllDrives=true' --data-urlencode 'includeItemsFromAllDrives=true'

# That file's permissions, read the way the crawler reads them.
oauth2l curl "${creds[@]}" --url 'https://www.googleapis.com/drive/v3/files/<file-id>/permissions' \
  -- -sS -G -w '\nHTTP %{http_code}\n' \
  --data-urlencode 'supportsAllDrives=true' --data-urlencode 'pageSize=100' \
  --data-urlencode 'fields=nextPageToken,permissions(type,role,emailAddress,displayName,domain)'
```

HTTP 200 means the role can read permissions. On 403, share the folder with a
higher role, for example Contributor instead of Viewer, and check again. The role
that works is the one folder owners should grant.

## When to mint again

Google stops honouring a refresh token when:

- the account removes the app, or an admin restricts it;
- the token goes unused for six months;
- the account is suspended or deleted;
- more than 100 refresh tokens exist for the same account and OAuth client, in
  which case the oldest stops working.

Changing the account's password does not revoke a Drive-only token.

To mint again, run the mint command, which writes a new file, and replace the value
in the Secret. The controller notices the Secret change, so it needs no restart.

## Revoking a token

Revoking ends the app's whole grant for that account, not just one token: every
credential minted for the same account with the same OAuth client stops working,
including one the controller may be using.

- To revoke a leaked token, sign in as the account, open
  [myaccount.google.com/connections](https://myaccount.google.com/connections)
  and remove the app. Then mint a new one and replace the value in the Secret.
- To revoke from the command line:

  ```bash
  jq -r '"token=" + (.refresh_token | @uri)' <credential-file> \
    | curl -sS --fail --data @- https://oauth2.googleapis.com/revoke
  ```

A token minted for the wrong account by mistake does not need revoking: delete the
file. Revoke it only if that account must not keep the grant, and never if it is a
crawl account in use, because its own credential would stop working too.

## Troubleshooting

| Symptom                                                       | Cause and fix                                                                                       |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| "Access blocked", "app is blocked" or `admin_policy_enforced` | The app is not trusted, or its audience is not Internal. See [Before you start](#before-you-start). |
| `oauth2l` asks you to paste an authorization code             | The OAuth client is not of type Desktop app. Create one that is.                                    |
| The condition reports `AccountMismatch`                       | The token belongs to another account. Mint again from a fresh private window.                       |
| The condition reports `TokenRejected`                         | Google no longer accepts the token. See [When to mint again](#when-to-mint-again).                  |
