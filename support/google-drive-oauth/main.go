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

// Command google-drive-oauth mints or verifies a read-only Google Drive OAuth
// credential for a Google user, so the controller can crawl Drive as that user
// instead of a GCP service account. See README.md next to this file.
package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"golang.org/x/oauth2"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive"
)

const (
	googleAuthURL   = "https://accounts.google.com/o/oauth2/v2/auth"
	googleTokenURL  = "https://oauth2.googleapis.com/token"
	googleRevokeURL = "https://oauth2.googleapis.com/revoke"

	folderMimeType   = "application/vnd.google-apps.folder"
	shortcutMimeType = "application/vnd.google-apps.shortcut"

	exitError = 1
	// exitCheckFailed means --test-folder found that the account cannot read
	// file permissions.
	exitCheckFailed = 2

	usage = `usage:
  google-drive-oauth mint --client-secrets FILE --email ADDRESS --out FILE [--test-folder URL] [--timeout 5m]
  google-drive-oauth verify --credentials FILE [--email ADDRESS] [--test-folder URL]`
)

// folderIDPattern is every character a Drive ID may contain. A folder ID goes
// into a Drive query, so nothing else may pass.
var folderIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{10,}$`)

// roleLabels names Shared Drive roles the way the Drive UI does.
var roleLabels = map[string]string{
	"reader":        "Viewer",
	"commenter":     "Commenter",
	"writer":        "Contributor",
	"fileOrganizer": "Content manager",
	"organizer":     "Manager",
	"owner":         "Owner",
}

// clientSecrets is the part of a downloaded OAuth client file the flow needs.
type clientSecrets struct {
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
}

// clientFile is a downloaded OAuth client file. Only a Desktop app client,
// "installed", may use the loopback redirect.
type clientFile struct {
	Installed *clientSecrets `json:"installed"`
	Web       *clientSecrets `json:"web"`
}

// credentialsFile is an authorized_user credential as Google's client libraries read it.
type credentialsFile struct {
	Type         string `json:"type"`
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
	RefreshToken string `json:"refresh_token"`
}

func main() {
	os.Exit(run(context.Background(), os.Args[1:], log.New(os.Stdout, "", 0), log.New(os.Stderr, "", 0)))
}

// run executes one command and returns the process exit status.
func run(ctx context.Context, args []string, out, errOut *log.Logger) int {
	if len(args) == 0 {
		errOut.Print(usage)
		return exitError
	}

	var passed bool
	var err error
	switch args[0] {
	case "mint":
		passed, err = runMint(ctx, args[1:], out, errOut)
	case "verify":
		passed, err = runVerify(ctx, args[1:], out, errOut)
	default:
		errOut.Print(usage)
		return exitError
	}

	switch {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case err != nil:
		errOut.Printf("error: %v", err)
		return exitError
	case !passed:
		return exitCheckFailed
	default:
		return 0
	}
}

// runMint signs in once as the user and saves an authorized_user credential. It
// returns false, not an error, when --test-folder finds the account cannot read
// file permissions.
func runMint(ctx context.Context, args []string, out, errOut *log.Logger) (bool, error) {
	flags := flag.NewFlagSet("mint", flag.ContinueOnError)
	flags.SetOutput(errOut.Writer())
	clientPath := flags.String("client-secrets", "", "the Desktop app OAuth client JSON (required)")
	email := flags.String("email", "", "the Google account to sign in as (required)")
	outPath := flags.String("out", "", "a new file to save the credential in, outside any repository (required)")
	testFolder := flags.String("test-folder", "", "a Shared Drive folder URL or ID to test permission reading in")
	timeout := flags.Duration("timeout", 5*time.Minute, "how long to wait for the browser sign-in")
	if err := flags.Parse(args); err != nil {
		return false, err
	}
	if *clientPath == "" || *email == "" || *outPath == "" {
		return false, errors.New("mint needs --client-secrets, --email and --out")
	}

	folder, err := optionalFolderID(*testFolder)
	if err != nil {
		return false, err
	}
	client, err := loadClient(*clientPath)
	if err != nil {
		return false, err
	}
	path, err := filepath.Abs(*outPath)
	if err != nil {
		return false, fmt.Errorf("resolving --out: %w", err)
	}
	if err := checkOutputPath(ctx, path); err != nil {
		return false, err
	}

	config := oauthConfig(client.ClientID, client.ClientSecret)
	session, err := startSignIn(config, errOut)
	if err != nil {
		return false, err
	}
	out.Printf("Open this URL in a PRIVATE browser window on this computer and sign in as %s.", *email)
	out.Print("A normal window may reuse a session you are already signed in with, " +
		"single sign-on included, and sign in as you instead.\n")
	out.Print(session.authCodeURL(config, *email) + "\n")
	out.Printf("Waiting up to %s for the sign-in to finish...", *timeout)
	waitCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	code, err := session.wait(waitCtx)
	if err != nil {
		return false, err
	}

	token, err := config.Exchange(ctx, code, oauth2.VerifierOption(session.verifier))
	if err != nil {
		return false, fmt.Errorf("exchanging the authorization code: %w", err)
	}
	if err := checkToken(token); err != nil {
		return false, err
	}
	service, err := drive.NewService(ctx, option.WithTokenSource(config.TokenSource(ctx, token)))
	if err != nil {
		return false, fmt.Errorf("creating the Drive client: %w", err)
	}
	actual, err := accountEmail(ctx, service)
	if err != nil {
		return false, err
	}
	if !strings.EqualFold(actual, *email) {
		return false, wrongAccountError(ctx, http.DefaultClient, googleRevokeURL, token.RefreshToken, actual, *email)
	}

	if err := writeCredentials(path, credentialsFile{
		Type:         "authorized_user",
		ClientID:     client.ClientID,
		ClientSecret: client.ClientSecret,
		RefreshToken: token.RefreshToken,
	}); err != nil {
		return false, err
	}
	out.Printf("\nSaved %s (mode 600) for %s.", path, actual)
	out.Print("It is a live credential: keep it out of git, chat and tickets, and delete this copy once it is stored.")

	passed := true
	if folder != "" {
		if passed, err = checkSharedDriveFolder(ctx, service, folder, actual, out); err != nil {
			return false, err
		}
	}
	out.Printf("\nCheck it again any time with: verify --credentials %s --email %s", path, actual)
	out.Print("Store it in the controller Secret as GOOGLE_DRIVE_WORKSPACE_USER_JSON, or in a pipeline Secret")
	out.Print("as SOURCE_GOOGLE_DRIVE_WORKSPACE_USER_JSON; README.md explains both.")
	return passed, nil
}

// runVerify checks that a saved credential still works and which account it
// belongs to. Like runMint, a failed --test-folder check is false, not an error.
func runVerify(ctx context.Context, args []string, out, errOut *log.Logger) (bool, error) {
	flags := flag.NewFlagSet("verify", flag.ContinueOnError)
	flags.SetOutput(errOut.Writer())
	credentialsPath := flags.String("credentials", "", "an authorized_user credential file (required)")
	email := flags.String("email", "", "fail unless the token belongs to this account")
	testFolder := flags.String("test-folder", "", "a Shared Drive folder URL or ID to test permission reading in")
	if err := flags.Parse(args); err != nil {
		return false, err
	}
	if *credentialsPath == "" {
		return false, errors.New("verify needs --credentials")
	}

	folder, err := optionalFolderID(*testFolder)
	if err != nil {
		return false, err
	}
	credential, err := readCredentials(*credentialsPath)
	if err != nil {
		return false, err
	}
	config := oauthConfig(credential.ClientID, credential.ClientSecret)
	source := config.TokenSource(ctx, &oauth2.Token{RefreshToken: credential.RefreshToken})
	// Refreshing up front returns oauth2's own error, which says when Google no
	// longer accepts the token.
	if _, err := source.Token(); err != nil {
		if isTokenRejected(err) {
			return false, fmt.Errorf("the token no longer works; mint a new one: %w", err)
		}
		return false, fmt.Errorf("refreshing the token: %w", err)
	}
	service, err := drive.NewService(ctx, option.WithTokenSource(source))
	if err != nil {
		return false, fmt.Errorf("creating the Drive client: %w", err)
	}
	actual, err := accountEmail(ctx, service)
	if err != nil {
		return false, err
	}
	out.Printf("The token works and belongs to %s.", actual)
	if *email != "" && !strings.EqualFold(actual, *email) {
		return false, fmt.Errorf("the token belongs to %s, not %s", actual, *email)
	}

	if folder == "" {
		return true, nil
	}
	return checkSharedDriveFolder(ctx, service, folder, actual, out)
}

func oauthConfig(clientID, clientSecret string) *oauth2.Config {
	return &oauth2.Config{
		ClientID:     clientID,
		ClientSecret: clientSecret,
		Endpoint: oauth2.Endpoint{
			AuthURL:   googleAuthURL,
			TokenURL:  googleTokenURL,
			AuthStyle: oauth2.AuthStyleInParams,
		},
		Scopes: []string{drive.DriveReadonlyScope},
	}
}

func loadClient(path string) (*clientSecrets, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the OAuth client file: %w", err)
	}
	var file clientFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, fmt.Errorf("%s is not an OAuth client file: %w", path, err)
	}
	if file.Installed == nil {
		if file.Web != nil {
			return nil, fmt.Errorf("%s is a Web application client; create an OAuth client of type Desktop app", path)
		}
		return nil, fmt.Errorf("%s is not an OAuth client file; download the JSON of a Desktop app client", path)
	}
	if file.Installed.ClientID == "" || file.Installed.ClientSecret == "" {
		return nil, fmt.Errorf("%s has no client_id or client_secret", path)
	}
	return file.Installed, nil
}

func optionalFolderID(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	return parseFolderID(value)
}

// parseFolderID reads a Drive folder ID from a .../folders/<id> URL or a bare ID.
func parseFolderID(value string) (string, error) {
	id, err := gdrive.FolderIDFromURL(value)
	if err != nil || !folderIDPattern.MatchString(id) {
		return "", fmt.Errorf("cannot read a Drive folder ID from %q; pass a .../folders/<id> URL or the bare ID", value)
	}
	return id, nil
}

// checkOutputPath refuses, before anyone signs in, a path where the credential
// could not be saved safely: an existing file, a missing directory, or a git
// work tree that would not ignore it.
func checkOutputPath(ctx context.Context, path string) error {
	switch _, err := os.Lstat(path); {
	case err == nil:
		return fmt.Errorf("%s already exists; pick a new path so an older credential is not overwritten", path)
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("checking %s: %w", path, err)
	}
	// Resolved because git answers "outside repository" for a path reached
	// through a symlink, which would read as not ignored.
	directory, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("resolving directory %s: %w", filepath.Dir(path), err)
	}
	if info, err := os.Stat(directory); err != nil || !info.IsDir() {
		return fmt.Errorf("%s is not a directory", directory)
	}

	// Without git, or outside a repository, nothing would track the file. Any
	// other git failure is an error, so a broken git cannot skip the ignore check.
	output, err := git(ctx, directory, "rev-parse", "--is-inside-work-tree").CombinedOutput()
	switch {
	case errors.Is(err, exec.ErrNotFound):
		return nil
	case err != nil && strings.Contains(string(output), "not a git repository"):
		return nil
	case err != nil:
		return fmt.Errorf("asking git whether %s is in a work tree: %w", directory, err)
	case strings.TrimSpace(string(output)) != "true":
		return nil
	}
	resolved := filepath.Join(directory, filepath.Base(path))
	if err := git(ctx, directory, "check-ignore", "-q", resolved).Run(); err != nil {
		return fmt.Errorf("%s is inside a git work tree and is not ignored; save the credential outside any repository",
			path)
	}
	return nil
}

// git returns a command that runs git in directory.
func git(ctx context.Context, directory string, args ...string) *exec.Cmd {
	gitArgs := append([]string{"-C", directory}, args...)
	command := exec.CommandContext(ctx, "git", gitArgs...) //nolint:gosec // G204: fixed binary, no shell
	// Untranslated messages, so checkOutputPath can recognise "not a git repository".
	command.Env = append(os.Environ(), "LC_ALL=C")
	return command
}

// signInSession is one browser sign-in: a loopback server waiting for Google's
// redirect, and the state and PKCE verifier the request was made with.
type signInSession struct {
	server    *http.Server
	served    chan error
	callbacks chan url.Values
	state     string
	verifier  string
}

// startSignIn listens on a random loopback port and points config's redirect at it.
func startSignIn(config *oauth2.Config, errOut *log.Logger) (*signInSession, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("opening the loopback listener: %w", err)
	}
	config.RedirectURL = "http://" + listener.Addr().String()

	session := &signInSession{
		served:    make(chan error, 1),
		callbacks: make(chan url.Values, 1),
		state:     rand.Text(),
		verifier:  oauth2.GenerateVerifier(),
	}
	session.server = &http.Server{
		Handler:           callbackHandler(session.callbacks, session.state, errOut),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() { session.served <- session.server.Serve(listener) }()
	return session, nil
}

// authCodeURL is the URL the user opens to sign in.
func (s *signInSession) authCodeURL(config *oauth2.Config, email string) string {
	return config.AuthCodeURL(s.state,
		oauth2.S256ChallengeOption(s.verifier),
		oauth2.SetAuthURLParam("login_hint", email),
		// Consent every time, so Google always issues a fresh refresh token.
		oauth2.SetAuthURLParam("prompt", "consent"))
}

// wait returns the authorization code from Google's redirect, then stops the server.
func (s *signInSession) wait(ctx context.Context) (code string, err error) {
	defer func() {
		if closeErr := s.close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	var query url.Values
	select {
	case query = <-s.callbacks:
	case serveErr := <-s.served:
		return "", fmt.Errorf("the loopback server stopped: %w", serveErr)
	case <-ctx.Done():
		return "", errors.New("timed out waiting for the browser; run again, or pass a larger --timeout")
	}
	if subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(s.state)) != 1 {
		return "", errors.New("the browser returned a different state; run again from a fresh private window")
	}
	if reason := query.Get("error"); reason != "" {
		return "", fmt.Errorf("the sign-in was refused: %q", reason)
	}
	return query.Get("code"), nil
}

// close stops the loopback server.
func (s *signInSession) close() error {
	if err := s.server.Close(); err != nil {
		return fmt.Errorf("stopping the loopback server: %w", err)
	}
	return nil
}

// callbackHandler takes the first redirect from Google. The request line holds
// the authorization code, and net/http logs no requests, so it never reaches
// the terminal.
func callbackHandler(callbacks chan<- url.Values, state string, errOut *log.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if !query.Has("code") && !query.Has("error") {
			http.NotFound(w, r)
			return
		}
		// Rejected here so a stray local request cannot take the only slot.
		if subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(state)) != 1 {
			http.Error(w, "unexpected state", http.StatusBadRequest)
			return
		}
		select {
		case callbacks <- query:
		default: // only the first redirect counts
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if _, err := io.WriteString(w, "Done. Close this window and return to the terminal.\n"); err != nil {
			errOut.Printf("could not show the browser that the sign-in finished: %v", err)
		}
	})
}

// checkToken makes sure the exchange produced what the controller needs: a
// refresh token carrying drive.readonly.
func checkToken(token *oauth2.Token) error {
	if token.RefreshToken == "" {
		return errors.New("the token response held no refresh token; run again")
	}
	scope, ok := token.Extra("scope").(string)
	if !ok || !slices.Contains(strings.Fields(scope), drive.DriveReadonlyScope) {
		return errors.New("the token does not carry drive.readonly; allow Drive access on the consent screen")
	}
	return nil
}

// accountEmail asks Drive which address the token acts as.
func accountEmail(ctx context.Context, service *drive.Service) (string, error) {
	about, err := service.About.Get().Fields("user(emailAddress)").Context(ctx).Do()
	if err != nil {
		return "", fmt.Errorf("asking Drive which account this is: %w", err)
	}
	if about.User == nil || about.User.EmailAddress == "" {
		return "", errors.New("drive reported no address for this token")
	}
	return about.User.EmailAddress, nil
}

// isTokenRejected reports whether Google refused the refresh token itself.
func isTokenRejected(err error) bool {
	var retrieveErr *oauth2.RetrieveError
	return errors.As(err, &retrieveErr) && retrieveErr.ErrorCode == "invalid_grant"
}

// wrongAccountError revokes a token minted for the wrong account, so it does
// not linger, and says how to get the right one.
func wrongAccountError(
	ctx context.Context, httpClient *http.Client, endpoint, refreshToken, actual, want string,
) error {
	if err := revokeToken(ctx, httpClient, endpoint, refreshToken); err != nil {
		return fmt.Errorf("signed in as %s, not %s, and revoking that token failed (%w): "+
			"remove the app from that account's third-party connections page", actual, want, err)
	}
	return fmt.Errorf("signed in as %s, not %s, so that token was revoked; run again from a fresh private window",
		actual, want)
}

// revokeToken asks Google to revoke a token, which ends the app's grant for that account.
func revokeToken(ctx context.Context, httpClient *http.Client, endpoint, token string) (err error) {
	body := strings.NewReader(url.Values{"token": {token}}.Encode())
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := httpClient.Do(request)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := response.Body.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("the revoke endpoint answered %s", response.Status)
	}
	return nil
}

// writeCredentials saves the credential readable by its owner only, and never
// over an existing file.
func writeCredentials(path string, credential credentialsFile) (err error) {
	encoded, err := json.MarshalIndent(credential, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding the credential: %w", err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("creating %s: %w", path, err)
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("closing %s: %w", path, closeErr)
		}
	}()
	if _, writeErr := file.Write(append(encoded, '\n')); writeErr != nil {
		return fmt.Errorf("writing %s: %w", path, writeErr)
	}
	return nil
}

// readCredentials loads a saved authorized_user credential.
func readCredentials(path string) (*credentialsFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	var credential credentialsFile
	if err := json.Unmarshal(raw, &credential); err != nil {
		return nil, fmt.Errorf("%s is not a credential file: %w", path, err)
	}
	if credential.Type != "authorized_user" {
		return nil, fmt.Errorf("%s has type %q, expected authorized_user", path, credential.Type)
	}
	if credential.ClientID == "" || credential.ClientSecret == "" || credential.RefreshToken == "" {
		return nil, fmt.Errorf("%s lacks client_id, client_secret or refresh_token", path)
	}
	return &credential, nil
}

// checkSharedDriveFolder reports whether the account may list the permissions
// of a file in the folder, which the controller needs to record who may read
// each document. It returns true if it can.
func checkSharedDriveFolder(
	ctx context.Context, service *drive.Service, folderID, email string, out *log.Logger,
) (bool, error) {
	out.Printf("\nShared Drive test for folder %s", folderID)
	folder, err := service.Files.Get(folderID).Fields("mimeType,driveId").SupportsAllDrives(true).Context(ctx).Do()
	if err != nil {
		if !isRefused(err) {
			return false, fmt.Errorf("reading the folder: %w", err)
		}
		out.Printf("  folder reachable:    no (%v)", err)
		out.Printf("Result: share the folder with %s and run verify again.", email)
		return false, nil
	}
	if folder.MimeType != folderMimeType {
		return false, fmt.Errorf("%s is not a folder", folderID)
	}
	where := "in My Drive, not a Shared Drive"
	if folder.DriveId != "" {
		where = "in a Shared Drive"
	}
	out.Printf("  folder reachable:    yes (%s)", where)

	query := fmt.Sprintf("'%s' in parents and trashed = false and mimeType != '%s' and mimeType != '%s'",
		folderID, folderMimeType, shortcutMimeType)
	listing, err := service.Files.List().Q(query).PageSize(1).Fields("files(id)").
		SupportsAllDrives(true).IncludeItemsFromAllDrives(true).Context(ctx).Do()
	if err != nil {
		return false, fmt.Errorf("listing the folder: %w", err)
	}
	if len(listing.Files) == 0 {
		out.Print("Result: no file sits directly in this folder; add one, or pick a folder that has one.")
		return false, nil
	}
	fileID := listing.Files[0].Id
	out.Printf("  file tested:         %s", fileID)

	permissions, err := service.Permissions.List(fileID).Fields("nextPageToken,permissions(type,role,emailAddress)").
		SupportsAllDrives(true).PageSize(100).Context(ctx).Do()
	if err != nil {
		if !isRefused(err) {
			return false, fmt.Errorf("listing permissions: %w", err)
		}
		out.Printf("  permissions.list:    refused (%v)", err)
		out.Print("Result: this role cannot read permissions. Re-share the folder as Contributor and run verify again.")
		return false, nil
	}
	out.Printf("  permissions.list:    %d entries (%s)", len(permissions.Permissions),
		countByType(permissions.Permissions))
	out.Printf("  this account's role: %s", ownRole(permissions.Permissions, email))
	out.Printf("  more than one page:  %s", yesNo(permissions.NextPageToken != ""))
	out.Print("Result: this role can read permissions. It is the role folder owners should grant.")
	return true, nil
}

// isRefused reports whether Drive refused the request for the account, as it
// does for a folder or file that is not shared with it.
func isRefused(err error) bool {
	var apiErr *googleapi.Error
	return errors.As(err, &apiErr) && (apiErr.Code == http.StatusForbidden || apiErr.Code == http.StatusNotFound)
}

func countByType(permissions []*drive.Permission) string {
	counts := map[string]int{}
	for _, permission := range permissions {
		counts[permission.Type]++
	}
	parts := make([]string, 0, len(counts))
	for _, kind := range slices.Sorted(maps.Keys(counts)) {
		parts = append(parts, fmt.Sprintf("%s %d", kind, counts[kind]))
	}
	return strings.Join(parts, ", ")
}

func ownRole(permissions []*drive.Permission, email string) string {
	for _, permission := range permissions {
		if strings.EqualFold(permission.EmailAddress, email) {
			label, ok := roleLabels[permission.Role]
			if !ok {
				label = permission.Role
			}
			return fmt.Sprintf("%s (%s)", permission.Role, label)
		}
	}
	return "not listed directly (granted through a group or the domain)"
}

func yesNo(value bool) string {
	if value {
		return "yes"
	}
	return "no"
}
