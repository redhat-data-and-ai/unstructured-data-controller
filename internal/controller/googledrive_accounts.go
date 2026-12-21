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

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/gdrive/google"
)

// Reasons on the controller-level Google Drive account conditions.
const (
	reasonAccountVerified          = "Verified"
	reasonAccountCredentialMissing = "CredentialMissing" //nolint:gosec // G101: condition reason, not a credential.
	reasonAccountCredentialInvalid = "CredentialInvalid" //nolint:gosec // G101: condition reason, not a credential.
	reasonAccountMismatch          = "AccountMismatch"
	reasonAccountTokenRejected     = "TokenRejected"
	// reasonAccountVerificationFailed covers anything else, such as Drive being
	// unreachable.
	reasonAccountVerificationFailed = "VerificationFailed"
)

const (
	// googleDriveAccountRetryInterval is how soon an account whose check failed
	// for a passing reason is checked again.
	googleDriveAccountRetryInterval = time.Minute
	// googleDriveTokenRecheckInterval is how soon a token Google rejected is
	// tried again. Most rejections are for good, but a key used moments after it
	// was created, or signed on a skewed clock, is rejected too.
	googleDriveTokenRecheckInterval = 10 * time.Minute
	// googleDriveAccountProbeTimeout bounds one account check, retries included.
	// The ControllerConfig and SourceCrawler reconciles wait on it, and a Drive
	// call has no deadline of its own, so one that never answers would stall them.
	googleDriveAccountProbeTimeout = time.Minute
)

// controllerGoogleDriveSources are the credentialsFrom values that name an
// account declared in ControllerConfig.
var controllerGoogleDriveSources = []operatorv1alpha1.GoogleDriveCredentialsSource{
	operatorv1alpha1.CredentialsFromControllerServiceAccount,
	operatorv1alpha1.CredentialsFromControllerWorkspaceUser,
}

// googleDriveAccount is what the last ControllerConfig reconcile found for one
// controller-level account.
type googleDriveAccount struct {
	declared bool
	// credential is set only once the account is verified.
	credential *google.Credential
}

// googleDriveAccounts maps each controller-level source to its account. A
// published map is replaced, never modified.
type googleDriveAccounts map[operatorv1alpha1.GoogleDriveCredentialsSource]googleDriveAccount

// controllerGoogleDriveAccounts is written by the ControllerConfig reconciler
// and read by SourceCrawlers on other goroutines.
var controllerGoogleDriveAccounts atomic.Pointer[googleDriveAccounts]

// googleDriveAccountRecheck carries requests to verify the controller-level
// accounts again, sent when a crawl finds Google rejecting one.
var googleDriveAccountRecheck = make(chan event.GenericEvent, 1)

// googleDriveAccountCheck is the outcome of verifying one controller-level account.
type googleDriveAccountCheck struct {
	source  operatorv1alpha1.GoogleDriveCredentialsSource
	account googleDriveAccount
	// condition is empty when the account is not declared.
	condition metav1.Condition
	// retryAfter is how soon to check again; zero waits for a change to the
	// Secret or the spec.
	retryAfter time.Duration
}

// accountProbe uses a credential against Google and returns the address it acts as.
type accountProbe func(ctx context.Context, credential *google.Credential) (string, error)

// probeGoogleAccount asks Drive which account a credential belongs to.
func probeGoogleAccount(maxRetries int) accountProbe {
	return func(ctx context.Context, credential *google.Credential) (string, error) {
		driveClient, err := google.NewClientFromCredential(ctx, credential)
		if err != nil {
			return "", err
		}
		defer driveClient.Close()
		return driveClient.AccountEmail(ctx, maxRetries)
	}
}

// controllerAccountKind is where a controller-level source's credential lives
// in the controller Secret.
func controllerAccountKind(source operatorv1alpha1.GoogleDriveCredentialsSource) google.ControllerAccount {
	if source == operatorv1alpha1.CredentialsFromControllerServiceAccount {
		return google.ControllerServiceAccount
	}
	return google.ControllerWorkspaceUser
}

// verifyGoogleDriveAccounts checks each controller-level account ControllerConfig
// declares against its credential in the controller Secret.
func verifyGoogleDriveAccounts(
	ctx context.Context,
	driveConfig *operatorv1alpha1.GoogleDriveControllerConfig,
	secretData map[string][]byte,
	probe accountProbe,
) []googleDriveAccountCheck {
	checks := make([]googleDriveAccountCheck, 0, len(controllerGoogleDriveSources))
	for _, source := range controllerGoogleDriveSources {
		declared := driveConfig.DeclaredAccount(source)
		if declared == nil {
			checks = append(checks, googleDriveAccountCheck{source: source})
			continue
		}
		checks = append(checks, verifyGoogleDriveAccount(ctx, source, declared, secretData, probe))
	}
	return checks
}

// verifyGoogleDriveAccount checks one declared account: its key is present and
// of the right type, Google accepts it, and it belongs to the declared address.
func verifyGoogleDriveAccount(
	ctx context.Context,
	source operatorv1alpha1.GoogleDriveCredentialsSource,
	declared *operatorv1alpha1.GoogleDriveAccount,
	secretData map[string][]byte,
	probe accountProbe,
) googleDriveAccountCheck {
	credential, err := controllerAccountKind(source).Credential(secretData)
	if err != nil {
		if errors.Is(err, google.ErrNoCredential) {
			return failedAccountCheck(source, reasonAccountCredentialMissing, err)
		}
		return failedAccountCheck(source, reasonAccountCredentialInvalid, err)
	}

	email, err := withAccountProbeTimeout(ctx, func(probeCtx context.Context) (string, error) {
		return probe(probeCtx, credential)
	})
	if err != nil {
		if google.IsTokenRejected(err) {
			check := failedAccountCheck(source, reasonAccountTokenRejected,
				fmt.Errorf("the credential was rejected by Google and has to be minted again: %w", err))
			check.retryAfter = googleDriveTokenRecheckInterval
			return check
		}
		check := failedAccountCheck(source, reasonAccountVerificationFailed, err)
		check.retryAfter = googleDriveAccountRetryInterval
		return check
	}
	if !strings.EqualFold(email, declared.Email) {
		return failedAccountCheck(source, reasonAccountMismatch,
			fmt.Errorf("the credential belongs to %s, not %s", email, declared.Email))
	}

	return googleDriveAccountCheck{
		source:  source,
		account: googleDriveAccount{declared: true, credential: credential},
		condition: metav1.Condition{
			Type:    source.ConditionType(),
			Status:  metav1.ConditionTrue,
			Reason:  reasonAccountVerified,
			Message: "Google accepts the credential and it belongs to " + declared.Email,
		},
	}
}

func failedAccountCheck(
	source operatorv1alpha1.GoogleDriveCredentialsSource, reason string, err error,
) googleDriveAccountCheck {
	return googleDriveAccountCheck{
		source:  source,
		account: googleDriveAccount{declared: true},
		condition: metav1.Condition{
			Type:    source.ConditionType(),
			Status:  metav1.ConditionFalse,
			Reason:  reason,
			Message: err.Error(),
		},
	}
}

// publishGoogleDriveAccounts makes the checked accounts visible to SourceCrawlers.
func publishGoogleDriveAccounts(checks []googleDriveAccountCheck) {
	accounts := make(googleDriveAccounts, len(checks))
	for _, check := range checks {
		accounts[check.source] = check.account
	}
	controllerGoogleDriveAccounts.Store(&accounts)
}

// setGoogleDriveAccountConditions records each check on the ControllerConfig,
// and removes the condition of an account that is no longer declared. It never
// touches ConfigCondition, which every other reconciler waits on.
func setGoogleDriveAccountConditions(config *operatorv1alpha1.ControllerConfig, checks []googleDriveAccountCheck) {
	for _, check := range checks {
		if !check.account.declared {
			meta.RemoveStatusCondition(&config.Status.Conditions, check.source.ConditionType())
			continue
		}
		condition := check.condition
		condition.ObservedGeneration = config.Generation
		meta.SetStatusCondition(&config.Status.Conditions, condition)
	}
}

// withAccountProbeTimeout runs an account lookup within googleDriveAccountProbeTimeout.
func withAccountProbeTimeout(ctx context.Context, lookup func(context.Context) (string, error)) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, googleDriveAccountProbeTimeout)
	defer cancel()
	return lookup(probeCtx)
}

// googleDriveAccountsRetryAfter is the soonest any check asked to be repeated,
// or zero when none did.
func googleDriveAccountsRetryAfter(checks []googleDriveAccountCheck) time.Duration {
	var soonest time.Duration
	for _, check := range checks {
		if check.retryAfter > 0 && (soonest == 0 || check.retryAfter < soonest) {
			soonest = check.retryAfter
		}
	}
	return soonest
}

// googleDriveAccountBecameReady passes a ControllerConfig update in which a
// controller-level Google Drive account condition turned True.
func googleDriveAccountBecameReady() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(update event.UpdateEvent) bool {
			oldConfig, oldOK := update.ObjectOld.(*operatorv1alpha1.ControllerConfig)
			newConfig, newOK := update.ObjectNew.(*operatorv1alpha1.ControllerConfig)
			if !oldOK || !newOK {
				return false
			}
			return slices.ContainsFunc(controllerGoogleDriveSources, func(source operatorv1alpha1.GoogleDriveCredentialsSource) bool {
				return !meta.IsStatusConditionTrue(oldConfig.Status.Conditions, source.ConditionType()) &&
					meta.IsStatusConditionTrue(newConfig.Status.Conditions, source.ConditionType())
			})
		},
	}
}

// controllerGoogleDriveCredential returns the credential of the verified account
// a controller-level source names, or why it cannot be used.
func controllerGoogleDriveCredential(source operatorv1alpha1.GoogleDriveCredentialsSource) (*google.Credential, error) {
	accounts := controllerGoogleDriveAccounts.Load()
	if accounts == nil {
		return nil, errors.New("the ControllerConfig has not verified its Google Drive accounts yet")
	}
	account := (*accounts)[source]
	field := source.ControllerAccountField()
	if !account.declared {
		return nil, fmt.Errorf("credentialsFrom is %s, but ControllerConfig declares no %s", source, field)
	}
	if account.credential == nil {
		return nil, fmt.Errorf("credentialsFrom is %s, but ControllerConfig's %s is not usable: see its %s condition",
			source, field, source.ConditionType())
	}
	return account.credential, nil
}

// requestGoogleDriveAccountRecheck asks the ControllerConfig reconciler to verify
// the controller-level accounts again. It never blocks: a request already queued
// covers every crawl that saw the same rejected token.
func requestGoogleDriveAccountRecheck(namespace string) {
	request := event.GenericEvent{Object: &operatorv1alpha1.ControllerConfig{
		ObjectMeta: metav1.ObjectMeta{Name: operatorv1alpha1.ControllerConfigName, Namespace: namespace},
	}}
	select {
	case googleDriveAccountRecheck <- request:
	default:
	}
}

// controllerConfigsForSecret maps a changed Secret to the ControllerConfigs that
// read it, so a re-minted token is picked up without a restart.
func (r *ControllerConfigReconciler) controllerConfigsForSecret(ctx context.Context, secret client.Object) []reconcile.Request {
	configs := &operatorv1alpha1.ControllerConfigList{}
	if err := r.List(ctx, configs, client.InNamespace(secret.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "failed to list ControllerConfigs for a changed Secret", "secret", secret.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, 1)
	for i := range configs.Items {
		if configs.Items[i].Spec.SecretRef == secret.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&configs.Items[i])})
		}
	}
	return requests
}
