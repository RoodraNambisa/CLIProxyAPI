package access

import (
	"context"
	"fmt"
	"reflect"
	"strings"
)

type targetSnapshotKey struct{}

type credentialTarget struct {
	authID        string
	statePolicy   bool
	requestLimit  bool
	rewriteModel  bool
	responseGuard bool
}

type targetCarrier interface{ GetString(string) string }

func targetValues(ctx context.Context) targetCarrier {
	if ctx == nil {
		return nil
	}
	carrier, _ := ctx.Value("gin").(targetCarrier)
	// A handler without an HTTP request can carry a typed nil *gin.Context.
	if v := reflect.ValueOf(carrier); v.Kind() == reflect.Ptr && v.IsNil() {
		return nil
	}
	return carrier
}

// WithCredentialTargetSnapshot freezes the authenticated selection before
// asynchronous stream delivery. An empty selection is also a decision: never
// consult a pooled HTTP context again after capturing it.
func WithCredentialTargetSnapshot(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	if _, ok := ctx.Value(targetSnapshotKey{}).(*credentialTarget); ok {
		return ctx
	}
	carrier := targetValues(ctx)
	if carrier == nil {
		return ctx
	}
	if target := readCredentialTarget(carrier); target.authID != "" {
		return context.WithValue(ctx, targetSnapshotKey{}, &target)
	}
	return context.WithValue(ctx, targetSnapshotKey{}, (*credentialTarget)(nil))
}

func readCredentialTarget(carrier targetCarrier) credentialTarget {
	if carrier == nil {
		return credentialTarget{}
	}
	id := carrier.GetString(CredentialTargetAuthIDContextKey)
	if id == "" {
		return credentialTarget{}
	}
	return credentialTarget{
		authID:        id,
		statePolicy:   carrier.GetString(MetadataCredentialTargetRespectStatePolicy) == "true",
		requestLimit:  carrier.GetString(MetadataCredentialTargetRespectRequestLimit) == "true",
		rewriteModel:  carrier.GetString(MetadataCredentialTargetResponseModelRewrite) == "true",
		responseGuard: carrier.GetString(MetadataCredentialTargetResponseGuard) == "true",
	}
}

func credentialTargetFor(ctx context.Context) credentialTarget {
	if ctx != nil {
		if target, ok := ctx.Value(targetSnapshotKey{}).(*credentialTarget); ok {
			if target == nil {
				return credentialTarget{}
			}
			return *target
		}
	}
	return readCredentialTarget(targetValues(ctx))
}

// CredentialTargetAuthID reads the trusted selection installed by authentication.
// Incoming headers and request bodies cannot set this value.
func CredentialTargetAuthID(ctx context.Context) string {
	return credentialTargetFor(ctx).authID
}

func CredentialTargetRespectsStatePolicy(ctx context.Context) bool {
	return credentialTargetFor(ctx).statePolicy
}

func CredentialTargetRespectsRequestLimit(ctx context.Context) bool {
	return credentialTargetFor(ctx).requestLimit
}

func CredentialTargetRewritesResponseModel(ctx context.Context) bool {
	return credentialTargetFor(ctx).rewriteModel
}

func CredentialTargetAppliesResponseGuard(ctx context.Context) bool {
	return credentialTargetFor(ctx).responseGuard
}

const (
	MetadataCredentialTargetResponseGuard        = "credential_target_response_guard"
	CredentialTargetSuffix                       = "-auth-"
	MetadataCredentialTarget                     = "credential_target"
	MetadataCredentialTargetRespectStatePolicy   = "credential_target_respect_state_policy"
	MetadataCredentialTargetRespectRequestLimit  = "credential_target_respect_request_limit"
	MetadataCredentialTargetResponseModelRewrite = "credential_target_response_model_rewrite"
	// CredentialTargetAuthIDContextKey is set only after authenticated resolution.
	CredentialTargetAuthIDContextKey = "clientCredentialTargetAuthID"
)

// NormalizeCredentialTarget accepts IDs and aliases that remain safe in API keys.
func NormalizeCredentialTarget(value string) (string, error) {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) == 0 || len(value) > 64 {
		return "", fmt.Errorf("credential target must contain 1 to 64 ASCII letters, digits, hyphens or underscores")
	}
	for _, ch := range value {
		if ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' {
			continue
		}
		return "", fmt.Errorf("credential target must contain 1 to 64 ASCII letters, digits, hyphens or underscores")
	}
	return value, nil
}
