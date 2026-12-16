package oidc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MicahParks/keyfunc/v2"
	jwt "github.com/golang-jwt/jwt/v5"
	grpcauth "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/auth"
	"github.com/hashicorp/go-retryablehttp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/authn"
	"github.com/openfga/openfga/pkg/authclaims"
)

type RemoteOidcAuthenticator struct {
	MainIssuer     string
	IssuerAliases  []string
	Audience       string
	Subjects       []string
	ClientIDClaims []string

	JwksURI string
	JWKs    *keyfunc.JWKS

	// rawJWKS is our own copy of the last JWKS response. keyfunc writes its copy during a
	// background refresh without holding its lock, so reading JWKs.RawJWKS() here would race.
	rawJWKS atomic.Pointer[json.RawMessage]

	httpClient *http.Client
}

var (
	jwkRefreshInterval  = 48 * time.Hour
	jwkRefreshRateLimit = 1 * time.Minute

	errInvalidClaims = status.Error(codes.Code(openfgav1.AuthErrorCode_invalid_claims), "invalid claims")
	fetchJWKs        = fetchJWK
)

// validSigningMethods are the JWT signing algorithms that are accepted.
var validSigningMethods = []string{"RS256"}

var (
	ErrMissingIssuer   = errors.New("oidc: issuer must be set")
	ErrMissingAudience = errors.New("oidc: audience must be set")
)

var _ authn.Authenticator = (*RemoteOidcAuthenticator)(nil)
var _ authn.OIDCAuthenticator = (*RemoteOidcAuthenticator)(nil)

func NewRemoteOidcAuthenticator(mainIssuer string, issuerAliases []string, audience string, subjects []string, clientIDClaims []string) (*RemoteOidcAuthenticator, error) {
	// both issuer and audience are StringOrURI values (RFC 7519 §4.1.1, §4.1.3); whitespace is valid, so only reject strictly empty
	if mainIssuer == "" {
		return nil, ErrMissingIssuer
	}
	if audience == "" {
		return nil, ErrMissingAudience
	}

	client := retryablehttp.NewClient()
	client.Logger = nil
	oidc := &RemoteOidcAuthenticator{
		MainIssuer:     mainIssuer,
		IssuerAliases:  issuerAliases,
		Audience:       audience,
		Subjects:       subjects,
		httpClient:     client.StandardClient(),
		ClientIDClaims: clientIDClaims,
	}

	// Client ID is:
	// 1. If the user has set it in configuration, use that
	// 2, If the user has not set it in configuration, use the following as default:
	// 2.a. Use `azp`: the OpenID standard https://openid.net/specs/openid-connect-core-1_0.html#IDToken
	// 3.b. Use `client_id` in RFC9068 https://www.rfc-editor.org/rfc/rfc9068.html#name-data-structure
	if len(oidc.ClientIDClaims) == 0 {
		oidc.ClientIDClaims = []string{"azp", "client_id"}
	}

	err := fetchJWKs(oidc)
	if err != nil {
		return nil, err
	}
	return oidc, nil
}

func (oidc *RemoteOidcAuthenticator) Authenticate(requestContext context.Context) (*authclaims.AuthClaims, error) {
	authHeader, err := grpcauth.AuthFromMD(requestContext, "Bearer")
	if err != nil {
		return nil, authn.ErrMissingBearerToken
	}

	options := []jwt.ParserOption{
		jwt.WithValidMethods(validSigningMethods),
		jwt.WithIssuedAt(),
		jwt.WithExpirationRequired(),
	}

	// constructor enforces non-empty Audience; unconditional to make the invariant explicit
	options = append(options, jwt.WithAudience(oidc.Audience))

	jwtParser := jwt.NewParser(options...)

	token, err := jwtParser.Parse(authHeader, oidc.verificationKeys)
	if err != nil && isKeyFailure(err) && isKidlessTokenWithValidMethod(authHeader) && requestContext.Err() == nil {
		// A token without a kid never reaches the unknown-kid refresh of the JWKS, so after a key
		// rotation it would fail until the next scheduled refresh. Refresh here (rate limited) and retry once.
		// Only a failed key lookup or signature check can be fixed by new keys; expired tokens, a wrong
		// audience or a disallowed algorithm are rejected without a refresh.
		if refreshErr := oidc.JWKs.Refresh(requestContext, keyfunc.RefreshOptions{}); refreshErr == nil {
			token, err = jwtParser.Parse(authHeader, oidc.verificationKeys)
		}
	}
	if err != nil || !token.Valid {
		return nil, errInvalidClaims
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return nil, errInvalidClaims
	}

	validIssuers := []string{
		oidc.MainIssuer,
	}
	validIssuers = append(validIssuers, oidc.IssuerAliases...)

	ok = slices.ContainsFunc(validIssuers, func(issuer string) bool {
		v := jwt.NewValidator(jwt.WithIssuer(issuer))
		err := v.Validate(claims)
		return err == nil
	})

	if !ok {
		return nil, errInvalidClaims
	}

	if len(oidc.Subjects) > 0 {
		ok = slices.ContainsFunc(oidc.Subjects, func(subject string) bool {
			v := jwt.NewValidator(jwt.WithSubject(subject))
			err := v.Validate(claims)
			return err == nil
		})
		if !ok {
			return nil, errInvalidClaims
		}
	}

	// optional subject
	var subject = ""
	if subjectClaim, ok := claims["sub"]; ok {
		if subject, ok = subjectClaim.(string); !ok {
			return nil, errInvalidClaims
		}
	}

	clientID := ""
	for _, claimString := range oidc.ClientIDClaims {
		clientID, ok = claims[claimString].(string)
		if ok {
			break
		}
	}

	principal := &authclaims.AuthClaims{
		Subject:  subject,
		Scopes:   make(map[string]bool),
		ClientID: clientID,
	}

	// optional scopes
	if scopeKey, ok := claims["scope"]; ok {
		if scope, ok := scopeKey.(string); ok {
			scopes := strings.Split(scope, " ")
			for _, s := range scopes {
				principal.Scopes[s] = true
			}
		}
	}

	return principal, nil
}

// verificationKeys returns the key, or the keys, that may have signed the token. A token with a `kid`
// header is matched to the key with that ID. Some identity providers issue tokens without a `kid`;
// for those, every key of the JWKS that is allowed to verify the token is returned, and the token is
// accepted if any of them verifies it. A `kid` header that is present but not a string is rejected.
func (oidc *RemoteOidcAuthenticator) verificationKeys(token *jwt.Token) (any, error) {
	if kid, ok := token.Header["kid"]; ok && kid != "" {
		return oidc.JWKs.Keyfunc(token)
	}

	alg, _ := token.Header["alg"].(string)
	var rawJWKS []byte
	if raw := oidc.rawJWKS.Load(); raw != nil {
		rawJWKS = *raw
	}
	kidlessKeys, fromRawJWKS := kidlessVerificationKeys(rawJWKS, alg)

	var verificationKeys []jwt.VerificationKey
	for _, keyID := range oidc.JWKs.KIDs() {
		if keyID == "" && fromRawJWKS {
			// Keys without a kid share this one entry and overwrite each other, so they come from the raw JWKS.
			continue
		}
		// Look the key up by ID so that the "use" and "alg" checks of the JWKS apply to it, the same way
		// as for a token that names the key.
		candidate := &jwt.Token{Method: token.Method, Header: map[string]any{"kid": keyID, "alg": alg}}
		key, err := oidc.JWKs.Keyfunc(candidate)
		if err != nil {
			continue
		}
		verificationKeys = append(verificationKeys, key)
	}
	verificationKeys = append(verificationKeys, kidlessKeys...)
	if len(verificationKeys) == 0 {
		return nil, errors.New("oidc: the JWT has no kid and the JWKS has no key that can verify it")
	}
	return jwt.VerificationKeySet{Keys: verificationKeys}, nil
}

// kidlessVerificationKeys returns the keys without a `kid` in the raw JWKS that can verify a token
// signed with alg. The keyfunc JWKS indexes keys by `kid`, so it keeps only one of them. The second result
// reports whether the raw JWKS could be read; it is empty for a JWKS built from given keys.
func kidlessVerificationKeys(rawJWKS []byte, alg string) ([]jwt.VerificationKey, bool) {
	var jwks struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if len(rawJWKS) == 0 || json.Unmarshal(rawJWKS, &jwks) != nil {
		return nil, false
	}

	var keys []jwt.VerificationKey
	for _, rawKey := range jwks.Keys {
		var meta struct {
			ID  *string `json:"kid"`
			Use string  `json:"use"`
		}
		if json.Unmarshal(rawKey, &meta) != nil || (meta.ID != nil && *meta.ID != "") {
			continue
		}
		// Same "use" whitelist that keyfunc.Get applies to keys looked up by ID.
		if meta.Use != string(keyfunc.UseOmitted) && meta.Use != string(keyfunc.UseSignature) {
			continue
		}
		single, err := keyfunc.NewJSON(json.RawMessage(`{"keys":[` + string(rawKey) + `]}`))
		if err != nil {
			continue
		}
		key, err := single.Keyfunc(&jwt.Token{Header: map[string]any{"kid": "", "alg": alg}})
		if err != nil {
			continue
		}
		keys = append(keys, key)
	}
	return keys, true
}

// isKeyFailure reports whether a parse error came from the key lookup or the signature check, the
// failures that a JWKS refresh can fix.
func isKeyFailure(err error) bool {
	return errors.Is(err, jwt.ErrTokenUnverifiable) || errors.Is(err, jwt.ErrTokenSignatureInvalid)
}

// isKidlessTokenWithValidMethod reports whether the token has no `kid` (absent or empty) and is
// signed with an accepted algorithm.
func isKidlessTokenWithValidMethod(rawToken string) bool {
	token, _, err := jwt.NewParser().ParseUnverified(rawToken, jwt.MapClaims{})
	if err != nil {
		return false
	}
	if kid, ok := token.Header["kid"]; ok && kid != "" {
		return false
	}
	alg, _ := token.Header["alg"].(string)
	return slices.Contains(validSigningMethods, alg)
}

func fetchJWK(oidc *RemoteOidcAuthenticator) error {
	oidcConfig, err := oidc.GetConfiguration()
	if err != nil {
		return fmt.Errorf("error fetching OIDC configuration: %w", err)
	}

	oidc.JwksURI = oidcConfig.JWKsURI
	jwks, err := oidc.GetKeys()
	if err != nil {
		return fmt.Errorf("error fetching OIDC keys: %w", err)
	}

	oidc.JWKs = jwks

	return nil
}

func (oidc *RemoteOidcAuthenticator) GetKeys() (*keyfunc.JWKS, error) {
	jwks, err := keyfunc.Get(oidc.JwksURI, keyfunc.Options{
		Client:            oidc.httpClient,
		RefreshInterval:   jwkRefreshInterval,
		RefreshUnknownKID: true,
		RefreshRateLimit:  jwkRefreshRateLimit,
		ResponseExtractor: func(ctx context.Context, resp *http.Response) (json.RawMessage, error) {
			raw, err := keyfunc.ResponseExtractorStatusOK(ctx, resp)
			if err == nil {
				oidc.rawJWKS.Store(&raw)
			}
			return raw, err
		},
	})
	if err != nil {
		return nil, fmt.Errorf("error fetching keys from %v: %w", oidc.JwksURI, err)
	}
	return jwks, nil
}

func (oidc *RemoteOidcAuthenticator) GetConfiguration() (*authn.OidcConfig, error) {
	wellKnown := strings.TrimSuffix(oidc.MainIssuer, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequest("GET", wellKnown, nil)
	if err != nil {
		return nil, fmt.Errorf("error forming request to get OIDC: %w", err)
	}

	res, err := oidc.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("error getting OIDC: %w", err)
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code getting OIDC: %v", res.StatusCode)
	}

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, fmt.Errorf("error reading response body: %w", err)
	}

	oidcConfig := &authn.OidcConfig{}
	if err := json.Unmarshal(body, oidcConfig); err != nil {
		return nil, fmt.Errorf("failed parsing document: %w", err)
	}

	if oidcConfig.Issuer == "" {
		return nil, errors.New("missing issuer value")
	}

	if oidcConfig.JWKsURI == "" {
		return nil, errors.New("missing jwks_uri value")
	}
	return oidcConfig, nil
}

func (oidc *RemoteOidcAuthenticator) Close() {
	oidc.JWKs.EndBackground()
}
