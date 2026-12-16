package oidc

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/keyfunc/v2"
	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/openfga/openfga/internal/authn"
)

func TestRemoteOidcAuthenticator_Authenticate(t *testing.T) {
	t.Run("when_the_authorization_header_is_missing_from_the_gRPC_metadata_of_the_request,_returns_'missing_bearer_token'_error", func(t *testing.T) {
		authenticator := &RemoteOidcAuthenticator{}
		_, err := authenticator.Authenticate(context.Background())
		require.Equal(t, authn.ErrMissingBearerToken, err)
	})
	errorTestCases := []struct {
		testDescription string
		testSetup       func() (*RemoteOidcAuthenticator, context.Context, Config, error)
		expectedError   string
	}{
		{
			testDescription: "when_the_token_has_expired,_return_'invalid_bearer_token'",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "right_issuer",
						"aud": "right_audience",
						"sub": "openfga client",
						"exp": time.Now().Add(-10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_no_expiration_set,_return_'invalid_bearer_token'",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "right_issuer",
						"aud": "right_audience",
						"sub": "openfga client",
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_the_JWT_contains_a_future_'iat',_return_'invalid_bearer_token'",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "right_issuer",
						"aud": "right_audience",
						"sub": "openfga client",
						"iat": time.Now().Add(10 * time.Minute).Unix(),
						"exp": time.Now().Add(100 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_JWT_and_JWK_kid_don't_match,_returns_'invalid_bearer_token'",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"exp": time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_token_is_signed_using_different_public/private_key_pairs,_returns__'invalid_bearer_token'",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				privateKey, _ := generateJWTSignatureKeys()
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"exp": time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: privateKey,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_token's_issuer_does_not_match_the_one_provided_in_the_server_configuration,_MUST_return_'invalid_issuer'_error",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "wrong_issuer",
						"aud": "right_audience",
						"exp": time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_token's_audience_does_not_match_the_one_provided_in_the_server_configuration,_MUST_return_'invalid_audience'_error",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "right_issuer",
						"aud": "wrong_audience",
						"exp": time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_the_subject_of_the_token_is_not_a_string,_MUST_return_'invalid_subject'_error",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "right_issuer",
						"aud": "right_audience",
						"sub": 12,
						"exp": time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
		{
			testDescription: "when_the_subject_of_the_token_is_a_string_but_subject_is_not_valid,_MUST_return_'invalid_subject'_error",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_1",
					jwtKid:         "kid_1",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"valid-sub-1", "valid-sub-2"},
					clientIDClaims: []string{"azp"},
					jwtClaims: jwt.MapClaims{
						"iss": "right_issuer",
						"aud": "right_audience",
						"sub": "openfga client",
						"exp": time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
			expectedError: "invalid claims",
		},
	}

	for _, testC := range errorTestCases {
		t.Run(testC.testDescription, func(t *testing.T) {
			if testC.expectedError == "" {
				t.Fatal("this suite is to test error cases and this test didn't have an error expectation")
			}
			oidc, requestContext, _, _ := testC.testSetup()
			_, err := oidc.Authenticate(requestContext)
			require.Contains(t, err.Error(), testC.expectedError)
		})
	}

	// Success testcases

	azpClientIDClaims := []string{"azp"}
	clientID := "client-id"
	customClientIDClaims := []string{"custom-id"}
	customClientID := "custom-client-id"
	scopes := "offline_access read write delete"
	successTestCases := []struct {
		testDescription string
		testSetup       func() (*RemoteOidcAuthenticator, context.Context, Config, error)
	}{
		{
			testDescription: "when_the_token_is_valid,_it_MUST_return_the_token_subject_and_its_associated_scopes",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       []string{"openfga client"},
					clientIDClaims: azpClientIDClaims,
					jwtClaims: jwt.MapClaims{
						"iss":   "right_issuer",
						"aud":   "right_audience",
						"sub":   "openfga client",
						"azp":   clientID,
						"scope": scopes,
						"exp":   time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
		{
			testDescription: "when_the_token_is_valid_with_issuer_alias,_it_MUST_return_the_token_subject_and_its_associated_scopes",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  []string{"issuer_alias"},
					subjects:       []string{"openfga client"},
					clientIDClaims: customClientIDClaims,
					jwtClaims: jwt.MapClaims{
						"iss":       "issuer_alias",
						"aud":       "right_audience",
						"sub":       "openfga client",
						"custom-id": customClientID,
						"scope":     scopes,
						"exp":       time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
		{
			testDescription: "when_issuer_alias_set_token_is_valid_with_orig_issuer,_it_MUST_return_the_token_subject_and_its_associated_scopes",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  []string{"issuer_alias"},
					subjects:       []string{"openfga client"},
					clientIDClaims: azpClientIDClaims,
					jwtClaims: jwt.MapClaims{
						"iss":   "right_issuer",
						"aud":   "right_audience",
						"sub":   "openfga client",
						"azp":   clientID,
						"scope": scopes,
						"exp":   time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
		{
			testDescription: "when_validation_subjects_is_empty_and_pass_any_sub,_it_MUST_return_the_token_subject_and_its_associated_scopes",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       nil,
					clientIDClaims: azpClientIDClaims,
					jwtClaims: jwt.MapClaims{
						"iss":   "right_issuer",
						"aud":   "right_audience",
						"sub":   "some-user",
						"azp":   clientID,
						"scope": scopes,
						"exp":   time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
		{
			testDescription: "when_client_id_claims_is_empty_use_azp_for_client_id",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       nil,
					clientIDClaims: nil,
					jwtClaims: jwt.MapClaims{
						"iss":   "right_issuer",
						"aud":   "right_audience",
						"sub":   "some-user",
						"azp":   clientID,
						"scope": scopes,
						"exp":   time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
		{
			testDescription: "when_client_id_claims_is_empty_and_azp_is_missing_use_client_id_for_client_id",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       nil,
					clientIDClaims: nil,
					jwtClaims: jwt.MapClaims{
						"iss":       "right_issuer",
						"aud":       "right_audience",
						"sub":       "some-user",
						"client_id": clientID,
						"scope":     scopes,
						"exp":       time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
		{
			testDescription: "when_client_id_claims_is_set_use_first_existing_claim_as_client_id",
			testSetup: func() (*RemoteOidcAuthenticator, context.Context, Config, error) {
				return quickConfigSetup(Config{
					jwkKid:         "kid_2",
					jwtKid:         "kid_2",
					issuerURL:      "right_issuer",
					audience:       "right_audience",
					issuerAliases:  nil,
					subjects:       nil,
					clientIDClaims: []string{"custom_claim", "custom_claim_2"},
					jwtClaims: jwt.MapClaims{
						"iss":            "right_issuer",
						"aud":            "right_audience",
						"sub":            "some-user",
						"custom_claim_2": customClientID,
						"scope":          scopes,
						"exp":            time.Now().Add(10 * time.Minute).Unix(),
					},
					privateKeyOverride: nil,
				})
			},
		},
	}

	for _, testC := range successTestCases {
		t.Run(testC.testDescription, func(t *testing.T) {
			oidc, requestContext, config, err := testC.testSetup()
			if err != nil {
				t.Fatal(err)
			}
			authClaims, err := oidc.Authenticate(requestContext)
			require.NoError(t, err)

			// only verify subjects when authn.oidc.subjects is not empty
			// when it is empty, it indicates any 'sub' should pass
			if len(oidc.Subjects) != 0 {
				require.Equal(t, "openfga client", authClaims.Subject)
			}

			// only verify default clientIDClaims when clientIDClaims are not set,
			// or are set to the defaults
			if config.clientIDClaims == nil || config.clientIDClaims[0] == azpClientIDClaims[0] {
				require.Equal(t, clientID, authClaims.ClientID)
			} else {
				require.Equal(t, customClientID, authClaims.ClientID)
			}

			scopesList := strings.Split(scopes, " ")
			require.Len(t, authClaims.Scopes, len(scopesList))
			for _, scope := range scopesList {
				_, ok := authClaims.Scopes[scope]
				require.True(t, ok)
			}
		})
	}
}

func TestNewRemoteOidcAuthenticator_RequiresIssuerAndAudience(t *testing.T) {
	tests := []struct {
		name        string
		issuer      string
		audience    string
		expectedErr error
	}{
		{
			name:        "empty_issuer_returns_error",
			issuer:      "",
			audience:    "some-audience",
			expectedErr: ErrMissingIssuer,
		},
		{
			name:        "empty_audience_returns_error",
			issuer:      "https://issuer.example.com",
			audience:    "",
			expectedErr: ErrMissingAudience,
		},
		{
			name:        "both_empty_returns_issuer_error_first",
			issuer:      "",
			audience:    "",
			expectedErr: ErrMissingIssuer,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewRemoteOidcAuthenticator(tc.issuer, nil, tc.audience, nil, nil)
			require.ErrorIs(t, err, tc.expectedErr)
		})
	}

	t.Run("valid_issuer_and_audience_constructs_successfully", func(t *testing.T) {
		orig := fetchJWKs
		t.Cleanup(func() { fetchJWKs = orig })
		_, publicKey := generateJWTSignatureKeys()
		fetchJWKs = fetchKeysMock(publicKey, "kid_1")
		_, err := NewRemoteOidcAuthenticator("https://issuer.example.com", nil, "some-audience", nil, nil)
		require.NoError(t, err)
	})

	// whitespace is a valid StringOrURI per RFC 7519 §4.1.1 and §4.1.3; whitespace-only issuer and audience must be accepted
	t.Run("whitespace_issuer_is_valid", func(t *testing.T) {
		orig := fetchJWKs
		t.Cleanup(func() { fetchJWKs = orig })
		_, publicKey := generateJWTSignatureKeys()
		fetchJWKs = fetchKeysMock(publicKey, "kid_1")
		_, err := NewRemoteOidcAuthenticator("   ", nil, "some-audience", nil, nil)
		require.NoError(t, err)
	})

	t.Run("whitespace_audience_is_valid", func(t *testing.T) {
		orig := fetchJWKs
		t.Cleanup(func() { fetchJWKs = orig })
		_, publicKey := generateJWTSignatureKeys()
		fetchJWKs = fetchKeysMock(publicKey, "kid_1")
		_, err := NewRemoteOidcAuthenticator("https://issuer.example.com", nil, "   ", nil, nil)
		require.NoError(t, err)
	})
}

type Config struct {
	jwkKid             string
	jwtKid             string
	issuerURL          string
	audience           string
	issuerAliases      []string
	subjects           []string
	clientIDClaims     []string
	jwtClaims          jwt.MapClaims
	privateKeyOverride *rsa.PrivateKey
}

// quickConfigSetup sets up a basic configuration for testing purposes.
func quickConfigSetup(c Config) (*RemoteOidcAuthenticator, context.Context, Config, error) {
	// Generate JWT signature keys
	privateKey, publicKey := generateJWTSignatureKeys()
	if c.privateKeyOverride != nil {
		privateKey = c.privateKeyOverride
	}
	// assign mocked JWKS fetching function to global function
	fetchJWKs = fetchKeysMock(publicKey, c.jwkKid)

	// Initialize RemoteOidcAuthenticator
	oidc, err := NewRemoteOidcAuthenticator(c.issuerURL, c.issuerAliases, c.audience, c.subjects, c.clientIDClaims)
	if err != nil {
		return nil, nil, c, err
	}

	// Generate JWT token
	token := generateJWT(privateKey, c.jwtKid, c.jwtClaims)

	// Generate context with JWT token
	requestContext := generateContext(token)

	return oidc, requestContext, c, nil
}

func generateContext(token string) context.Context {
	md := metadata.Pairs("authorization", "Bearer "+token)
	return metadata.NewIncomingContext(context.Background(), md)
}

// generateJWTSignatureKeys generates a private key for signing JWT tokens
// and a corresponding public key for verifying JWT token signatures.
func generateJWTSignatureKeys() (*rsa.PrivateKey, *rsa.PublicKey) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		log.Fatal("Private key cannot be created.", err.Error())
	}
	return privateKey, &privateKey.PublicKey
}

// fetchKeysMock returns a function that sets up a mock JWKS.
func fetchKeysMock(publicKey *rsa.PublicKey, kid string) func(oidc *RemoteOidcAuthenticator) error {
	// Create a keyfunc with the given RSA public key and RS256 algorithm
	givenKeys := keyfunc.NewGivenCustom(publicKey, keyfunc.GivenKeyOptions{
		Algorithm: "RS256",
	})
	// Return a function that sets up the mock JWKS with the provided kid
	return func(oidc *RemoteOidcAuthenticator) error {
		jwks := keyfunc.NewGiven(map[string]keyfunc.GivenKey{
			kid: givenKeys,
		})
		oidc.JWKs = jwks
		return nil
	}
}

// generateJWT generates Json Web Tokens signed with the provided privateKey.
func generateJWT(privateKey *rsa.PrivateKey, kid string, claims jwt.MapClaims) string {
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = kid
	signedToken, err := token.SignedString(privateKey)
	if err != nil {
		log.Fatal("Failed to sign JWT token:", err)
	}
	return signedToken
}

// TestRemoteOidcAuthenticator_RefreshUnknownKID verifies that when the issuer
// rotates signing keys, a JWT signed by a kid that wasn't present at startup
// is accepted after the JWKS cache refreshes.
func TestRemoteOidcAuthenticator_RefreshUnknownKID(t *testing.T) {
	withRealFetchJWK(t)

	privKey1, pubKey1 := generateJWTSignatureKeys()
	privKey2, pubKey2 := generateJWTSignatureKeys()

	server := newJWKSTestServer(map[string]*rsa.PublicKey{"kid_1": pubKey1})
	defer server.close()

	oidc, err := NewRemoteOidcAuthenticator(server.server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer oidc.Close()

	// Sanity: a token signed by the originally-known key validates.
	token1 := generateJWT(privKey1, "kid_1", jwt.MapClaims{
		"iss": server.server.URL,
		"aud": "aud",
		"sub": "some-user",
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	})
	_, err = oidc.Authenticate(generateContext(token1))
	require.NoError(t, err)

	hitsBeforeRotation := server.hits()

	// Issuer rotates: add kid_2 to the JWKS endpoint.
	server.setKey("kid_2", pubKey2)

	token2 := generateJWT(privKey2, "kid_2", jwt.MapClaims{
		"iss": server.server.URL,
		"aud": "aud",
		"sub": "some-user",
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	})

	// keyfunc refreshes asynchronously when an unknown kid is seen, so the
	// first Authenticate may still fail; subsequent calls should succeed
	// once the background refresh lands.
	require.Eventually(t, func() bool {
		_, err := oidc.Authenticate(generateContext(token2))
		return err == nil
	}, 5*time.Second, 50*time.Millisecond, "expected JWKS refresh to pick up rotated kid_2")

	require.Greater(t, server.hits(), hitsBeforeRotation,
		"JWKS endpoint should have been re-fetched after an unknown kid was presented")
}

// TestRemoteOidcAuthenticator_TokenWithoutKidRefreshesAfterRotation verifies that a JWT without a
// `kid`, signed by a key added to the JWKS after startup, is accepted after a JWKS refresh.
func TestRemoteOidcAuthenticator_TokenWithoutKidRefreshesAfterRotation(t *testing.T) {
	withRealFetchJWK(t)

	_, pubKey1 := generateJWTSignatureKeys()
	privKey2, pubKey2 := generateJWTSignatureKeys()

	server := newJWKSTestServer(map[string]*rsa.PublicKey{"kid_1": pubKey1})
	defer server.close()

	oidc, err := NewRemoteOidcAuthenticator(server.server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer oidc.Close()

	server.setKey("kid_2", pubKey2)
	hitsBeforeAuth := server.hits()

	token := generateJWTWithoutKid(t, privKey2, jwt.MapClaims{
		"iss": server.server.URL,
		"aud": "aud",
		"sub": "some-user",
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	})

	_, err = oidc.Authenticate(generateContext(token))
	require.NoError(t, err)
	require.Greater(t, server.hits(), hitsBeforeAuth, "JWKS endpoint should have been re-fetched")
}

// TestRemoteOidcAuthenticator_TokenWithoutKidCanceledRequest verifies that a request that is already
// canceled does not trigger a JWKS refresh.
func TestRemoteOidcAuthenticator_TokenWithoutKidCanceledRequest(t *testing.T) {
	withRealFetchJWK(t)

	_, pubKey1 := generateJWTSignatureKeys()
	privKey2, pubKey2 := generateJWTSignatureKeys()

	server := newJWKSTestServer(map[string]*rsa.PublicKey{"kid_1": pubKey1})
	defer server.close()

	oidc, err := NewRemoteOidcAuthenticator(server.server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer oidc.Close()

	server.setKey("kid_2", pubKey2)
	hitsBeforeAuth := server.hits()

	token := generateJWTWithoutKid(t, privKey2, jwt.MapClaims{
		"iss": server.server.URL,
		"aud": "aud",
		"sub": "some-user",
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	})

	ctx, cancel := context.WithCancel(generateContext(token))
	cancel()

	_, err = oidc.Authenticate(ctx)
	require.Error(t, err)
	require.Equal(t, hitsBeforeAuth, server.hits(), "a canceled request should not refresh the JWKS")
}

// TestRemoteOidcAuthenticator_RefreshRateLimit verifies that a burst of JWTs
// with different unknown kids triggers at most one JWKS refresh within the
// rate-limit window.
func TestRemoteOidcAuthenticator_RefreshRateLimit(t *testing.T) {
	withRealFetchJWK(t)

	originalLimit := jwkRefreshRateLimit
	jwkRefreshRateLimit = 2 * time.Second
	t.Cleanup(func() { jwkRefreshRateLimit = originalLimit })

	_, pubKey1 := generateJWTSignatureKeys()

	server := newJWKSTestServer(map[string]*rsa.PublicKey{"kid_1": pubKey1})
	defer server.close()

	oidc, err := NewRemoteOidcAuthenticator(server.server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer oidc.Close()

	// Use a single RSA key for the whole burst. The signature is never
	// validated (none of these kids are in the JWKS), so key material is
	// irrelevant — only the distinct `kid` header matters. Generating one
	// key keeps the burst tight inside the jwkRefreshRateLimit window.
	const burst = 5
	privKey, _ := generateJWTSignatureKeys()

	hitsBeforeBurst := server.hits()

	// Burst several JWTs with distinct unknown kids in quick succession.
	for i := 0; i < burst; i++ {
		token := generateJWT(privKey, fmt.Sprintf("unknown_kid_%d", i), jwt.MapClaims{
			"iss": server.server.URL,
			"aud": "aud",
			"sub": "some-user",
			"exp": time.Now().Add(10 * time.Minute).Unix(),
		})
		_, _ = oidc.Authenticate(generateContext(token))
	}

	// Wait for the (single) in-flight refresh to land.
	require.Eventually(t, func() bool {
		return server.hits() > hitsBeforeBurst
	}, 2*time.Second, 25*time.Millisecond, "expected at least one refresh after burst of unknown kids")

	// Give a brief grace window to catch any extra refreshes that might fire.
	time.Sleep(200 * time.Millisecond)

	extras := server.hits() - hitsBeforeBurst
	require.Equal(t, int32(1), extras,
		"RefreshRateLimit should bound extra JWKS refreshes to one within the window, got %d", extras)
}

// rsaPublicKeyToJWK encodes an RSA public key as a JWK (RFC 7517) entry.
func rsaPublicKeyToJWK(kid string, pub *rsa.PublicKey) map[string]string {
	return map[string]string{
		"kty": "RSA",
		"use": "sig",
		"alg": "RS256",
		"kid": kid,
		"n":   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()),
	}
}

// jwksTestServer serves /.well-known/openid-configuration and a JWKS endpoint
// backed by a mutable key set. It counts hits to the JWKS endpoint so tests
// can assert on refresh behavior.
type jwksTestServer struct {
	mu       sync.Mutex
	keys     map[string]*rsa.PublicKey
	jwksHits int32
	server   *httptest.Server
}

func newJWKSTestServer(initial map[string]*rsa.PublicKey) *jwksTestServer {
	j := &jwksTestServer{keys: make(map[string]*rsa.PublicKey)}
	for k, v := range initial {
		j.keys[k] = v
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&j.jwksHits, 1)
		j.mu.Lock()
		defer j.mu.Unlock()
		jwkList := make([]map[string]string, 0, len(j.keys))
		for kid, pk := range j.keys {
			jwkList = append(jwkList, rsaPublicKeyToJWK(kid, pk))
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": jwkList})
	})
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"issuer":   j.server.URL,
			"jwks_uri": j.server.URL + "/jwks",
		})
	})

	j.server = httptest.NewServer(mux)
	return j
}

func (j *jwksTestServer) setKey(kid string, pk *rsa.PublicKey) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.keys[kid] = pk
}

func (j *jwksTestServer) hits() int32 {
	return atomic.LoadInt32(&j.jwksHits)
}

func (j *jwksTestServer) close() {
	j.server.Close()
}

// withRealFetchJWK ensures the package-level fetchJWKs is the real one for
// this test, even if a prior test mutated it.
func withRealFetchJWK(t *testing.T) {
	t.Helper()
	prev := fetchJWKs
	fetchJWKs = fetchJWK
	t.Cleanup(func() { fetchJWKs = prev })
}

// generateJWTWithoutKid generates a JSON Web Token that has no `kid` header.
func generateJWTWithoutKid(t *testing.T, privateKey *rsa.PrivateKey, claims jwt.MapClaims) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	signedToken, err := token.SignedString(privateKey)
	require.NoError(t, err)
	return signedToken
}

// TestRemoteOidcAuthenticator_TokenWithoutKid verifies that a JWT without a `kid` header is checked
// against every key of the JWKS, and rejected when none of them verifies it.
func TestRemoteOidcAuthenticator_TokenWithoutKid(t *testing.T) {
	claims := func() jwt.MapClaims {
		return jwt.MapClaims{
			"iss":   "right_issuer",
			"aud":   "right_audience",
			"sub":   "some-user",
			"scope": "read write",
			"exp":   time.Now().Add(10 * time.Minute).Unix(),
		}
	}
	privateKey1, publicKey1 := generateJWTSignatureKeys()
	privateKey2, publicKey2 := generateJWTSignatureKeys()
	otherPrivateKey, _ := generateJWTSignatureKeys()

	newAuthenticator := func(t *testing.T) *RemoteOidcAuthenticator {
		t.Helper()
		original := fetchJWKs
		t.Cleanup(func() { fetchJWKs = original })
		fetchJWKs = func(oidc *RemoteOidcAuthenticator) error {
			oidc.JWKs = keyfunc.NewGiven(map[string]keyfunc.GivenKey{
				"kid_1": keyfunc.NewGivenCustom(publicKey1, keyfunc.GivenKeyOptions{Algorithm: "RS256"}),
				"kid_2": keyfunc.NewGivenCustom(publicKey2, keyfunc.GivenKeyOptions{Algorithm: "RS256"}),
			})
			return nil
		}
		authenticator, err := NewRemoteOidcAuthenticator("right_issuer", nil, "right_audience", nil, nil)
		require.NoError(t, err)
		return authenticator
	}

	t.Run("accepts_a_token_signed_by_the_first_key", func(t *testing.T) {
		authenticator := newAuthenticator(t)
		authClaims, err := authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, privateKey1, claims())))
		require.NoError(t, err)
		require.Equal(t, "some-user", authClaims.Subject)
	})

	t.Run("accepts_a_token_signed_by_the_second_key", func(t *testing.T) {
		authenticator := newAuthenticator(t)
		_, err := authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, privateKey2, claims())))
		require.NoError(t, err)
	})

	t.Run("accepts_a_token_with_an_empty_kid", func(t *testing.T) {
		authenticator := newAuthenticator(t)
		_, err := authenticator.Authenticate(generateContext(generateJWT(privateKey2, "", claims())))
		require.NoError(t, err)
	})

	t.Run("rejects_a_token_signed_by_a_key_that_is_not_in_the_JWKS", func(t *testing.T) {
		authenticator := newAuthenticator(t)
		_, err := authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, otherPrivateKey, claims())))
		require.Equal(t, errInvalidClaims, err)
	})

	t.Run("still_rejects_a_token_whose_kid_is_not_in_the_JWKS", func(t *testing.T) {
		authenticator := newAuthenticator(t)
		_, err := authenticator.Authenticate(generateContext(generateJWT(privateKey1, "unknown", claims())))
		require.Equal(t, errInvalidClaims, err)
	})

	t.Run("rejects_a_token_whose_kid_is_not_a_string", func(t *testing.T) {
		for _, kid := range []any{123, nil} {
			authenticator := newAuthenticator(t)
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims())
			token.Header["kid"] = kid
			signedToken, err := token.SignedString(privateKey1)
			require.NoError(t, err)
			_, err = authenticator.Authenticate(generateContext(signedToken))
			require.Equal(t, errInvalidClaims, err, "kid %v", kid)
		}
	})

	t.Run("rejects_a_token_without_kid_when_the_JWKS_has_no_keys", func(t *testing.T) {
		authenticator := newAuthenticator(t)
		authenticator.JWKs = keyfunc.NewGiven(map[string]keyfunc.GivenKey{})
		_, err := authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, privateKey1, claims())))
		require.Equal(t, errInvalidClaims, err)
	})
}

// TestRemoteOidcAuthenticator_TokenWithoutKidIgnoresEncryptionKeys verifies that a key marked for
// encryption in the JWKS is not used to verify a token without a `kid`, the same as for a token
// that names the key.
func TestRemoteOidcAuthenticator_TokenWithoutKidIgnoresEncryptionKeys(t *testing.T) {
	withRealFetchJWK(t)

	encPrivateKey, encPublicKey := generateJWTSignatureKeys()
	sigPrivateKey, sigPublicKey := generateJWTSignatureKeys()

	encJWK := rsaPublicKeyToJWK("enc_key", encPublicKey)
	encJWK["use"] = "enc"
	delete(encJWK, "alg")
	sigJWK := rsaPublicKeyToJWK("sig_key", sigPublicKey)

	mux := http.NewServeMux()
	var server *httptest.Server
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{encJWK, sigJWK}})
	})
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": server.URL, "jwks_uri": server.URL + "/jwks"})
	})
	server = httptest.NewServer(mux)
	defer server.Close()

	authenticator, err := NewRemoteOidcAuthenticator(server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer authenticator.Close()

	claims := func() jwt.MapClaims {
		return jwt.MapClaims{"iss": server.URL, "aud": "aud", "exp": time.Now().Add(10 * time.Minute).Unix()}
	}

	_, err = authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, sigPrivateKey, claims())))
	require.NoError(t, err)

	_, err = authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, encPrivateKey, claims())))
	require.Equal(t, errInvalidClaims, err)
}

// TestRemoteOidcAuthenticator_TokenWithoutKidNoRefreshOnOtherFailures verifies that a token without a
// `kid` whose signature verifies, or whose algorithm is not allowed, is rejected without a JWKS refresh.
func TestRemoteOidcAuthenticator_TokenWithoutKidNoRefreshOnOtherFailures(t *testing.T) {
	withRealFetchJWK(t)

	privKey, pubKey := generateJWTSignatureKeys()
	server := newJWKSTestServer(map[string]*rsa.PublicKey{"kid_1": pubKey})
	defer server.close()

	claims := func(aud string, exp time.Time) jwt.MapClaims {
		return jwt.MapClaims{"iss": server.server.URL, "aud": aud, "sub": "some-user", "exp": exp.Unix()}
	}
	rs384Token, err := jwt.NewWithClaims(jwt.SigningMethodRS384, claims("aud", time.Now().Add(10*time.Minute))).SignedString(privKey)
	require.NoError(t, err)

	tokens := map[string]string{
		"expired":           generateJWTWithoutKid(t, privKey, claims("aud", time.Now().Add(-10*time.Minute))),
		"wrong_audience":    generateJWTWithoutKid(t, privKey, claims("other", time.Now().Add(10*time.Minute))),
		"disallowed_method": rs384Token,
	}
	for name, token := range tokens {
		t.Run(name, func(t *testing.T) {
			// A new authenticator per case, so the refresh rate limit of one case doesn't hide another.
			oidc, err := NewRemoteOidcAuthenticator(server.server.URL, nil, "aud", nil, nil)
			require.NoError(t, err)
			defer oidc.Close()

			hitsBefore := server.hits()
			_, err = oidc.Authenticate(generateContext(token))
			require.Equal(t, errInvalidClaims, err)
			require.Equal(t, hitsBefore, server.hits(), "the JWKS should not be refreshed")
		})
	}
}

// TestRemoteOidcAuthenticator_TokenWithoutKidSeveralKeysWithoutKid verifies that a token without a
// `kid` is checked against every key of a JWKS whose keys have no `kid` either.
func TestRemoteOidcAuthenticator_TokenWithoutKidSeveralKeysWithoutKid(t *testing.T) {
	withRealFetchJWK(t)

	privKey1, pubKey1 := generateJWTSignatureKeys()
	privKey2, pubKey2 := generateJWTSignatureKeys()
	encPrivKey, encPubKey := generateJWTSignatureKeys()
	otherPrivKey, _ := generateJWTSignatureKeys()

	jwk1 := rsaPublicKeyToJWK("", pubKey1)
	delete(jwk1, "kid")
	jwk2 := rsaPublicKeyToJWK("", pubKey2)
	delete(jwk2, "kid")
	encJWK := rsaPublicKeyToJWK("", encPubKey)
	delete(encJWK, "kid")
	encJWK["use"] = "enc"

	mux := http.NewServeMux()
	var server *httptest.Server
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{jwk1, jwk2, encJWK}})
	})
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": server.URL, "jwks_uri": server.URL + "/jwks"})
	})
	server = httptest.NewServer(mux)
	defer server.Close()

	authenticator, err := NewRemoteOidcAuthenticator(server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer authenticator.Close()

	claims := func() jwt.MapClaims {
		return jwt.MapClaims{"iss": server.URL, "aud": "aud", "exp": time.Now().Add(10 * time.Minute).Unix()}
	}

	for _, key := range []*rsa.PrivateKey{privKey1, privKey2} {
		_, err = authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, key, claims())))
		require.NoError(t, err)
	}
	for _, key := range []*rsa.PrivateKey{encPrivKey, otherPrivKey} {
		_, err = authenticator.Authenticate(generateContext(generateJWTWithoutKid(t, key, claims())))
		require.Equal(t, errInvalidClaims, err)
	}
}

// TestRemoteOidcAuthenticator_TokenWithoutKidConcurrentRefresh sends kid-less tokens from several
// goroutines while the issuer keeps adding keys and bad tokens keep triggering JWKS refreshes, so
// that `go test -race` catches any unsynchronized read of the raw JWKS.
func TestRemoteOidcAuthenticator_TokenWithoutKidConcurrentRefresh(t *testing.T) {
	withRealFetchJWK(t)

	prevRateLimit := jwkRefreshRateLimit
	jwkRefreshRateLimit = time.Millisecond
	t.Cleanup(func() { jwkRefreshRateLimit = prevRateLimit })

	privKey, pubKey := generateJWTSignatureKeys()
	otherPrivKey, _ := generateJWTSignatureKeys()
	_, extraPubKeyA := generateJWTSignatureKeys()
	_, extraPubKeyB := generateJWTSignatureKeys()

	server := newJWKSTestServer(map[string]*rsa.PublicKey{"kid_1": pubKey})
	defer server.close()

	oidc, err := NewRemoteOidcAuthenticator(server.server.URL, nil, "aud", nil, nil)
	require.NoError(t, err)
	defer oidc.Close()

	claims := jwt.MapClaims{
		"iss": server.server.URL,
		"aud": "aud",
		"sub": "some-user",
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	}
	good := generateJWTWithoutKid(t, privKey, claims)
	bad := generateJWTWithoutKid(t, otherPrivKey, claims)

	// A refresh only replaces the raw JWKS when its content changed, so keep flipping one key.
	stop := make(chan struct{})
	rotated := make(chan struct{})
	go func() {
		defer close(rotated)
		for n := 0; ; n++ {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				if n%2 == 0 {
					server.setKey("extra", extraPubKeyA)
				} else {
					server.setKey("extra", extraPubKeyB)
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if (i+j)%2 == 0 {
					_, err := oidc.Authenticate(generateContext(good))
					assert.NoError(t, err)
				} else {
					_, err := oidc.Authenticate(generateContext(bad))
					assert.Error(t, err)
				}
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	<-rotated
	require.Greater(t, server.hits(), int32(1), "bad kid-less tokens should have refreshed the JWKS")
}
