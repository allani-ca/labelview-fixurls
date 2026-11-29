package origin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// errNoLabelerService marks a resolved, authoritative DID document that does
// not advertise an AtprotoLabeler service endpoint.
var errNoLabelerService = errors.New("DID document advertises no AtprotoLabeler service")

type didDocument struct {
	ID      string `json:"id"`
	Service []struct {
		ID              string `json:"id"`
		Type            string `json:"type"`
		ServiceEndpoint string `json:"serviceEndpoint"`
	} `json:"service"`
}

// resolveDIDEndpoint fetches the labeler's DID document and returns the
// endpoint it advertises for the ATProtoLabeler service. did:plc documents
// come from the operator-configured resolver; did:web documents are fetched
// from the labeler's own domain through the guarded client. Other DID
// methods have no fetchable document.
func (engine *Engine) resolveDIDEndpoint(ctx context.Context, didString string) (string, error) {
	did, err := syntax.ParseDID(didString)
	if err != nil {
		return "", err
	}
	documentURL := ""
	client := engine.guarded
	switch did.Method() {
	case "plc":
		base, parseErr := url.Parse(engine.config.DIDResolver)
		if parseErr != nil {
			return "", parseErr
		}
		documentURL = base.JoinPath(string(did)).String()
		client = engine.resolver
	case "web":
		authority := didAuthority(did)
		if authority == "" {
			return "", fmt.Errorf("did:web identifier %s has no valid domain", didString)
		}
		baseURL := "https://" + authority
		if err := engine.validateEndpoint(baseURL); err != nil {
			return "", fmt.Errorf("did:web origin %s: %w", didString, err)
		}
		documentURL = baseURL + "/.well-known/did.json"
	default:
		return "", fmt.Errorf("DID method %q has no supported endpoint resolution", did.Method())
	}
	body, err := fetchDocument(ctx, client, documentURL)
	if err != nil {
		return "", err
	}
	var document didDocument
	if err := json.Unmarshal(body, &document); err != nil {
		return "", fmt.Errorf("decode DID document for %s: %w", didString, err)
	}
	if document.ID != "" && document.ID != didString {
		return "", fmt.Errorf("DID document id %q does not match %s", document.ID, didString)
	}
	for _, service := range document.Service {
		if service.Type == atProtoLabelerType && service.ServiceEndpoint != "" {
			return service.ServiceEndpoint, nil
		}
	}
	return "", fmt.Errorf("DID document for %s: %w", didString, errNoLabelerService)
}

func didAuthority(did syntax.DID) string {
	parts := strings.SplitN(string(did), ":", 3)
	if len(parts) < 3 || parts[2] == "" || strings.Contains(parts[2], ":") {
		return ""
	}
	authority, err := url.PathUnescape(parts[2])
	if err != nil {
		return ""
	}
	authority = strings.ToLower(authority)
	if strings.ContainsAny(authority, "/?#@ \t\r\n") {
		return ""
	}
	return authority
}
