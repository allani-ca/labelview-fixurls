package origin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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

type slingshotServiceResponse struct {
	Endpoint string `json:"endpoint"`
}

type xrpcErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// resolveDIDEndpoint resolves the labeler's advertised AtprotoLabeler service
// endpoint. When Config.SlingshotURL is configured, both did:plc and did:web
// identifiers are resolved through Slingshot's
// com.bad-example.identity.resolveService endpoint. Otherwise, did:plc
// documents come from the operator-configured PLC resolver and did:web
// documents are fetched from the labeler's own domain through the guarded
// client. Other DID methods have no supported resolution.
func (engine *Engine) resolveDIDEndpoint(ctx context.Context, didString string) (string, error) {
	did, err := syntax.ParseDID(didString)
	if err != nil {
		return "", err
	}
	switch did.Method() {
	case "plc":
	case "web":
		authority := didAuthority(did)
		if authority == "" {
			return "", fmt.Errorf("did:web identifier %s has no valid domain", didString)
		}
		if err := engine.validateEndpoint("https://" + authority); err != nil {
			return "", fmt.Errorf("did:web origin %s: %w", didString, err)
		}
	default:
		return "", fmt.Errorf("DID method %q has no supported endpoint resolution", did.Method())
	}

	if engine.config.SlingshotURL != "" {
		return engine.resolveSlingshotEndpoint(ctx, did)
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
		documentURL = "https://" + didAuthority(did) + "/.well-known/did.json"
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

func (engine *Engine) resolveSlingshotEndpoint(ctx context.Context, did syntax.DID) (string, error) {
	base, err := url.Parse(engine.config.SlingshotURL)
	if err != nil {
		return "", err
	}
	requestURL := base.JoinPath(slingshotResolveServicePath)
	query := url.Values{}
	query.Set("did", string(did))
	query.Set("id", atProtoLabelerServiceID)
	query.Set("type", atProtoLabelerType)
	requestURL.RawQuery = query.Encode()

	reqCtx, cancel := context.WithTimeout(ctx, DefaultDialTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(reqCtx, http.MethodGet, requestURL.String(), nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("Accept", "application/json")
	response, err := engine.resolver.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()

	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if response.StatusCode == http.StatusOK {
		var result slingshotServiceResponse
		if err := json.Unmarshal(body, &result); err != nil {
			return "", fmt.Errorf("decode Slingshot service response for %s: %w", did, err)
		}
		if result.Endpoint == "" {
			return "", fmt.Errorf("Slingshot service response for %s has empty endpoint", did)
		}
		return result.Endpoint, nil
	}

	var xrpcErr xrpcErrorResponse
	_ = json.Unmarshal(body, &xrpcErr)
	if response.StatusCode == http.StatusBadRequest && xrpcErr.Error == "InvalidRequest" &&
		strings.Contains(xrpcErr.Message, "failed to match identity") {
		return "", fmt.Errorf("DID document for %s: %w", did, errNoLabelerService)
	}
	if xrpcErr.Error != "" {
		if xrpcErr.Message != "" {
			return "", fmt.Errorf("Slingshot resolveService for %s returned HTTP %d (%s: %s)",
				did, response.StatusCode, xrpcErr.Error, xrpcErr.Message)
		}
		return "", fmt.Errorf("Slingshot resolveService for %s returned HTTP %d (%s)",
			did, response.StatusCode, xrpcErr.Error)
	}
	return "", fmt.Errorf("Slingshot resolveService for %s returned HTTP %d", did, response.StatusCode)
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
