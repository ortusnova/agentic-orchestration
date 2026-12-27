package otlp

import (
	"net/http"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// RegisterSecrets registers the session token, secret-named environment
// variables, and export header values on redactor so they never leave as
// telemetry.
func RegisterSecrets(redactor *secret.Redactor, sessionToken secret.Secret, environ []string, headers http.Header) {
	if redactor == nil {
		return
	}
	if !sessionToken.IsEmpty() {
		redactor.AddSource("session token", sessionToken.Expose())
	}
	redactor.AddEnviron(environ)
	for name, values := range headers {
		for _, v := range values {
			redactor.AddSource("telemetry header "+name, v)
		}
	}
}
