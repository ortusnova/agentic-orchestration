package httperrleak

import (
	"fmt"
	"net/http"
)

func writeError(w http.ResponseWriter, status int, msg string) {
	http.Error(w, msg, status)
}

func badHandlers(w http.ResponseWriter, err error) {
	http.Error(w, err.Error(), http.StatusInternalServerError)          // want "HTTP 5xx response leaks raw err.Error"
	http.Error(w, fmt.Sprintf("db: %s", err.Error()), 502)              // want "HTTP 5xx response leaks raw err.Error"
	writeError(w, http.StatusServiceUnavailable, "failed: "+err.Error()) // want "HTTP 5xx response leaks raw err.Error"
}

func goodHandlers(w http.ResponseWriter, err error) {
	http.Error(w, "internal error", http.StatusInternalServerError)
	http.Error(w, err.Error(), http.StatusBadRequest)
	writeError(w, http.StatusBadRequest, err.Error())
}
