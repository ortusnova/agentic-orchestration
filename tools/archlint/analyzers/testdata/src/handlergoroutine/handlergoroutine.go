package handlergoroutine

import "net/http"

func badHandler(w http.ResponseWriter, r *http.Request) {
	go func() { // want "untracked goroutine spawned directly inside HTTP handler"
		_ = r.Method
	}()
	w.WriteHeader(http.StatusAccepted)
}

func badInlineMux(mux *http.ServeMux) {
	mux.HandleFunc("POST /work", func(w http.ResponseWriter, r *http.Request) {
		go doWork() // want "untracked goroutine spawned directly inside HTTP handler"
		w.WriteHeader(http.StatusAccepted)
	})
}

func doWork() {}

func goodBackgroundWorker() {
	go doWork()
}
