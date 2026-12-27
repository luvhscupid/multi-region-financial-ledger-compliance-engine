// Package fakes stands in for the outside world: CRM, notifications and on-call
// alerts, each with a switch to make it misbehave. Object storage is real S3
// protocol: calls to /s3 are passed on to LocalStack, with a switch in between.
package fakes

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"
)

type State struct {
	Standing      map[string]string `json:"standing"`      // CRM: account -> standing
	Notifications map[string]int    `json:"notifications"` // payment -> messages sent
	Alerts        map[string]int    `json:"alerts"`        // payment -> alerts raised
	Traces        map[string]string `json:"traces"`        // request path -> last traceparent
	Calls         map[string]int    `json:"calls"`         // service -> calls that arrived
}

func Handler(s3URL string) http.Handler {
	target, err := url.Parse(s3URL)
	if err != nil {
		panic(err)
	}
	s3 := httputil.NewSingleHostReverseProxy(target)
	var mu sync.Mutex
	st := State{map[string]string{}, map[string]int{}, map[string]int{}, map[string]string{}, map[string]int{}}
	faults := map[string]string{} // service -> "hang" | "fail", and "lose-answer" for objects
	seen := map[string]bool{}

	// do applies the fault, then runs fn once per Idempotency-Key.
	do := func(service string, fn func(r *http.Request, body []byte)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			mu.Lock()
			fault := faults[service]
			st.Calls[service]++
			mu.Unlock()
			switch fault {
			case "hang":
				select {
				case <-time.After(35 * time.Second):
				case <-r.Context().Done():
				}
				return
			case "fail":
				http.Error(w, "simulated failure", 500)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			st.Traces[r.URL.Path] = r.Header.Get("traceparent")
			key := r.Header.Get("Idempotency-Key")
			// As strict as the real ones: a key seen before means "already done",
			// and then nothing changes, whatever the body says.
			if key == "" || !seen[key] {
				seen[key] = true
				fn(r, body)
			}
		}
	}
	field := func(b []byte, name string) string {
		var m map[string]string
		json.Unmarshal(b, &m)
		return m[name]
	}

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /crm/accounts/{id}", do("crm", func(r *http.Request, b []byte) { st.Standing[r.PathValue("id")] = field(b, "standing") }))
	mux.HandleFunc("/s3/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		fault := faults["objects"]
		st.Calls["objects"]++
		st.Traces[r.URL.Path] = r.Header.Get("traceparent")
		mu.Unlock()
		switch fault {
		case "fail":
			http.Error(w, "simulated failure", 500)
			return
		case "lose-answer": // the file is stored, but the caller never hears of it
			stored := httptest.NewRecorder()
			http.StripPrefix("/s3", s3).ServeHTTP(stored, r)
			fallthrough
		case "hang":
			select {
			case <-time.After(35 * time.Second):
			case <-r.Context().Done():
			}
			return
		}
		http.StripPrefix("/s3", s3).ServeHTTP(w, r)
	})
	mux.HandleFunc("POST /notify", do("notify", func(r *http.Request, b []byte) { st.Notifications[field(b, "payment_id")]++ }))
	mux.HandleFunc("POST /alerts", do("oncall", func(r *http.Request, b []byte) { st.Alerts[field(b, "payment_id")]++ }))
	mux.HandleFunc("POST /faults", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		clear(faults)
		if err := json.NewDecoder(r.Body).Decode(&faults); err != nil {
			http.Error(w, err.Error(), 400)
		}
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {})
	return mux
}
