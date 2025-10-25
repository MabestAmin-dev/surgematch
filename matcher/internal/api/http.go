package api

import (
    "encoding/json"
    "log"
    "net/http"

    "matcher/internal/storage"
)

type Server struct {
    store *storage.RedisStore
}

func NewServer(store *storage.RedisStore) *Server {
    return &Server{store: store}
}

func (s *Server) Routes() http.Handler {
    mux := http.NewServeMux()
    mux.HandleFunc("/matches/rider/", s.handleMatchForRider)
    mux.HandleFunc("/matches/driver/", s.handleMatchForDriver)
    mux.HandleFunc("/drivers/", s.handleDriver)
    return mux
}

func (s *Server) handleMatchForRider(w http.ResponseWriter, r *http.Request) {
    id := r.URL.Path[len("/matches/rider/"):]
    record, err := s.store.MatchForRider(r.Context(), id)
    if err != nil {
        http.Error(w, err.Error(), http.StatusNotFound)
        return
    }
    writeJSON(w, record)
}

func (s *Server) handleMatchForDriver(w http.ResponseWriter, r *http.Request) {
    id := r.URL.Path[len("/matches/driver/"):]
    record, err := s.store.MatchForDriver(r.Context(), id)
    if err != nil {
        http.Error(w, err.Error(), http.StatusNotFound)
        return
    }
    writeJSON(w, record)
}

func (s *Server) handleDriver(w http.ResponseWriter, r *http.Request) {
    id := r.URL.Path[len("/drivers/"):]
    record, err := s.store.Driver(r.Context(), id)
    if err != nil {
        http.Error(w, err.Error(), http.StatusNotFound)
        return
    }
    writeJSON(w, record)
}

func writeJSON(w http.ResponseWriter, payload interface{}) {
    w.Header().Set("Content-Type", "application/json")
    if err := json.NewEncoder(w).Encode(payload); err != nil {
        log.Printf("marshal response: %v", err)
    }
}
