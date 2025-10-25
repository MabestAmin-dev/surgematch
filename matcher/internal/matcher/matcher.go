package matcher

import (
    "context"
    "math"
    "time"

    "github.com/prometheus/client_golang/prometheus"

    "matcher/internal/models"
    "matcher/internal/storage"
)

type Service struct {
    store          *storage.RedisStore
    radiusMeters   float64
    maxCandidates  int
    matchHistogram prometheus.Observer
    etaHistogram   prometheus.Observer
}

func NewService(store *storage.RedisStore, radius float64, maxCandidates int, matchHistogram prometheus.Observer, etaHistogram prometheus.Observer) *Service {
    return &Service{
        store:          store,
        radiusMeters:   radius,
        maxCandidates:  maxCandidates,
        matchHistogram: matchHistogram,
        etaHistogram:   etaHistogram,
    }
}

func (s *Service) HandleDriver(ctx context.Context, event models.DriverEvent) error {
    return s.store.AddDriver(ctx, event.ID, event.Lat, event.Lon)
}

func (s *Service) HandleRider(ctx context.Context, event models.RiderEvent) (*models.Match, error) {
    candidates, err := s.store.NearbyDrivers(ctx, event.Lat, event.Lon, s.radiusMeters, s.maxCandidates)
    if err != nil {
        return nil, err
    }
    if len(candidates) == 0 {
        return nil, nil
    }
    best := candidates[0]
    distance := haversineMeters(event.Lat, event.Lon, best.Lat, best.Lon)
    eta := estimateETASeconds(distance)
    match := &models.Match{
        RiderID:   event.ID,
        DriverID:  best.ID,
        Distance:  distance,
        Duration:  eta,
        Latitude:  event.Lat,
        Longitude: event.Lon,
        CreatedAt: time.Now().UTC(),
    }
    if err := s.store.RecordMatch(ctx, event.ID, best.ID, distance, eta); err != nil {
        return nil, err
    }
    if err := s.store.RemoveDriver(ctx, best.ID); err != nil {
        return nil, err
    }
    s.matchHistogram.Observe(distance)
    s.etaHistogram.Observe(eta)
    return match, nil
}

func haversineMeters(lat1, lon1, lat2, lon2 float64) float64 {
    const earthRadius = 6371000.0
    toRad := func(deg float64) float64 { return deg * math.Pi / 180 }
    lat1R, lon1R := toRad(lat1), toRad(lon1)
    lat2R, lon2R := toRad(lat2), toRad(lon2)
    dLat := lat2R - lat1R
    dLon := lon2R - lon1R
    a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1R)*math.Cos(lat2R)*math.Sin(dLon/2)*math.Sin(dLon/2)
    c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
    return earthRadius * c
}

func estimateETASeconds(distanceMeters float64) float64 {
    const averageSpeedMS = 13.8889 // ~50 km/h
    return distanceMeters / averageSpeedMS
}
