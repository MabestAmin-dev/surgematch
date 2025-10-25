package storage

import (
    "context"
    "encoding/json"
    "fmt"
    "time"

    "github.com/redis/go-redis/v9"
)

type RedisStore struct {
    client *redis.Client
    ttl    time.Duration
}

type DriverInfo struct {
    ID        string    `json:"id"`
    Lat       float64   `json:"lat"`
    Lon       float64   `json:"lon"`
    UpdatedAt time.Time `json:"updated_at"`
}

type MatchRecord struct {
    RiderID   string    `json:"rider_id"`
    DriverID  string    `json:"driver_id"`
    Distance  float64   `json:"distance"`
    Duration  float64   `json:"duration"`
    CreatedAt time.Time `json:"created_at"`
}

func NewRedisStore(client *redis.Client, ttl time.Duration) *RedisStore {
    return &RedisStore{client: client, ttl: ttl}
}

func (s *RedisStore) SetNX(ctx context.Context, key string, ttl time.Duration) (bool, error) {
    return s.client.SetNX(ctx, key, 1, ttl).Result()
}

func (s *RedisStore) AddDriver(ctx context.Context, id string, lat, lon float64) error {
    geoKey := "drivers:geo"
    metaKey := fmt.Sprintf("driver:%s", id)
    info := DriverInfo{ID: id, Lat: lat, Lon: lon, UpdatedAt: time.Now().UTC()}
    payload, err := json.Marshal(info)
    if err != nil {
        return err
    }
    if err := s.client.GeoAdd(ctx, geoKey, &redis.GeoLocation{Name: id, Latitude: lat, Longitude: lon}).Err(); err != nil {
        return err
    }
    return s.client.Set(ctx, metaKey, payload, s.ttl).Err()
}

func (s *RedisStore) RemoveDriver(ctx context.Context, id string) error {
    geoKey := "drivers:geo"
    metaKey := fmt.Sprintf("driver:%s", id)
    if err := s.client.ZRem(ctx, geoKey, id).Err(); err != nil {
        return err
    }
    return s.client.Del(ctx, metaKey).Err()
}

func (s *RedisStore) NearbyDrivers(ctx context.Context, lat, lon float64, radius float64, limit int) ([]DriverInfo, error) {
    geoKey := "drivers:geo"
    locs, err := s.client.GeoRadius(ctx, geoKey, lon, lat, &redis.GeoRadiusQuery{
        Radius:    radius,
        Unit:      "m",
        WithDist:  true,
        Sort:      "ASC",
        Count:     limit,
        StoreDist: "",
    }).Result()
    if err != nil {
        return nil, err
    }
    drivers := make([]DriverInfo, 0, len(locs))
    for _, loc := range locs {
        metaKey := fmt.Sprintf("driver:%s", loc.Name)
        data, err := s.client.Get(ctx, metaKey).Bytes()
        if err != nil {
            continue
        }
        var info DriverInfo
        if err := json.Unmarshal(data, &info); err != nil {
            continue
        }
        drivers = append(drivers, info)
    }
    return drivers, nil
}

func (s *RedisStore) RecordMatch(ctx context.Context, riderID, driverID string, distance, duration float64) error {
    record := MatchRecord{
        RiderID:   riderID,
        DriverID:  driverID,
        Distance:  distance,
        Duration:  duration,
        CreatedAt: time.Now().UTC(),
    }
    payload, err := json.Marshal(record)
    if err != nil {
        return err
    }
    if err := s.client.Set(ctx, fmt.Sprintf("match:%s", riderID), payload, 24*time.Hour).Err(); err != nil {
        return err
    }
    return s.client.Set(ctx, fmt.Sprintf("driver:match:%s", driverID), payload, 24*time.Hour).Err()
}

func (s *RedisStore) MatchForRider(ctx context.Context, riderID string) (*MatchRecord, error) {
    payload, err := s.client.Get(ctx, fmt.Sprintf("match:%s", riderID)).Bytes()
    if err != nil {
        return nil, err
    }
    var record MatchRecord
    if err := json.Unmarshal(payload, &record); err != nil {
        return nil, err
    }
    return &record, nil
}

func (s *RedisStore) MatchForDriver(ctx context.Context, driverID string) (*MatchRecord, error) {
    payload, err := s.client.Get(ctx, fmt.Sprintf("driver:match:%s", driverID)).Bytes()
    if err != nil {
        return nil, err
    }
    var record MatchRecord
    if err := json.Unmarshal(payload, &record); err != nil {
        return nil, err
    }
    return &record, nil
}

func (s *RedisStore) Driver(ctx context.Context, id string) (*DriverInfo, error) {
    payload, err := s.client.Get(ctx, fmt.Sprintf("driver:%s", id)).Bytes()
    if err != nil {
        return nil, err
    }
    var info DriverInfo
    if err := json.Unmarshal(payload, &info); err != nil {
        return nil, err
    }
    return &info, nil
}
