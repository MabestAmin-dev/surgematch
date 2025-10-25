package models

import (
    "fmt"
    "strconv"
    "strings"
    "time"
)

type DriverEvent struct {
    ID        string
    Lat       float64
    Lon       float64
    Timestamp time.Time
}

type RiderEvent struct {
    ID        string
    Lat       float64
    Lon       float64
    Timestamp time.Time
}

type Match struct {
    RiderID   string    `json:"rider_id"`
    DriverID  string    `json:"driver_id"`
    Distance  float64   `json:"distance_meters"`
    Duration  float64   `json:"eta_seconds"`
    Latitude  float64   `json:"pickup_lat"`
    Longitude float64   `json:"pickup_lon"`
    CreatedAt time.Time `json:"created_at"`
}

func ParsePayload(payload string) (id string, lat float64, lon float64, ts time.Time, err error) {
    parts := strings.Split(payload, ",")
    if len(parts) < 4 {
        return "", 0, 0, time.Time{}, fmt.Errorf("invalid payload: %s", payload)
    }
    id = strings.TrimSpace(parts[0])
    lat, err = strconv.ParseFloat(strings.TrimPrefix(parts[1], "lat="), 64)
    if err != nil {
        return
    }
    lon, err = strconv.ParseFloat(strings.TrimPrefix(parts[2], "lon="), 64)
    if err != nil {
        return
    }
    ts, err = time.Parse(time.RFC3339Nano, strings.TrimPrefix(parts[3], "ts="))
    if err != nil {
        return
    }
    return
}
