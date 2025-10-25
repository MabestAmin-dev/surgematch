package config

import (
    "log"
    "os"
    "strconv"
    "strings"
    "time"
)

type Config struct {
    MetricsPort        string
    HTTPPort           string
    RedisAddr          string
    KafkaBrokers       []string
    MatchRadiusMeters  float64
    MaxDriverResults   int
    DriverTTL          time.Duration
}

func getEnv(key, fallback string) string {
    if v := os.Getenv(key); v != "" {
        return v
    }
    return fallback
}

func mustParseFloat(key, fallback string) float64 {
    v := getEnv(key, fallback)
    f, err := strconv.ParseFloat(v, 64)
    if err != nil {
        log.Fatalf("invalid float for %s: %v", key, err)
    }
    return f
}

func mustParseInt(key, fallback string) int {
    v := getEnv(key, fallback)
    i, err := strconv.Atoi(v)
    if err != nil {
        log.Fatalf("invalid int for %s: %v", key, err)
    }
    return i
}

func mustParseDuration(key, fallback string) time.Duration {
    v := getEnv(key, fallback)
    d, err := time.ParseDuration(v)
    if err != nil {
        log.Fatalf("invalid duration for %s: %v", key, err)
    }
    return d
}

func Load() Config {
    return Config{
        MetricsPort:       getEnv("METRICS_PORT", "2112"),
        HTTPPort:          getEnv("HTTP_PORT", "8080"),
        RedisAddr:         getEnv("REDIS_ADDR", "localhost:6379"),
        KafkaBrokers:      splitBrokers(getEnv("KAFKA_BROKERS", "localhost:9092")),
        MatchRadiusMeters: mustParseFloat("MATCH_RADIUS_METERS", "1200"),
        MaxDriverResults:  mustParseInt("MAX_DRIVER_RESULTS", "25"),
        DriverTTL:         mustParseDuration("DRIVER_TTL", "10m"),
    }
}

func splitBrokers(value string) []string {
    parts := []string{}
    for _, p := range strings.Split(value, ",") {
        trimmed := strings.TrimSpace(p)
        if trimmed != "" {
            parts = append(parts, trimmed)
        }
    }
    return parts
}
