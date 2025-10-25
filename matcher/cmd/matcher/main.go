package main

import (
    "context"
    "encoding/json"
    "log"
    "net/http"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/IBM/sarama"
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promhttp"
    "github.com/redis/go-redis/v9"

    "matcher/internal/api"
    "matcher/internal/config"
    "matcher/internal/matcher"
    "matcher/internal/models"
    "matcher/internal/storage"
)

var (
    msgProcessed = prometheus.NewCounterVec(
        prometheus.CounterOpts{Name: "surgematch_messages_total", Help: "Total Kafka messages processed"},
        []string{"topic", "status"},
    )
    matchMade = prometheus.NewCounter(prometheus.CounterOpts{Name: "surgematch_matches_total", Help: "Total matches made"})
    processLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name:    "surgematch_process_latency_ms",
        Help:    "Kafka message processing latency in ms",
        Buckets: prometheus.ExponentialBuckets(5, 2, 10),
    })
    matchDistance = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name:    "surgematch_match_distance_m",
        Help:    "Match distance in meters",
        Buckets: prometheus.ExponentialBuckets(50, 2, 10),
    })
    matchETA = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name:    "surgematch_match_eta_seconds",
        Help:    "Estimated time to pickup in seconds",
        Buckets: prometheus.ExponentialBuckets(30, 2, 10),
    })
)

func main() {
    cfg := config.Load()
    prometheus.MustRegister(msgProcessed, matchMade, processLatency, matchDistance, matchETA)

    // Redis
    redisClient := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
    ctx := context.Background()
    if err := redisClient.Ping(ctx).Err(); err != nil {
        log.Fatalf("redis ping failed: %v", err)
    }

    store := storage.NewRedisStore(redisClient, cfg.DriverTTL)
    matcherSvc := matcher.NewService(store, cfg.MatchRadiusMeters, cfg.MaxDriverResults, matchDistance, matchETA)

    // Metrics server
    metricsMux := http.NewServeMux()
    metricsMux.Handle("/metrics", promhttp.Handler())
    metricsSrv := &http.Server{Addr: ":" + cfg.MetricsPort, Handler: metricsMux}
    go func() {
        log.Println("Prometheus metrics on", metricsSrv.Addr)
        if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Fatalf("metrics server: %v", err)
        }
    }()

    // HTTP API server
    apiSrv := &http.Server{
        Addr:    ":" + cfg.HTTPPort,
        Handler: api.NewServer(store).Routes(),
    }
    go func() {
        log.Println("HTTP API on", apiSrv.Addr)
        if err := apiSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Fatalf("api server: %v", err)
        }
    }()

    // Kafka setup
    kafkaConfig := sarama.NewConfig()
    kafkaConfig.Consumer.Return.Errors = true
    kafkaConfig.Consumer.Fetch.Min = 1
    kafkaConfig.Version = sarama.V3_7_0_0
    kafkaConfig.Producer.Return.Successes = true

    producer, err := sarama.NewSyncProducer(cfg.KafkaBrokers, kafkaConfig)
    if err != nil {
        log.Fatalf("producer: %v", err)
    }
    defer producer.Close()

    group, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, "surgematch-consumer", kafkaConfig)
    if err != nil {
        log.Fatalf("consumer group: %v", err)
    }
    defer group.Close()

    handler := &matchHandler{
        matcher:        matcherSvc,
        store:          store,
        producer:       producer,
        msgProcessed:   msgProcessed,
        matchMade:      matchMade,
        processLatency: processLatency,
    }

    topics := []string{"rider_events", "driver_events"}

    go func() {
        for {
            if err := group.Consume(ctx, topics, handler); err != nil {
                log.Printf("consume error: %v", err)
                time.Sleep(2 * time.Second)
            }
        }
    }()

    // graceful shutdown
    sigs := make(chan os.Signal, 1)
    signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
    <-sigs
    log.Println("Shutting down...")
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
        log.Printf("metrics shutdown: %v", err)
    }
    if err := apiSrv.Shutdown(shutdownCtx); err != nil {
        log.Printf("api shutdown: %v", err)
    }
    if err := redisClient.Close(); err != nil {
        log.Printf("redis close: %v", err)
    }
}

type matchHandler struct {
    matcher        *matcher.Service
    store          *storage.RedisStore
    producer       sarama.SyncProducer
    msgProcessed   *prometheus.CounterVec
    matchMade      prometheus.Counter
    processLatency prometheus.Observer
}

func (h *matchHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *matchHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *matchHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
    for msg := range claim.Messages() {
        start := time.Now()
        ctx := context.Background()
        status := "processed"

        key := "evt:" + string(msg.Key)
        ok, err := h.store.SetNX(ctx, key, 12*time.Hour)
        if err != nil {
            log.Printf("idempotency: %v", err)
            status = "error"
        }
        if ok {
            switch msg.Topic {
            case "driver_events":
                if err := h.consumeDriver(ctx, msg); err != nil {
                    status = "error"
                }
            case "rider_events":
                if err := h.consumeRider(ctx, msg); err != nil {
                    status = "error"
                }
            }
        } else {
            status = "duplicate"
        }

        h.msgProcessed.WithLabelValues(msg.Topic, status).Inc()
        h.processLatency.Observe(float64(time.Since(start).Milliseconds()))
        sess.MarkMessage(msg, "")
    }
    return nil
}

func (h *matchHandler) consumeDriver(ctx context.Context, msg *sarama.ConsumerMessage) error {
    id, lat, lon, ts, err := models.ParsePayload(string(msg.Value))
    if err != nil {
        log.Printf("driver payload parse: %v", err)
        return err
    }
    evt := models.DriverEvent{ID: id, Lat: lat, Lon: lon, Timestamp: ts}
    return h.matcher.HandleDriver(ctx, evt)
}

func (h *matchHandler) consumeRider(ctx context.Context, msg *sarama.ConsumerMessage) error {
    id, lat, lon, ts, err := models.ParsePayload(string(msg.Value))
    if err != nil {
        log.Printf("rider payload parse: %v", err)
        return err
    }
    evt := models.RiderEvent{ID: id, Lat: lat, Lon: lon, Timestamp: ts}
    match, err := h.matcher.HandleRider(ctx, evt)
    if err != nil {
        log.Printf("match rider: %v", err)
        return err
    }
    if match == nil {
        return nil
    }
    payload, err := json.Marshal(match)
    if err != nil {
        return err
    }
    m := &sarama.ProducerMessage{
        Topic: "matches",
        Key:   sarama.StringEncoder(msg.Key),
        Value: sarama.ByteEncoder(payload),
    }
    if _, _, err := h.producer.SendMessage(m); err != nil {
        return err
    }
    h.matchMade.Inc()
    return nil
}