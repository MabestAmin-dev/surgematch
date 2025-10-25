package main

import (
    "context"
    "log"
    "net/http"
    "os"
    "os/signal"
    "strings"
    "syscall"
    "time"

    "github.com/IBM/sarama"
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promhttp"
    "github.com/redis/go-redis/v9"
)

var (
    rdb *redis.Client

    msgProcessed = prometheus.NewCounterVec(
        prometheus.CounterOpts{Name: "surgematch_messages_total", Help: "Total Kafka messages processed"},
        []string{"topic"},
    )
    matchMade = prometheus.NewCounter(prometheus.CounterOpts{Name: "surgematch_matches_total", Help: "Total matches made"})
    processLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name: "surgematch_process_latency_ms",
        Help: "Processing latency in ms",
        Buckets: prometheus.ExponentialBuckets(5, 2, 10),
    })
)

func getenv(key, def string) string {
    v := os.Getenv(key)
    if v == "" {
        return def
    }
    return v
}

func must(err error) {
    if err != nil {
        log.Fatal(err)
    }
}

func main() {
    prometheus.MustRegister(msgProcessed, matchMade, processLatency)

    // Metrics endpoint
    mux := http.NewServeMux()
    mux.Handle("/metrics", promhttp.Handler())
    metricsSrv := &http.Server{Addr: ":" + getenv("METRICS_PORT", "2112"), Handler: mux}
    go func() {
        log.Println("Prometheus metrics on", metricsSrv.Addr)
        if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Fatal(err)
        }
    }()

    // Redis
    rdb = redis.NewClient(&redis.Options{Addr: getenv("REDIS_ADDR", "localhost:6379")})
    ctx := context.Background()
    if err := rdb.Ping(ctx).Err(); err != nil {
        log.Fatalf("redis: %v", err)
    }

    // Kafka
    brokers := strings.Split(getenv("KAFKA_BROKERS", "localhost:9092"), ",")
    cfg := sarama.NewConfig()
    cfg.Consumer.Return.Errors = true
    cfg.Consumer.Fetch.Min = 1
    cfg.Version = sarama.V3_7_0_0
    cfg.Producer.Return.Successes = true
    producer, err := sarama.NewSyncProducer(brokers, cfg)
    must(err)
    defer producer.Close()

    group, err := sarama.NewConsumerGroup(brokers, "surgematch-consumer", cfg)
    must(err)
    defer group.Close()

    // topics
    topics := []string{"rider_events", "driver_events"}

    // consumer handler
    handler := &matchHandler{producer: producer}

    // run loop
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
    metricsSrv.Shutdown(ctx)
}

type matchHandler struct {
    producer sarama.SyncProducer
}

func (h *matchHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *matchHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (h *matchHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
    for msg := range claim.Messages() {
        start := time.Now()
        topic := msg.Topic
        msgProcessed.WithLabelValues(topic).Inc()

        // Idempotency: ensure we process each event key once
        key := "evt:" + string(msg.Key)
        ctx := context.Background()
        ok, err := rdb.SetNX(ctx, key, 1, 12*time.Hour).Result()
        if err == nil && ok {
            if topic == "driver_events" {
                // store driver in a set of available drivers
                rdb.SAdd(ctx, "drivers:available", string(msg.Value))
            } else if topic == "rider_events" {
                // try to pop a driver and create a match
                driver, err := rdb.SPop(ctx, "drivers:available").Result()
                if err == nil && driver != "" {
                    // produce match event
                    m := &sarama.ProducerMessage{
                        Topic: "matches",
                        Key:   sarama.StringEncoder(msg.Key),
                        Value: sarama.StringEncoder(driver + "|" + string(msg.Value)),
                    }
                    _, _, perr := h.producer.SendMessage(m)
                    if perr == nil {
                        matchMade.Inc()
                    }
                }
            }
        }

        processLatency.Observe(float64(time.Since(start).Milliseconds()))
        sess.MarkMessage(msg, "")
    }
    return nil
}