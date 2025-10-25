package com.mabest.sim;

import java.time.Instant;
import java.util.Properties;
import java.util.Random;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class App {
    public static void main(String[] args) throws Exception {
        String brokers = System.getenv().getOrDefault("KAFKA_BROKERS", "localhost:9092");
        int ridersPerSec = Integer.parseInt(System.getenv().getOrDefault("RIDERS_PER_SEC", "10"));
        int driversPerSec = Integer.parseInt(System.getenv().getOrDefault("DRIVERS_PER_SEC", "10"));

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            Random rnd = new Random();
            long i = 0;
            while (true) {
                for (int r = 0; r < ridersPerSec; r++) {
                    String id = "r-" + (i++);
                    String payload = id + ",lat=" + (52.0 + rnd.nextDouble()) + ",lon=" + (4.0 + rnd.nextDouble()) + ",ts=" + Instant.now().toString();
                    producer.send(new ProducerRecord<>("rider_events", id, payload));
                }
                for (int d = 0; d < driversPerSec; d++) {
                    String id = "d-" + (i++);
                    String payload = id + ",lat=" + (52.0 + rnd.nextDouble()) + ",lon=" + (4.0 + rnd.nextDouble()) + ",ts=" + Instant.now().toString();
                    producer.send(new ProducerRecord<>("driver_events", id, payload));
                }
                Thread.sleep(1000);
            }
        }
    }
}