package com.sentinel.producer;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@RequiredArgsConstructor
public class BookingEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void publishSync(String topic, String partitionKey, String payload)
            throws ExecutionException, InterruptedException, TimeoutException {
        // Block on broker ack; marking an outbox row PUBLISHED before ack would reintroduce data loss.
        kafkaTemplate.send(topic, partitionKey, payload).get(5, TimeUnit.SECONDS);
    }
}