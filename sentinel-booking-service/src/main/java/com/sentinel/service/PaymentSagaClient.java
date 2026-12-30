package com.sentinel.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@Slf4j
@Component
public class PaymentSagaClient {

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    @Value("${payment.processing.url:http://localhost:8092}")
    private String paymentProcessingUrl;

    public boolean triggerIdempotentRefund(String paymentTxRef, String idempotencyKey) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(paymentProcessingUrl + "/api/payments/" + paymentTxRef + "/refund"))
                    .timeout(Duration.ofSeconds(6))
                    .header("Idempotency-Key", idempotencyKey)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            boolean ok = response.statusCode() >= 200 && response.statusCode() < 300;
            if (!ok) {
                log.warn("Auto-refund returned HTTP {} for txRef={} body={}",
                        response.statusCode(), paymentTxRef, response.body());
            }
            return ok;
        } catch (Exception ex) {
            log.error("Auto-refund failed for txRef={} key={}: {}", paymentTxRef, idempotencyKey, ex.getMessage());
            return false;
        }
    }
}
