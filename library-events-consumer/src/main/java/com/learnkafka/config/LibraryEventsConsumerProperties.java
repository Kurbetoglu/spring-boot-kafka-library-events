package com.learnkafka.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * application.yml içindeki "app.kafka" ayarları.
 *
 * @param topic        dinlenen topic
 * @param dltTopic     retry'ları tükenen kayıtların gönderildiği dead letter topic
 * @param partitions   topic'ler yoksa oluşturulurken kullanılacak partition sayısı
 * @param replicas     replication factor
 * @param recoveryMode retry'lar bittikten sonra kayda ne yapılacağı
 * @param retry        exponential backoff ayarları
 */
@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record LibraryEventsConsumerProperties(
        @NotBlank String topic,
        @NotBlank String dltTopic,
        @Min(1) int partitions,
        @Min(1) short replicas,
        @NotNull RecoveryMode recoveryMode,
        @NotNull @Valid Retry retry) {

    public enum RecoveryMode {
        /** Kaydı dead letter topic'e yaz. */
        DLT,
        /** Kaydı library_event_failure tablosuna yaz. */
        DB,
        /** Hem DLT'ye hem tabloya yaz (hibrit yaklaşım). */
        BOTH,
        /** Sadece logla ve geç. */
        LOG
    }

    /**
     * @param maxRetries      ilk denemeden sonra yapılacak en fazla tekrar sayısı
     * @param initialInterval ilk tekrardan önce beklenecek süre
     * @param multiplier      her tekrarda bekleme süresinin çarpanı
     * @param maxInterval     iki deneme arasındaki en uzun bekleme
     */
    public record Retry(
            @Min(0) int maxRetries,
            @NotNull Duration initialInterval,
            @Min(1) double multiplier,
            @NotNull Duration maxInterval) {
    }
}
