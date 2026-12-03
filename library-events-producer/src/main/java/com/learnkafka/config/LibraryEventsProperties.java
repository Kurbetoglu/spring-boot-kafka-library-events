package com.learnkafka.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * application.yml içindeki "app.kafka" ayarları.
 *
 * @param topic       event'lerin yazılacağı topic adı
 * @param partitions  uygulama açılırken topic yoksa oluşturulacak partition sayısı
 * @param replicas    replication factor (yerelde 1, gerçek kümede 3)
 * @param sendTimeout senkron gönderimde broker onayı için beklenecek en uzun süre
 */
@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record LibraryEventsProperties(
        @NotBlank String topic,
        @Min(1) int partitions,
        @Min(1) short replicas,
        @NotNull Duration sendTimeout) {
}
