package com.learnkafka.domain;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

/**
 * Kafka'ya gönderilen event. libraryEventId aynı zamanda Kafka mesaj anahtarı (key) olarak kullanılır;
 * böylece aynı kayda ait tüm event'ler aynı partition'a düşer ve sıraları korunur.
 */
public record LibraryEvent(
        Integer libraryEventId,

        @NotNull(message = "libraryEventType boş olamaz")
        LibraryEventType libraryEventType,

        @NotNull(message = "book boş olamaz")
        @Valid
        Book book) {
}
