package com.learnkafka.dto;

/**
 * Kafka'dan okunan mesajın karşılığı. Producer'daki LibraryEvent ile aynı JSON yapısına sahiptir;
 * JacksonJsonDeserializer mesajı tip header'ına bakmadan doğrudan bu sınıfa çevirir.
 */
public record LibraryEventDto(Integer libraryEventId, LibraryEventType libraryEventType, BookDto book) {
}
