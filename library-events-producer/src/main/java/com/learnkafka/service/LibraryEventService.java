package com.learnkafka.service;

import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.domain.LibraryEventType;
import com.learnkafka.exception.InvalidLibraryEventException;
import com.learnkafka.producer.LibraryEventsProducer;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * İş kurallarını doğrular ve event'i producer'a iletir.
 *
 * <p>spring.kafka.producer.transaction-id-prefix tanımlı olduğu için KafkaTemplate transactional çalışır;
 * her send() çağrısı bir transaction içinde olmak zorundadır. Spring Boot bu durumda bir
 * KafkaTransactionManager tanımlar ve {@code @Transactional} metodlar Kafka transaction'ı başlatır
 * (Yaklaşım 1). Toplu gönderim ise KafkaTemplate.executeInTransaction() kullanır (Yaklaşım 2).
 */
@Service
public class LibraryEventService {

    private final LibraryEventsProducer producer;

    public LibraryEventService(LibraryEventsProducer producer) {
        this.producer = producer;
    }

    @Transactional
    public LibraryEvent publishNewEvent(LibraryEvent libraryEvent) {
        validateNewEvent(libraryEvent);
        producer.sendAsync(libraryEvent);
        return libraryEvent;
    }

    @Transactional
    public LibraryEvent publishUpdateEvent(LibraryEvent libraryEvent) {
        if (libraryEvent.libraryEventId() == null) {
            throw new InvalidLibraryEventException("UPDATE event için libraryEventId zorunludur");
        }
        if (libraryEvent.libraryEventType() != LibraryEventType.UPDATE) {
            throw new InvalidLibraryEventException("PUT isteğinde libraryEventType UPDATE olmalıdır");
        }
        producer.sendSync(libraryEvent);
        return libraryEvent;
    }

    public List<LibraryEvent> publishNewEventsInTransaction(List<LibraryEvent> libraryEvents) {
        if (libraryEvents.isEmpty()) {
            throw new InvalidLibraryEventException("En az bir event gönderilmelidir");
        }
        libraryEvents.forEach(this::validateNewEvent);
        producer.sendAllInTransaction(libraryEvents);
        return libraryEvents;
    }

    private void validateNewEvent(LibraryEvent libraryEvent) {
        if (libraryEvent.libraryEventId() != null) {
            throw new InvalidLibraryEventException("NEW event için libraryEventId gönderilmemelidir, id'yi consumer üretir");
        }
        if (libraryEvent.libraryEventType() != LibraryEventType.NEW) {
            throw new InvalidLibraryEventException("POST isteğinde libraryEventType NEW olmalıdır");
        }
    }
}
