package com.learnkafka.util;

import com.learnkafka.domain.Book;
import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.domain.LibraryEventType;

public final class TestEvents {

    private TestEvents() {
    }

    public static LibraryEvent newEvent(int bookId) {
        return new LibraryEvent(null, LibraryEventType.NEW,
                new Book(bookId, "Kafka Using Spring Boot", "Dilip"));
    }

    public static LibraryEvent updateEvent(int libraryEventId, int bookId) {
        return new LibraryEvent(libraryEventId, LibraryEventType.UPDATE,
                new Book(bookId, "Kafka Using Spring Boot 2.Baskı", "Dilip"));
    }
}
