package com.learnkafka.exception;

/**
 * Event Kafka'ya gönderilemediğinde (broker'a ulaşılamadı, zaman aşımı vb.) fırlatılır.
 */
public class LibraryEventPublishException extends RuntimeException {

    public LibraryEventPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
