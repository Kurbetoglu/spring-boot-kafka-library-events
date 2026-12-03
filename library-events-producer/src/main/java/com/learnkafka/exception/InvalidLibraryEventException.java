package com.learnkafka.exception;

/**
 * İstek gövdesi geçerli bir JSON olsa bile iş kurallarına uymadığında fırlatılır
 * (ör. NEW event'te libraryEventId gönderilmesi).
 */
public class InvalidLibraryEventException extends RuntimeException {

    public InvalidLibraryEventException(String message) {
        super(message);
    }
}
