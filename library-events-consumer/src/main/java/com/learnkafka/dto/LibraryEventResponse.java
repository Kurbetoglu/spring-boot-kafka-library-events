package com.learnkafka.dto;

import com.learnkafka.entity.LibraryEvent;

import java.time.Instant;

public record LibraryEventResponse(Integer libraryEventId, LibraryEventType libraryEventType, BookDto book,
                                   Instant createdAt, Instant updatedAt) {

    public static LibraryEventResponse from(LibraryEvent libraryEvent) {
        var book = libraryEvent.getBook();
        return new LibraryEventResponse(libraryEvent.getLibraryEventId(), libraryEvent.getLibraryEventType(),
                book == null ? null : new BookDto(book.getBookId(), book.getBookName(), book.getBookAuthor()),
                libraryEvent.getCreatedAt(), libraryEvent.getUpdatedAt());
    }
}
