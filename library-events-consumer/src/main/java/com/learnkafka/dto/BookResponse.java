package com.learnkafka.dto;

import com.learnkafka.entity.Book;

public record BookResponse(Integer bookId, String bookName, String bookAuthor, Integer libraryEventId) {

    public static BookResponse from(Book book) {
        var libraryEvent = book.getLibraryEvent();
        return new BookResponse(book.getBookId(), book.getBookName(), book.getBookAuthor(),
                libraryEvent == null ? null : libraryEvent.getLibraryEventId());
    }
}
