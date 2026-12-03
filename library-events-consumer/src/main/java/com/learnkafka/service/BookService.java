package com.learnkafka.service;

import com.learnkafka.dto.BookRequest;
import com.learnkafka.dto.BookResponse;
import com.learnkafka.entity.Book;
import com.learnkafka.exception.ResourceConflictException;
import com.learnkafka.exception.ResourceNotFoundException;
import com.learnkafka.repository.BookRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class BookService {

    private final BookRepository bookRepository;

    public BookService(BookRepository bookRepository) {
        this.bookRepository = bookRepository;
    }

    @Transactional(readOnly = true)
    public List<BookResponse> findAll() {
        return bookRepository.findAll().stream().map(BookResponse::from).toList();
    }

    @Transactional(readOnly = true)
    public BookResponse findById(Integer bookId) {
        return BookResponse.from(getBook(bookId));
    }

    @Transactional
    public BookResponse create(BookRequest request) {
        if (bookRepository.existsById(request.bookId())) {
            throw new ResourceConflictException("bookId=" + request.bookId() + " ile kayıtlı bir kitap zaten var");
        }
        var book = bookRepository.save(new Book(request.bookId(), request.bookName(), request.bookAuthor()));
        return BookResponse.from(book);
    }

    @Transactional
    public BookResponse update(Integer bookId, BookRequest request) {
        if (!bookId.equals(request.bookId())) {
            throw new IllegalArgumentException("Path'teki bookId ile gövdedeki bookId aynı olmalı");
        }
        var book = getBook(bookId);
        book.changeDetails(request.bookName(), request.bookAuthor());
        return BookResponse.from(book);
    }

    @Transactional
    public void delete(Integer bookId) {
        var book = getBook(bookId);
        var libraryEvent = book.getLibraryEvent();
        if (libraryEvent != null) {
            libraryEvent.detachBook();
        }
        bookRepository.delete(book);
    }

    private Book getBook(Integer bookId) {
        return bookRepository.findById(bookId)
                .orElseThrow(() -> new ResourceNotFoundException("bookId=" + bookId + " bulunamadı"));
    }
}
