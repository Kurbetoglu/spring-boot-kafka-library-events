package com.learnkafka.controller;

import com.learnkafka.dto.BookRequest;
import com.learnkafka.dto.BookResponse;
import com.learnkafka.service.BookService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/v1/books")
@Tag(name = "Books", description = "Kitap kayıtları üzerinde CRUD işlemleri")
public class BookController {

    private final BookService bookService;

    public BookController(BookService bookService) {
        this.bookService = bookService;
    }

    @GetMapping
    @Operation(summary = "Tüm kitapları listeler")
    public List<BookResponse> getBooks() {
        return bookService.findAll();
    }

    @GetMapping("/{bookId}")
    @Operation(summary = "Kitabı id ile getirir")
    public BookResponse getBook(@PathVariable Integer bookId) {
        return bookService.findById(bookId);
    }

    @PostMapping
    @Operation(summary = "Kafka'dan bağımsız olarak doğrudan kitap ekler")
    public ResponseEntity<BookResponse> createBook(@RequestBody @Valid BookRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(bookService.create(request));
    }

    @PutMapping("/{bookId}")
    @Operation(summary = "Kitabın adını ve yazarını günceller")
    public BookResponse updateBook(@PathVariable Integer bookId, @RequestBody @Valid BookRequest request) {
        return bookService.update(bookId, request);
    }

    @DeleteMapping("/{bookId}")
    @Operation(summary = "Kitabı siler")
    public ResponseEntity<Void> deleteBook(@PathVariable Integer bookId) {
        bookService.delete(bookId);
        return ResponseEntity.noContent().build();
    }
}
