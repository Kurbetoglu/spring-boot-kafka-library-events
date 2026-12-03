package com.learnkafka.controller;

import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.service.LibraryEventService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/v1/libraryevents")
@Tag(name = "Library Events", description = "Kitap event'lerini Kafka'ya gönderir")
public class LibraryEventsController {

    private final LibraryEventService libraryEventService;

    public LibraryEventsController(LibraryEventService libraryEventService) {
        this.libraryEventService = libraryEventService;
    }

    @PostMapping
    @Operation(summary = "Yeni kitap event'i gönderir (asenkron)")
    public ResponseEntity<LibraryEvent> postLibraryEvent(@RequestBody @Valid LibraryEvent libraryEvent) {
        return ResponseEntity.status(HttpStatus.CREATED).body(libraryEventService.publishNewEvent(libraryEvent));
    }

    @PutMapping
    @Operation(summary = "Kitap güncelleme event'i gönderir (senkron, libraryEventId anahtar olarak kullanılır)")
    public ResponseEntity<LibraryEvent> putLibraryEvent(@RequestBody @Valid LibraryEvent libraryEvent) {
        return ResponseEntity.ok(libraryEventService.publishUpdateEvent(libraryEvent));
    }

    @PostMapping("/batch")
    @Operation(summary = "Birden fazla yeni kitap event'ini tek Kafka transaction'ı içinde gönderir")
    public ResponseEntity<List<LibraryEvent>> postLibraryEvents(@RequestBody List<@Valid LibraryEvent> libraryEvents) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(libraryEventService.publishNewEventsInTransaction(libraryEvents));
    }
}
