package com.learnkafka.controller;

import com.learnkafka.dto.LibraryEventFailureResponse;
import com.learnkafka.dto.LibraryEventResponse;
import com.learnkafka.service.FailureRecordService;
import com.learnkafka.service.LibraryEventService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/v1/libraryevents")
@Tag(name = "Library Events", description = "Kafka'dan işlenen event'ler ve işlenemeyen kayıtlar")
public class LibraryEventController {

    private final LibraryEventService libraryEventService;
    private final FailureRecordService failureRecordService;

    public LibraryEventController(LibraryEventService libraryEventService, FailureRecordService failureRecordService) {
        this.libraryEventService = libraryEventService;
        this.failureRecordService = failureRecordService;
    }

    @GetMapping
    @Operation(summary = "İşlenmiş tüm library event'leri listeler")
    public List<LibraryEventResponse> getLibraryEvents() {
        return libraryEventService.findAll();
    }

    @GetMapping("/{libraryEventId}")
    @Operation(summary = "Library event'i id ile getirir")
    public LibraryEventResponse getLibraryEvent(@PathVariable Integer libraryEventId) {
        return libraryEventService.findById(libraryEventId);
    }

    @GetMapping("/failures")
    @Operation(summary = "Retry'ları tükenip tabloya yazılan kayıtları listeler")
    public List<LibraryEventFailureResponse> getFailures() {
        return failureRecordService.findAll();
    }
}
