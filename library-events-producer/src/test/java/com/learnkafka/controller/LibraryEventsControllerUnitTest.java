package com.learnkafka.controller;

import com.learnkafka.domain.Book;
import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.domain.LibraryEventType;
import com.learnkafka.exception.InvalidLibraryEventException;
import com.learnkafka.exception.LibraryEventPublishException;
import com.learnkafka.service.LibraryEventService;
import com.learnkafka.util.TestEvents;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(LibraryEventsController.class)
class LibraryEventsControllerUnitTest {

    private static final String URL = "/v1/libraryevents";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JsonMapper jsonMapper;

    @MockitoBean
    private LibraryEventService libraryEventService;

    @Test
    void postLibraryEvent_gecerliIstek_201Doner() throws Exception {
        var event = TestEvents.newEvent(123);
        when(libraryEventService.publishNewEvent(any())).thenReturn(event);

        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.book.bookId").value(123));
    }

    @Test
    void postLibraryEvent_kitapAlanlariBos_400VeHataListesiDoner() throws Exception {
        var event = new LibraryEvent(null, LibraryEventType.NEW, new Book(null, "", "Dilip"));

        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors", contains("book.bookId - bookId boş olamaz", "book.bookName - bookName boş olamaz")));

        verify(libraryEventService, never()).publishNewEvent(any());
    }

    @Test
    void postLibraryEvent_kitapYok_400Doner() throws Exception {
        var event = new LibraryEvent(null, LibraryEventType.NEW, null);

        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors", contains("book - book boş olamaz")));
    }

    @Test
    void postLibraryEvent_bozukJson_400Doner() throws Exception {
        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content("{bozuk"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Geçersiz istek"));
    }

    @Test
    void putLibraryEvent_gecerliIstek_200Doner() throws Exception {
        var event = TestEvents.updateEvent(5, 123);
        when(libraryEventService.publishUpdateEvent(any())).thenReturn(event);

        mockMvc.perform(put(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.libraryEventId").value(5));
    }

    @Test
    void putLibraryEvent_idYok_400Doner() throws Exception {
        var event = new LibraryEvent(null, LibraryEventType.UPDATE, new Book(1, "Kitap", "Yazar"));
        when(libraryEventService.publishUpdateEvent(any()))
                .thenThrow(new InvalidLibraryEventException("UPDATE event için libraryEventId zorunludur"));

        mockMvc.perform(put(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("UPDATE event için libraryEventId zorunludur"));
    }

    @Test
    void putLibraryEvent_kafkaErisilemez_503Doner() throws Exception {
        var event = TestEvents.updateEvent(5, 123);
        when(libraryEventService.publishUpdateEvent(any()))
                .thenThrow(new LibraryEventPublishException("Event Kafka'ya gönderilemedi", new RuntimeException("timeout")));

        mockMvc.perform(put(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void postBatch_listedekiBirEventGecersiz_400Doner() throws Exception {
        var events = List.of(TestEvents.newEvent(1), new LibraryEvent(null, LibraryEventType.NEW, new Book(2, "", "Yazar")));

        mockMvc.perform(post(URL + "/batch").contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(events)))
                .andExpect(status().isBadRequest());

        verify(libraryEventService, never()).publishNewEventsInTransaction(any());
    }
}
