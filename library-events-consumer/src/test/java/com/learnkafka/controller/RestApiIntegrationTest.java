package com.learnkafka.controller;

import com.learnkafka.dto.LibraryEventType;
import com.learnkafka.entity.Book;
import com.learnkafka.entity.LibraryEvent;
import com.learnkafka.repository.BookRepository;
import com.learnkafka.repository.LibraryEventRepository;
import com.learnkafka.support.IntegrationTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@IntegrationTest
class RestApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private BookRepository bookRepository;

    @Autowired
    private LibraryEventRepository libraryEventRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @AfterEach
    void tearDown() {
        bookRepository.deleteAll();
        libraryEventRepository.deleteAll();
    }

    @Test
    void kitapCrudAkisi() throws Exception {
        mockMvc.perform(post("/v1/books").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"bookId\":1,\"bookName\":\"Clean Code\",\"bookAuthor\":\"Robert Martin\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.bookId").value(1));

        mockMvc.perform(post("/v1/books").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"bookId\":1,\"bookName\":\"Clean Code\",\"bookAuthor\":\"Robert Martin\"}"))
                .andExpect(status().isConflict());

        mockMvc.perform(put("/v1/books/1").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"bookId\":1,\"bookName\":\"Clean Architecture\",\"bookAuthor\":\"Robert Martin\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.bookName").value("Clean Architecture"));

        mockMvc.perform(get("/v1/books"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)));

        mockMvc.perform(delete("/v1/books/1")).andExpect(status().isNoContent());
        mockMvc.perform(get("/v1/books/1")).andExpect(status().isNotFound());
    }

    @Test
    void kitapEkleme_eksikAlanlarda400Doner() throws Exception {
        mockMvc.perform(post("/v1/books").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"bookId\":null,\"bookName\":\"\",\"bookAuthor\":\"Yazar\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors", contains("bookId - bookId boş olamaz", "bookName - bookName boş olamaz")));
    }

    @Test
    void libraryEventler_kitaplariylaBirlikteListelenir() throws Exception {
        int id = transactionTemplate.execute(status -> {
            var event = new LibraryEvent(LibraryEventType.NEW);
            event.attachBook(new Book(10, "Kafka: The Definitive Guide", "Gwen Shapira"));
            return libraryEventRepository.save(event).getLibraryEventId();
        });

        mockMvc.perform(get("/v1/libraryevents/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.libraryEventType").value("NEW"))
                .andExpect(jsonPath("$.book.bookName").value("Kafka: The Definitive Guide"));

        mockMvc.perform(get("/v1/books/10"))
                .andExpect(jsonPath("$.libraryEventId").value(id));

        mockMvc.perform(get("/v1/libraryevents/{id}", 99_999)).andExpect(status().isNotFound());
    }

    @Test
    void eventeBagliKitapSilinince_eventKalirKitapSilinir() throws Exception {
        int id = transactionTemplate.execute(status -> {
            var event = new LibraryEvent(LibraryEventType.NEW);
            event.attachBook(new Book(20, "Designing Data-Intensive Applications", "Martin Kleppmann"));
            return libraryEventRepository.save(event).getLibraryEventId();
        });

        mockMvc.perform(delete("/v1/books/20")).andExpect(status().isNoContent());

        assertThat(bookRepository.existsById(20)).isFalse();
        mockMvc.perform(get("/v1/libraryevents/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.book").isEmpty());
    }
}
