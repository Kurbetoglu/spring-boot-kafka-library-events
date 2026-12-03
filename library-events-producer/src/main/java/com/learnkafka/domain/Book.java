package com.learnkafka.domain;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record Book(
        @NotNull(message = "bookId boş olamaz")
        Integer bookId,

        @NotBlank(message = "bookName boş olamaz")
        String bookName,

        @NotBlank(message = "bookAuthor boş olamaz")
        String bookAuthor) {
}
