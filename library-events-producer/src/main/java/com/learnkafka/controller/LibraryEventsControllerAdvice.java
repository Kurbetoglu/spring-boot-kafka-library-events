package com.learnkafka.controller;

import com.learnkafka.exception.InvalidLibraryEventException;
import com.learnkafka.exception.LibraryEventPublishException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;

import java.util.List;
import java.util.stream.Stream;

/**
 * Hataları RFC 9457 ProblemDetail formatında döner. Doğrulama hatalarında
 * "errors" alanı alfabetik sıralı hata mesajlarını içerir.
 */
@RestControllerAdvice
public class LibraryEventsControllerAdvice {

    private static final Logger log = LoggerFactory.getLogger(LibraryEventsControllerAdvice.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
        var errors = ex.getBindingResult().getFieldErrors().stream()
                .map(LibraryEventsControllerAdvice::format);
        return validationProblem(errors);
    }

    @ExceptionHandler(HandlerMethodValidationException.class)
    public ProblemDetail handleMethodValidation(HandlerMethodValidationException ex) {
        var errors = ex.getAllErrors().stream()
                .map(error -> error instanceof FieldError fieldError ? format(fieldError) : error.getDefaultMessage());
        return validationProblem(errors);
    }

    @ExceptionHandler(InvalidLibraryEventException.class)
    public ProblemDetail handleInvalidEvent(InvalidLibraryEventException ex) {
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
        problem.setTitle("Geçersiz event");
        return problem;
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ProblemDetail handleUnreadable(HttpMessageNotReadableException ex) {
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "İstek gövdesi okunamadı, JSON formatını kontrol edin");
        problem.setTitle("Geçersiz istek");
        return problem;
    }

    @ExceptionHandler(LibraryEventPublishException.class)
    public ProblemDetail handlePublishFailure(LibraryEventPublishException ex) {
        log.error("Event Kafka'ya yazılamadı", ex);
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage());
        problem.setTitle("Kafka'ya ulaşılamadı");
        return problem;
    }

    @ExceptionHandler(Exception.class)
    public ProblemDetail handleUnexpected(Exception ex) {
        log.error("Beklenmeyen hata", ex);
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, "Beklenmeyen bir hata oluştu");
        problem.setTitle("Sunucu hatası");
        return problem;
    }

    private static ProblemDetail validationProblem(Stream<String> errors) {
        List<String> sorted = errors.sorted().toList();
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, String.join(", ", sorted));
        problem.setTitle("Doğrulama hatası");
        problem.setProperty("errors", sorted);
        return problem;
    }

    private static String format(FieldError error) {
        return error.getField() + " - " + error.getDefaultMessage();
    }
}
