package com.learnkafka.service;

import com.learnkafka.dto.BookDto;
import com.learnkafka.dto.LibraryEventDto;
import com.learnkafka.dto.LibraryEventResponse;
import com.learnkafka.dto.LibraryEventType;
import com.learnkafka.entity.Book;
import com.learnkafka.entity.LibraryEvent;
import com.learnkafka.exception.ResourceNotFoundException;
import com.learnkafka.repository.BookRepository;
import com.learnkafka.repository.LibraryEventRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.util.List;

/**
 * Kafka'dan gelen event'i veritabanına yansıtır.
 *
 * <p>Hata sınıflandırması (DefaultErrorHandler bu ayrıma göre davranır):
 * <ul>
 *     <li>IllegalArgumentException: veri hatalı, tekrar denemek anlamsız -> doğrudan recovery.</li>
 *     <li>RecoverableDataAccessException: geçici hata (ör. DB anlık erişilemez) -> retry.</li>
 * </ul>
 */
@Service
public class LibraryEventService {

    /** Bu id ile gelen event'ler retry davranışını göstermek için geçici bir hata üretir. */
    public static final int SIMULATED_TRANSIENT_ERROR_ID = 999;

    private static final Logger log = LoggerFactory.getLogger(LibraryEventService.class);

    private final LibraryEventRepository libraryEventRepository;
    private final BookRepository bookRepository;

    public LibraryEventService(LibraryEventRepository libraryEventRepository, BookRepository bookRepository) {
        this.libraryEventRepository = libraryEventRepository;
        this.bookRepository = bookRepository;
    }

    @Transactional
    public void processLibraryEvent(ConsumerRecord<Integer, LibraryEventDto> consumerRecord) {
        var event = consumerRecord.value();
        validate(event);

        if (Integer.valueOf(SIMULATED_TRANSIENT_ERROR_ID).equals(event.libraryEventId())) {
            throw new RecoverableDataAccessException("Geçici veritabanı hatası simülasyonu (libraryEventId=999)");
        }

        switch (event.libraryEventType()) {
            case NEW -> saveNewEvent(event);
            case UPDATE -> applyUpdateEvent(event);
        }
    }

    @Transactional(readOnly = true)
    public List<LibraryEventResponse> findAll() {
        return libraryEventRepository.findAll().stream().map(LibraryEventResponse::from).toList();
    }

    @Transactional(readOnly = true)
    public LibraryEventResponse findById(Integer libraryEventId) {
        return libraryEventRepository.findById(libraryEventId)
                .map(LibraryEventResponse::from)
                .orElseThrow(() -> new ResourceNotFoundException("libraryEventId=" + libraryEventId + " bulunamadı"));
    }

    private void saveNewEvent(LibraryEventDto event) {
        if (event.libraryEventId() != null) {
            throw new IllegalArgumentException("NEW event libraryEventId içermemeli");
        }
        var bookDto = event.book();
        if (bookRepository.existsById(bookDto.bookId())) {
            throw new IllegalArgumentException("bookId=" + bookDto.bookId() + " ile kayıtlı bir kitap zaten var");
        }
        var libraryEvent = new LibraryEvent(LibraryEventType.NEW);
        libraryEvent.attachBook(new Book(bookDto.bookId(), bookDto.bookName(), bookDto.bookAuthor()));
        libraryEventRepository.save(libraryEvent);
        log.info("Yeni kitap kaydedildi. libraryEventId={}, bookId={}", libraryEvent.getLibraryEventId(), bookDto.bookId());
    }

    private void applyUpdateEvent(LibraryEventDto event) {
        if (event.libraryEventId() == null) {
            throw new IllegalArgumentException("UPDATE event için libraryEventId zorunludur");
        }
        var libraryEvent = libraryEventRepository.findById(event.libraryEventId())
                .orElseThrow(() -> new IllegalArgumentException("libraryEventId=" + event.libraryEventId() + " bulunamadı"));
        var book = libraryEvent.getBook();
        var bookDto = event.book();
        if (book == null || !book.getBookId().equals(bookDto.bookId())) {
            throw new IllegalArgumentException("bookId=" + bookDto.bookId() + " bu event'e ait değil");
        }
        book.changeDetails(bookDto.bookName(), bookDto.bookAuthor());
        libraryEvent.setLibraryEventType(LibraryEventType.UPDATE);
        log.info("Kitap güncellendi. libraryEventId={}, bookId={}", libraryEvent.getLibraryEventId(), book.getBookId());
    }

    private static void validate(LibraryEventDto event) {
        if (event == null) {
            throw new IllegalArgumentException("Event içeriği boş");
        }
        if (event.libraryEventType() == null) {
            throw new IllegalArgumentException("libraryEventType boş olamaz");
        }
        BookDto book = event.book();
        if (book == null || book.bookId() == null
                || !StringUtils.hasText(book.bookName()) || !StringUtils.hasText(book.bookAuthor())) {
            throw new IllegalArgumentException("Kitap bilgileri eksik: " + book);
        }
    }
}
