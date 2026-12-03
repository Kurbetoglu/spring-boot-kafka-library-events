package com.learnkafka.producer;

import com.learnkafka.config.LibraryEventsProperties;
import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.exception.LibraryEventPublishException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * LibraryEvent'leri KafkaTemplate ile library-events topic'ine gönderir.
 * Kursta anlatılan üç gönderim biçimi burada:
 * <ol>
 *     <li>{@link #sendAsync}: send() hemen döner, sonuç CompletableFuture ile gelir.</li>
 *     <li>{@link #sendSync}: send().get() ile broker onayını (acks) bekler.</li>
 *     <li>{@link #sendAllInTransaction}: birden fazla mesajı tek Kafka transaction'ı içinde yazar.</li>
 * </ol>
 */
@Component
public class LibraryEventsProducer {

    private static final Logger log = LoggerFactory.getLogger(LibraryEventsProducer.class);
    static final String EVENT_SOURCE_HEADER = "event-source";
    static final String EVENT_SOURCE = "library-events-producer";

    private final KafkaTemplate<Integer, LibraryEvent> kafkaTemplate;
    private final LibraryEventsProperties properties;

    public LibraryEventsProducer(KafkaTemplate<Integer, LibraryEvent> kafkaTemplate,
                                 LibraryEventsProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    public CompletableFuture<SendResult<Integer, LibraryEvent>> sendAsync(LibraryEvent libraryEvent) {
        return kafkaTemplate.send(buildProducerRecord(libraryEvent))
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        logFailure(libraryEvent, ex);
                    } else {
                        logSuccess(result);
                    }
                });
    }

    public SendResult<Integer, LibraryEvent> sendSync(LibraryEvent libraryEvent) {
        try {
            var result = kafkaTemplate.send(buildProducerRecord(libraryEvent))
                    .get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            logSuccess(result);
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LibraryEventPublishException("Kafka'ya gönderim sırasında thread kesildi", e);
        } catch (ExecutionException | TimeoutException e) {
            logFailure(libraryEvent, e);
            throw new LibraryEventPublishException("Event Kafka'ya gönderilemedi", e);
        }
    }

    /**
     * Mesajların ya hepsi ya hiçbiri yazılır. Consumer tarafı isolation.level=read_committed
     * olduğu için commit edilmeyen mesajları hiç görmez.
     */
    public List<SendResult<Integer, LibraryEvent>> sendAllInTransaction(List<LibraryEvent> libraryEvents) {
        try {
            return kafkaTemplate.executeInTransaction(operations -> {
                var futures = libraryEvents.stream()
                        .map(event -> operations.send(buildProducerRecord(event)))
                        .toList();
                return futures.stream().map(CompletableFuture::join).toList();
            });
        } catch (RuntimeException e) {
            log.error("Transaction geri alındı, {} event'in hiçbiri yazılmadı", libraryEvents.size(), e);
            throw new LibraryEventPublishException("Event'ler transaction içinde gönderilemedi", e);
        }
    }

    private ProducerRecord<Integer, LibraryEvent> buildProducerRecord(LibraryEvent libraryEvent) {
        List<Header> headers = List.of(
                new RecordHeader(EVENT_SOURCE_HEADER, EVENT_SOURCE.getBytes(StandardCharsets.UTF_8)));
        return new ProducerRecord<>(properties.topic(), null, libraryEvent.libraryEventId(), libraryEvent, headers);
    }

    private void logSuccess(SendResult<Integer, LibraryEvent> result) {
        var metadata = result.getRecordMetadata();
        log.info("Event gönderildi. key={}, partition={}, offset={}",
                result.getProducerRecord().key(), metadata.partition(), metadata.offset());
    }

    private void logFailure(LibraryEvent libraryEvent, Throwable ex) {
        log.error("Event gönderilemedi. key={}, hata={}", libraryEvent.libraryEventId(), ex.getMessage(), ex);
    }
}
