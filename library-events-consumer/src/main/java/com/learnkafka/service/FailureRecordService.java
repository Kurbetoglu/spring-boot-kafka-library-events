package com.learnkafka.service;

import com.learnkafka.dto.LibraryEventFailureResponse;
import com.learnkafka.entity.LibraryEventFailure;
import com.learnkafka.repository.LibraryEventFailureRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * İşlenemeyen kayıtları library_event_failure tablosuna yazar.
 */
@Service
public class FailureRecordService {

    private static final Logger log = LoggerFactory.getLogger(FailureRecordService.class);

    private final LibraryEventFailureRepository repository;
    private final JsonMapper jsonMapper;

    public FailureRecordService(LibraryEventFailureRepository repository, JsonMapper jsonMapper) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
    }

    @Transactional
    public void save(ConsumerRecord<?, ?> consumerRecord, Exception exception) {
        Throwable rootCause = NestedExceptionUtils.getMostSpecificCause(exception);
        var failure = new LibraryEventFailure(
                consumerRecord.topic(),
                consumerRecord.partition(),
                consumerRecord.offset(),
                consumerRecord.key() == null ? null : consumerRecord.key().toString(),
                payloadOf(consumerRecord, exception),
                rootCause.getClass().getName(),
                rootCause.getMessage());
        repository.save(failure);
        log.warn("Başarısız kayıt tabloya yazıldı. id={}, offset={}", failure.getId(), consumerRecord.offset());
    }

    @Transactional(readOnly = true)
    public List<LibraryEventFailureResponse> findAll() {
        return repository.findAll().stream().map(LibraryEventFailureResponse::from).toList();
    }

    private String payloadOf(ConsumerRecord<?, ?> consumerRecord, Exception exception) {
        Throwable cause = exception;
        while (cause != null) {
            if (cause instanceof DeserializationException deserializationException && deserializationException.getData() != null) {
                return new String(deserializationException.getData(), StandardCharsets.UTF_8);
            }
            cause = cause.getCause();
        }
        if (consumerRecord.value() == null) {
            return null;
        }
        try {
            return jsonMapper.writeValueAsString(consumerRecord.value());
        } catch (RuntimeException e) {
            return String.valueOf(consumerRecord.value());
        }
    }
}
