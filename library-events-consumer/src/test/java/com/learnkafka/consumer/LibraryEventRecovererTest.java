package com.learnkafka.consumer;

import com.learnkafka.config.LibraryEventsConsumerProperties;
import com.learnkafka.config.LibraryEventsConsumerProperties.RecoveryMode;
import com.learnkafka.service.FailureRecordService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class LibraryEventRecovererTest {

    private final DeadLetterPublishingRecoverer deadLetterPublishingRecoverer = mock(DeadLetterPublishingRecoverer.class);
    private final FailureRecordService failureRecordService = mock(FailureRecordService.class);

    private final ConsumerRecord<Integer, String> consumerRecord = new ConsumerRecord<>("library-events", 1, 42L, 7, "{}");
    private final Exception exception = new IllegalArgumentException("Geçersiz event");

    @Test
    void accept_dltModu_yalnizcaDltyeYazar() {
        recoverer(RecoveryMode.DLT).accept(consumerRecord, exception);

        verify(deadLetterPublishingRecoverer).accept(consumerRecord, exception);
        verify(failureRecordService, never()).save(any(), any());
    }

    @Test
    void accept_dbModu_yalnizcaTabloyaYazar() {
        recoverer(RecoveryMode.DB).accept(consumerRecord, exception);

        verify(failureRecordService).save(consumerRecord, exception);
        verify(deadLetterPublishingRecoverer, never()).accept(any(), any());
    }

    @Test
    void accept_hibritModdaDltHatasi_yineDeTabloyaYazar() {
        doThrow(new KafkaException("DLT'ye yazılamadı")).when(deadLetterPublishingRecoverer).accept(consumerRecord, exception);

        recoverer(RecoveryMode.BOTH).accept(consumerRecord, exception);

        verify(deadLetterPublishingRecoverer).accept(consumerRecord, exception);
        verify(failureRecordService).save(consumerRecord, exception);
    }

    @Test
    void accept_logModu_hicbirYereYazmaz() {
        recoverer(RecoveryMode.LOG).accept(consumerRecord, exception);

        verify(deadLetterPublishingRecoverer, never()).accept(any(), any());
        verify(failureRecordService, never()).save(any(), any());
    }

    private LibraryEventRecoverer recoverer(RecoveryMode mode) {
        var properties = new LibraryEventsConsumerProperties("library-events", "library-events.DLT", 3, (short) 1, mode, null);
        return new LibraryEventRecoverer(properties, deadLetterPublishingRecoverer, failureRecordService);
    }
}
