package com.learnkafka.producer;

import com.learnkafka.config.LibraryEventsProperties;
import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.exception.LibraryEventPublishException;
import com.learnkafka.util.TestEvents;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LibraryEventsProducerTest {

    private static final String TOPIC = "library-events";

    @Mock
    private KafkaTemplate<Integer, LibraryEvent> kafkaTemplate;

    private LibraryEventsProducer producer;

    @BeforeEach
    void setUp() {
        producer = new LibraryEventsProducer(kafkaTemplate,
                new LibraryEventsProperties(TOPIC, 3, (short) 1, Duration.ofSeconds(1)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void sendSync_basarili_keyVeHeaderIleGonderir() {
        var event = TestEvents.updateEvent(7, 123);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<Integer, LibraryEvent> producerRecord = invocation.getArgument(0);
            var metadata = new RecordMetadata(new TopicPartition(TOPIC, 1), 42, 0, 0L, 4, 100);
            return CompletableFuture.completedFuture(new SendResult<>(producerRecord, metadata));
        });

        var result = producer.sendSync(event);

        ArgumentCaptor<ProducerRecord<Integer, LibraryEvent>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        var sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo(TOPIC);
        assertThat(sent.key()).isEqualTo(7);
        assertThat(sent.value()).isEqualTo(event);
        assertThat(new String(sent.headers().lastHeader("event-source").value(), StandardCharsets.UTF_8))
                .isEqualTo("library-events-producer");
        assertThat(result.getRecordMetadata().offset()).isEqualTo(42);
    }

    @Test
    @SuppressWarnings("unchecked")
    void sendSync_brokerHatasi_LibraryEventPublishExceptionFirlatir() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker'a ulaşılamadı")));

        var event = TestEvents.updateEvent(7, 123);

        assertThatThrownBy(() -> producer.sendSync(event))
                .isInstanceOf(LibraryEventPublishException.class)
                .hasRootCauseMessage("Broker'a ulaşılamadı");
    }

    @Test
    @SuppressWarnings("unchecked")
    void sendSync_zamanAsimi_LibraryEventPublishExceptionFirlatir() {
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

        var event = TestEvents.updateEvent(7, 123);

        assertThatThrownBy(() -> producer.sendSync(event))
                .isInstanceOf(LibraryEventPublishException.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void sendAsync_hata_istisnaFirlatmazFutureIleBildirir() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker'a ulaşılamadı")));

        var future = producer.sendAsync(TestEvents.newEvent(1));

        assertThat(future).isCompletedExceptionally();
    }
}
