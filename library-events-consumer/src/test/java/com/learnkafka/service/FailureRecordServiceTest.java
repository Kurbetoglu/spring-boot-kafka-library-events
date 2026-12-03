package com.learnkafka.service;

import com.learnkafka.entity.LibraryEventFailure;
import com.learnkafka.repository.LibraryEventFailureRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FailureRecordServiceTest {

    private final LibraryEventFailureRepository repository = mock(LibraryEventFailureRepository.class);
    private final JsonMapper jsonMapper = mock(JsonMapper.class);
    private final FailureRecordService service = new FailureRecordService(repository, jsonMapper);

    @Test
    void save_degerJsonaCevrilemez_toStringIleKaydedilir() {
        when(jsonMapper.writeValueAsString(any())).thenThrow(new IllegalStateException("Serileştirilemedi"));
        var consumerRecord = new ConsumerRecord<Integer, Object>("library-events", 2, 10L, 7, new StringBuilder("ham değer"));

        service.save(consumerRecord, new IllegalArgumentException("Geçersiz event"));

        var failure = savedFailure();
        assertThat(failure.getPayload()).isEqualTo("ham değer");
        assertThat(failure.getRecordKey()).isEqualTo("7");
        assertThat(failure.getExceptionClass()).isEqualTo(IllegalArgumentException.class.getName());
    }

    @Test
    void save_deserializationHatasi_hamByteVerisiVeKokNedenKaydedilir() {
        byte[] raw = "{bozuk json".getBytes(StandardCharsets.UTF_8);
        var deserializationException = new DeserializationException("JSON okunamadı", raw, false, null);
        var wrapped = new ListenerExecutionFailedException("Listener hata verdi", deserializationException);
        var consumerRecord = new ConsumerRecord<Integer, Object>("library-events", 0, 3L, null, null);

        service.save(consumerRecord, wrapped);

        var failure = savedFailure();
        assertThat(failure.getPayload()).isEqualTo("{bozuk json");
        assertThat(failure.getRecordKey()).isNull();
        assertThat(failure.getExceptionClass()).isEqualTo(DeserializationException.class.getName());
    }

    private LibraryEventFailure savedFailure() {
        var captor = ArgumentCaptor.forClass(LibraryEventFailure.class);
        verify(repository).save(captor.capture());
        return captor.getValue();
    }
}
