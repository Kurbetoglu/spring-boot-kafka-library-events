package com.learnkafka.dto;

import com.learnkafka.entity.LibraryEventFailure;

import java.time.Instant;

public record LibraryEventFailureResponse(Long id, String topic, Integer partition, Long offset, String recordKey,
                                          String payload, String exceptionClass, String exceptionMessage,
                                          Instant createdAt) {

    public static LibraryEventFailureResponse from(LibraryEventFailure failure) {
        return new LibraryEventFailureResponse(failure.getId(), failure.getTopic(), failure.getPartitionId(),
                failure.getOffsetValue(), failure.getRecordKey(), failure.getPayload(), failure.getExceptionClass(),
                failure.getExceptionMessage(), failure.getCreatedAt());
    }
}
