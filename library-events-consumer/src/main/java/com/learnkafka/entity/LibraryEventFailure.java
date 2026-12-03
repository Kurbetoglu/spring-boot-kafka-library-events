package com.learnkafka.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;

@Entity
@Table(name = "library_event_failure")
public class LibraryEventFailure {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String topic;

    @Column(name = "partition_id", nullable = false)
    private Integer partitionId;

    @Column(name = "offset_value", nullable = false)
    private Long offsetValue;

    @Column(name = "record_key")
    private String recordKey;

    @Column(columnDefinition = "text")
    private String payload;

    @Column(name = "exception_class", nullable = false, length = 500)
    private String exceptionClass;

    @Column(name = "exception_message", columnDefinition = "text")
    private String exceptionMessage;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected LibraryEventFailure() {
    }

    public LibraryEventFailure(String topic, Integer partitionId, Long offsetValue, String recordKey, String payload,
                               String exceptionClass, String exceptionMessage) {
        this.topic = topic;
        this.partitionId = partitionId;
        this.offsetValue = offsetValue;
        this.recordKey = recordKey;
        this.payload = payload;
        this.exceptionClass = exceptionClass;
        this.exceptionMessage = exceptionMessage;
    }

    public Long getId() {
        return id;
    }

    public String getTopic() {
        return topic;
    }

    public Integer getPartitionId() {
        return partitionId;
    }

    public Long getOffsetValue() {
        return offsetValue;
    }

    public String getRecordKey() {
        return recordKey;
    }

    public String getPayload() {
        return payload;
    }

    public String getExceptionClass() {
        return exceptionClass;
    }

    public String getExceptionMessage() {
        return exceptionMessage;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
