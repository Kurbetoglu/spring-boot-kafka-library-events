-- İşlenemeyen (retry'ları tükenen) Kafka kayıtları. Sonradan incelemek veya yeniden işlemek için saklanır.
CREATE TABLE library_event_failure
(
    id                BIGSERIAL PRIMARY KEY,
    topic             VARCHAR(255)             NOT NULL,
    partition_id      INTEGER                  NOT NULL,
    offset_value      BIGINT                   NOT NULL,
    record_key        VARCHAR(255),
    payload           TEXT,
    exception_class   VARCHAR(500)             NOT NULL,
    exception_message TEXT,
    created_at        TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);
