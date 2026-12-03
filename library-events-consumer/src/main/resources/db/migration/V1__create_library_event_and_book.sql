CREATE TABLE library_event
(
    library_event_id SERIAL PRIMARY KEY,
    event_type       VARCHAR(20)              NOT NULL,
    created_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

CREATE TABLE book
(
    book_id          INTEGER PRIMARY KEY,
    book_name        VARCHAR(255)             NOT NULL,
    book_author      VARCHAR(255)             NOT NULL,
    library_event_id INTEGER UNIQUE,
    created_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    updated_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
    CONSTRAINT fk_book_library_event FOREIGN KEY (library_event_id) REFERENCES library_event (library_event_id)
);
