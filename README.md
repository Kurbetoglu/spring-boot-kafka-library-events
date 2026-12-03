# Library Inventory — Spring Boot & Apache Kafka

Kütüphaneye eklenen ve güncellenen kitapları **event-driven** mimariyle işleyen iki mikroservis.
Udemy'deki **"Kafka MicroServices with Spring Boot, Docker, Kubernetes, AI"** (Pragmatic Code School) kursunun
projesi takip edilerek yazıldı.

```mermaid
flowchart LR
    C[İstemci] -- "POST / PUT /v1/libraryevents" --> P[library-events-producer<br/>:8080]
    P -- "KafkaTemplate<br/>(transactional, idempotent)" --> T[(Kafka topic<br/>library-events<br/>3 partition)]
    T -- "@KafkaListener<br/>(3 thread, read_committed)" --> CO[library-events-consumer<br/>:8081]
    CO -- "JPA + Flyway" --> DB[(PostgreSQL)]
    CO -. "retry'lar bitince" .-> DLT[(library-events.DLT)]
    CO -. "retry'lar bitince" .-> F[(library_event_failure<br/>tablosu)]
```

| Servis | Görevi |
|---|---|
| `library-events-producer` | REST isteğini doğrular, `LibraryEvent`'i JSON olarak `library-events` topic'ine yazar. |
| `library-events-consumer` | Topic'i dinler, `NEW` event'leri kaydeder, `UPDATE` event'leri uygular. Hatalı kayıtları retry eder; düzelmezse DLT'ye ve hata tablosuna yazar. Kitap CRUD ve sorgu endpoint'leri sunar. |

## Teknolojiler

Java 21 · Spring Boot 4.2 · Spring Kafka 4.2 · Apache Kafka 4.3 (KRaft, ZooKeeper yok) · PostgreSQL 17 · Flyway ·
springdoc-openapi (Swagger) · Spring Boot Actuator · JUnit 5 · Embedded Kafka · Testcontainers · JaCoCo · SonarQube ·
GitHub Actions · Docker · Kubernetes

## Proje yapısı

```text
.
├── docker-compose.yml               # Kafka (tek broker) + PostgreSQL + Kafka UI (+ servisler, "apps" profili)
├── docker-compose-multi-broker.yml  # 3 broker'lı Kafka kümesi (replikasyon/ISR denemeleri için)
├── docker-compose-sonar.yml         # SonarQube Community Build + kendi PostgreSQL'i (statik kod analizi)
├── .github/workflows/ci.yml         # Test + JaCoCo + SonarQube analizi ve Quality Gate kontrolü
├── docs/NOTLAR.md                   # Kurs boyunca öğrenilen kavramların Türkçe özeti
├── kubernetes/                      # Deployment, Service, ConfigMap, Secret, Ingress
├── library-events-producer/
│   └── src/main/java/com/learnkafka
│       ├── controller/  LibraryEventsController, LibraryEventsControllerAdvice
│       ├── service/     LibraryEventService (iş kuralları, @Transactional)
│       ├── producer/    LibraryEventsProducer (async, sync, executeInTransaction)
│       ├── config/      topic oluşturma, ayarlar, OpenAPI
│       └── health/      KafkaReadinessHealthIndicator
└── library-events-consumer/
    └── src/main/java/com/learnkafka
        ├── consumer/    @KafkaListener (otomatik ve manuel ack), LibraryEventRecoverer
        ├── config/      DefaultErrorHandler (retry + recovery), topic'ler
        ├── service/     LibraryEventService, BookService, FailureRecordService
        ├── entity/      LibraryEvent, Book, LibraryEventFailure
        └── controller/  BookController, LibraryEventController
```

## Çalıştırma

Gereksinimler: **JDK 21** ve **Docker**. Maven kurulu olmasına gerek yok, Maven wrapper (`./mvnw`) kullanılır.

### 1) Bilgisayarda (geliştirme)

```bash
docker compose up -d                                  # Kafka :9092, PostgreSQL :5434, Kafka UI :8090
cd library-events-producer && ./mvnw spring-boot:run   # :8080
cd library-events-consumer && ./mvnw spring-boot:run   # :8081 (ayrı terminalde)
```

`local` profilinde Spring Boot Docker Compose desteği açık. `docker compose up` çalıştırmayı unutsanız bile
`bootRun` kök dizindeki `docker-compose.yml`'yi kendisi ayağa kaldırır.

### 2) Her şey container olarak

```bash
docker compose --profile apps up -d --build
```

### Adresler

| Adres | Açıklama |
|---|---|
| http://localhost:8080/swagger-ui.html | Producer Swagger |
| http://localhost:8081/swagger-ui.html | Consumer Swagger |
| http://localhost:8080/actuator/health | Producer sağlık durumu (Kafka dahil) |
| http://localhost:8081/actuator/health | Consumer sağlık durumu (Kafka + DB) |
| http://localhost:8090 | Kafka UI (topic'ler, mesajlar, consumer group'lar) |

## Örnek istekler

```bash
# Yeni kitap (asenkron gönderim, 201)
curl -i -X POST localhost:8080/v1/libraryevents -H 'Content-Type: application/json' -d '{
  "libraryEventId": null, "libraryEventType": "NEW",
  "book": {"bookId": 456, "bookName": "Kafka Using Spring Boot", "bookAuthor": "Dilip"}
}'

# Consumer'ın kaydettiği event'ler (libraryEventId'yi buradan alın)
curl localhost:8081/v1/libraryevents

# Güncelleme (senkron gönderim; libraryEventId Kafka mesaj anahtarı olur)
curl -i -X PUT localhost:8080/v1/libraryevents -H 'Content-Type: application/json' -d '{
  "libraryEventId": 1, "libraryEventType": "UPDATE",
  "book": {"bookId": 456, "bookName": "Kafka Using Spring Boot 2.Baskı", "bookAuthor": "Dilip"}
}'

# Tek transaction içinde birden fazla event
curl -i -X POST localhost:8080/v1/libraryevents/batch -H 'Content-Type: application/json' -d '[
  {"libraryEventType": "NEW", "book": {"bookId": 1, "bookName": "Clean Code", "bookAuthor": "Robert C. Martin"}},
  {"libraryEventType": "NEW", "book": {"bookId": 2, "bookName": "Refactoring", "bookAuthor": "Martin Fowler"}}
]'

# Retry'ı gözlemlemek için: id=999 consumer'da geçici hata üretir (1 deneme + 2 retry, sonra DLT + tablo)
curl -i -X PUT localhost:8080/v1/libraryevents -H 'Content-Type: application/json' -d '{
  "libraryEventId": 999, "libraryEventType": "UPDATE",
  "book": {"bookId": 1, "bookName": "x", "bookAuthor": "y"}
}'

# İşlenemeyen kayıtlar
curl localhost:8081/v1/libraryevents/failures
curl localhost:8081/v1/books
```

## Hata yönetimi (consumer)

| Durum | Exception | Retry? | Sonuç |
|---|---|---|---|
| Bozuk JSON | `DeserializationException` | Hayır | Ham mesaj DLT'ye ve tabloya yazılır, listener hiç çağrılmaz |
| UPDATE'te id yok, olmayan id, aynı bookId ile ikinci NEW | `IllegalArgumentException` | Hayır | DLT + tablo |
| Geçici DB hatası (id=999 simülasyonu) | `RecoverableDataAccessException` | Evet, 2 kez (1 sn, 2 sn) | Denemeler biterse DLT + tablo |

Recovery stratejisi `app.kafka.recovery-mode` ile değişir: `dlt`, `db`, `both` (varsayılan) ya da `log`.
Offset'i elle commit etmek için `KAFKA_ACK_MODE=manual` ortam değişkeni verin.

## Testler

```bash
cd library-events-producer && ./mvnw verify   # MockMvc birim testleri + Embedded Kafka entegrasyon testleri
cd library-events-consumer && ./mvnw verify   # Embedded Kafka + Testcontainers PostgreSQL (Docker gerekir)
```

> **Türkçe locale notu:** Gömülü Kafka broker'ı `"classic".toUpperCase()` çağrısını Türkçe locale'de
> `CLASSİC` yaptığı için açılmıyor. `pom.xml`'deki `maven-surefire-plugin` ayarı bu yüzden test JVM'ini `en-US`
> locale ile başlatıyor.

## Statik kod analizi (SonarQube)

Her iki servis de `sonar-maven-plugin` ve `jacoco-maven-plugin` ile SonarQube'a bağlı. `verify` aşamasında testler
çalışır ve JaCoCo kapsam raporunu (`target/site/jacoco/jacoco.xml`) üretir; `sonar:sonar` hedefi kaynak kodu,
derlenmiş sınıfları ve bu raporu SonarQube'a gönderir. Proje anahtarı ve kapsam ayarları `pom.xml`'deki `sonar.*`
özelliklerinde.

```bash
docker compose -f docker-compose-sonar.yml up -d   # http://localhost:9000, ilk girişte admin/admin -> yeni şifre
```

SonarQube arayüzünde **My Account → Security** altından bir *Global Analysis Token* üretin, sonra:

```bash
export SONAR_TOKEN=<token>                         # SONAR_HOST_URL verilmezse http://localhost:9000 kullanılır
cd library-events-producer && ./mvnw verify sonar:sonar
cd library-events-consumer && ./mvnw verify sonar:sonar
```

| Proje | Java satırı (ncloc) | Test | Kapsam | Tekrar | Açık bulgu | Quality Gate |
|---|---|---|---|---|---|---|
| producer | 356 | 16 | %81,9 | %0 | 0 | Geçti |
| consumer | 873 | 17 | %85,5 | %0 | 0 | Geçti |

- **Quality Profile:** Projeler `Sonar way comprehensive` (608 Java kuralı) ile analiz ediliyor. Varsayılan
  `Sonar way core` (263 kural) hiç bulgu üretmemişti; geniş profil 19 bulgu buldu (17× `java:S6213` —
  `record` adlı değişkenler, 2× `java:S5778` — `assertThatThrownBy` lambda'sında birden fazla çağrı). Hepsi düzeltildi.
- **Quality Gate:** Varsayılan `Sonar way`: yeni kodda 0 bulgu, en az %80 kapsam, en fazla %3 tekrar. Düzeltmeler
  sırasında dokunulan satırlar yeni kod sayıldığı için consumer, yeni kod kapsamı %72,4'te kalınca kırmızıya düştü.
  `LibraryEventRecoverer`, `LibraryEventsManualAckConsumer` ve `FailureRecordService` için birim testleri yazılınca
  yeni kod kapsamı %97'ye çıktı ve gate yeşile döndü.
- **CI:** `.github/workflows/ci.yml` her push ve PR'da testleri çalıştırır. Depoda `SONAR_HOST_URL` ve `SONAR_TOKEN`
  secret'ları tanımlıysa analiz yapılır ve `sonar.qualitygate.wait=true` ile kırmızı gate pipeline'ı durdurur.
- **`sonar.host.url` açıkça yazılı olmalı.** Verilmezse `sonar-maven-plugin` 5.x varsayılan olarak SonarQube Cloud'a
  (`sonarcloud.io`) bağlanmaya çalışır ve token'ı oraya gönderir; Maven'a geçişte bu yaşandı (HTTP 403). `pom.xml`'de
  `http://localhost:9000` yazılı, `SONAR_HOST_URL` ortam değişkeni bu değeri ezer.
- Maven scanner'ı `pom.xml`'i de XML olarak analiz eder; SonarQube'daki toplam satır sayısı bu yüzden Java satırından
  fazladır (producer: 356 Java + 116 XML).
- Analizi değişiklikleri commit ettikten sonra çalıştırın. SonarQube yeni kodu ve satır sahiplerini `git blame` ile
  bulur; commit edilmemiş dosyalar için "Missing blame information" uyarısı verir.

## Kubernetes (minikube)

```bash
minikube start
minikube addons enable ingress
docker compose up -d                                   # Kafka ve PostgreSQL host'ta çalışmaya devam eder
minikube image build -t library-events-producer:latest library-events-producer
minikube image build -t library-events-consumer:latest library-events-consumer
kubectl apply -f kubernetes/
kubectl get pods -w
kubectl port-forward svc/library-events-producer 8080:8080
```

Pod'lar Kafka'ya `host.docker.internal:29092` ve PostgreSQL'e `host.docker.internal:5434` üzerinden ulaşır.
Ayarlar ConfigMap'te, veritabanı parolası Secret'ta tutulur. Readiness probe Kafka'ya ulaşılamadığında pod'u
trafikten çıkarır ama yeniden başlatmaz.

## Kurs bölümleri ve kodda karşılıkları

| Kurs bölümü | Nerede |
|---|---|
| Kafka kurulumu, KRaft, CLI ile produce/consume, 3 broker'lı küme | `docker-compose.yml`, `docker-compose-multi-broker.yml`, `docs/NOTLAR.md` |
| Producer: KafkaTemplate, JsonSerializer, sync/async gönderim, key ile gönderim | `producer/LibraryEventsProducer` |
| RestControllerAdvice ile hata yönetimi, Spring profilleri | `LibraryEventsControllerAdvice`, `application-*.yml` |
| Unit ve integration testler (MockMvc, Embedded Kafka) | `library-events-producer/src/test` |
| Swagger / OpenAPI | `config/OpenApiConfig`, `/swagger-ui.html` |
| Consumer: @KafkaListener, JsonDeserializer, consumer group, offset yönetimi, concurrency | `consumer/`, `application.yml` |
| PostgreSQL + Flyway + JPA | `entity/`, `db/migration/` |
| Reliable producer (acks, retries, idempotence, timeout'lar) | producer `application.yml` |
| Consumer retry & recovery (DefaultErrorHandler, RetryListener, DLT, hata tablosu) | `config/LibraryEventsConsumerConfig`, `consumer/LibraryEventRecoverer` |
| Kafka transactions / exactly-once | `LibraryEventService` (`@Transactional`), `sendAllInTransaction`, consumer `read_committed` |
| Actuator health / readiness | `health/KafkaReadinessHealthIndicator`, `management.*` ayarları |
| Executable jar, Docker imajı | `Dockerfile` (çok aşamalı, katmanlı jar) |
| Kubernetes: Deployment, Service, Ingress, ConfigMap, Secret, probe'lar | `kubernetes/` |
