# AGENTS.md

Bu depoda çalışan kodlama asistanları (Copilot, Claude Code vb.) için kurallar.

## Proje

- İki bağımsız Maven projesi var: `library-events-producer` ve `library-events-consumer`. Her biri kendi
  dizininde Maven wrapper (`./mvnw`) ile derlenir. Kök dizinde ortak bir build yok. JDK 21 kullanılır.
- Java 21, Spring Boot 4.x, Spring Kafka 4.x. Jackson 3 kullanılıyor (`tools.jackson.*` paketleri);
  `com.fasterxml.jackson.databind` import etme.
- Paket kökü `com.learnkafka`. Katmanlar: `controller` → `service` → `producer` / `repository`.

## Kodlama kuralları

- DTO'lar `record`, entity'ler setter'ı olmayan sınıflar (değişiklik `changeDetails` gibi metodlarla).
  Lombok kullanılmıyor.
- REST hataları `ProblemDetail` ile döner. Yeni exception'lar için `*ControllerAdvice` / `RestExceptionHandler`
  sınıfına handler ekle.
- Consumer'da retry edilmemesi gereken hatalar `IllegalArgumentException` olarak fırlatılır. Geçici hatalar için
  `RecoverableDataAccessException` gibi retry edilen tipler kullanılır.
- Veritabanı şeması yalnızca Flyway ile değişir. Yeni migration `V{n}__aciklama.sql` olarak eklenir, mevcut
  migration'lar değiştirilmez (`ddl-auto: validate`).
- Log mesajları ve kullanıcıya dönen hata mesajları Türkçe.

## Test

- Controller birim testleri `@WebMvcTest` + `@MockitoBean`, entegrasyon testleri `@EmbeddedKafka`
  (consumer'da ek olarak Testcontainers PostgreSQL, `support/IntegrationTest` meta-annotation'ı).
- Test metodu adları `metod_durum_beklenenSonuc` biçiminde ve Türkçe.
- Değişiklikten sonra ilgili projede `./mvnw verify` çalıştır. Consumer testleri için Docker açık olmalı.

## Statik analiz

- SonarQube Quality Gate'i (`Sonar way`) yeni kodda geçmeli: 0 yeni bulgu, en az %80 kapsam, en fazla %3 tekrar.
- Yerel kontrol: `docker compose -f docker-compose-sonar.yml up -d`, ardından `SONAR_TOKEN=... ./mvnw verify sonar:sonar`.
- `record` gibi kısıtlı tanımlayıcıları değişken adı olarak kullanma (`java:S6213`); `consumerRecord` gibi adlar ver.

## Commit mesajları

Türkçe, geçmiş zaman kipinde, yapılan işi anlatan cümleler (ör. "Consumer'a manuel offset commit desteği eklendi").
