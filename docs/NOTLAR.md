# Kafka & Spring Boot — Çalışma Notları

Kursun bölümlerini izlerken referans olarak kullanmak için kısa notlar. Her başlığın sonunda,
konunun bu projede nerede uygulandığı yazıyor.

## 1. Temel kavramlar

- **Broker:** Mesajları diskte tutan Kafka sunucusu. Birden fazla broker bir **küme (cluster)** oluşturur.
- **Topic:** Mesajların yazıldığı mantıksal kanal. Örnek: `library-events`.
- **Partition:** Topic'in parçaları. Paralelliğin birimi budur. Bir partition içindeki mesajlar sıralıdır,
  partition'lar arasında sıra garantisi yoktur.
- **Offset:** Mesajın partition içindeki sıra numarası. Consumer kaldığı yeri offset ile hatırlar ve bu bilgiyi
  `__consumer_offsets` topic'ine yazar.
- **Key:** Aynı key'e sahip mesajlar `hash(key) % partitionSayısı` ile hep aynı partition'a gider, böylece sıraları
  korunur. Key `null` ise mesajlar partition'lara dağıtılır.
  → Projede `libraryEventId` key olarak kullanılıyor. Aynı kitabın UPDATE'leri sırayla işleniyor.
- **KRaft:** Kafka 4 ile ZooKeeper tamamen kalktı. Metadata'yı controller rolündeki broker'lar Raft protokolüyle
  yönetiyor (`KAFKA_PROCESS_ROLES: broker,controller`).
- **Retention:** Mesajlar okunduktan sonra silinmez. `retention.ms` (varsayılan 7 gün) dolunca silinir.
  Kafka bir kuyruk değil, bir **commit log**'dur.

CLI ile denemek için:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic library-events
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic library-events --from-beginning --formatter-property print.key=true
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group library-events-listener-group     # LAG kolonu: okunmayı bekleyen mesaj sayısı
```

## 2. Dağıtık sistem: replikasyon, leader, ISR

- Her partition'ın bir **leader**'ı ve `replication-factor - 1` adet **follower**'ı vardır. Okuma ve yazma
  leader üzerinden yapılır, follower'lar leader'ı kopyalar.
- **ISR (in-sync replicas):** Leader'a yetişmiş replikalar. Leader düşerse yeni leader ISR içinden seçilir.
- **min.insync.replicas:** `acks=all` ile yazarken en az kaç replikanın yazmış olması gerektiğini belirler.
  RF=3 ve min ISR=2 ise bir broker düşse bile yazma devam eder, iki broker düşerse
  `NotEnoughReplicasException` alınır.
  → `docker-compose-multi-broker.yml` ile deneyin: `docker stop kafka2` sonrası `--describe` çıktısındaki
  Leader ve Isr kolonlarını izleyin.

## 3. Producer

- **KafkaTemplate:** Spring'in producer soyutlaması. `send()` her zaman asenkron çalışır ve `CompletableFuture` döner.
  - Asenkron: `send(...).whenComplete(...)`. İstek hemen döner, sonuç callback'te loglanır (`POST`).
  - Senkron: `send(...).get(timeout)`. Broker onayı beklenir, hata çağırana exception olarak döner (`PUT`).
- **Altta neler oluyor:** serializer → partitioner → `RecordAccumulator` (partition başına batch) →
  ayrı bir `Sender` thread'i batch'leri broker'a yollar. `batch.size` ve `linger.ms` batch'lemeyi kontrol eder.
- **Serializer:** `StringSerializer` kullanılırsa nesneyi elle JSON'a çevirmek gerekir. `JacksonJsonSerializer`
  bunu kendisi yapar. `spring.json.add.type.headers=false` ile sınıf adı header'a yazılmaz, böylece consumer
  kendi DTO'suna bağımsız olarak çevirebilir.
- **Güvenilir producer ayarları** (projede `application.yml`):
  - `acks=all`: tüm ISR yazmadan onay verilmez.
  - `retries` + `retry.backoff.ms`: geçici hatalarda tekrar dener.
  - `enable.idempotence=true`: retry'da aynı mesaj iki kez yazılmaz (producer id + sequence numarası).
  - `max.in.flight.requests.per.connection<=5`: idempotence açıkken sıra korunur.
  - `delivery.timeout.ms`: retry'lar dahil bir mesaj için toplam süre sınırı.

## 4. Consumer

- **Poll döngüsü:** `@KafkaListener` arkasında bir `KafkaMessageListenerContainer` thread'i `poll()` yapar,
  gelen kayıtları listener metoduna tek tek verir.
- **Consumer group:** Aynı `group.id`'ye sahip consumer'lar partition'ları paylaşır. Bir partition aynı anda
  gruptaki tek bir consumer'a atanır. Consumer eklenince ya da çıkınca **rebalance** olur.
  Partition sayısından fazla consumer boşta bekler.
- **Concurrency:** `spring.kafka.listener.concurrency: 3` ayarı aynı uygulamada 3 consumer thread'i açar
  (3 partition, 3 thread).
- **Offset commit:**
  - Varsayılan `AckMode.BATCH`: `poll()` ile gelen kayıtların hepsi işlenince Spring commit eder.
  - `AckMode.MANUAL`: listener `acknowledgment.acknowledge()` çağırır.
    → `LibraryEventsManualAckConsumer` (`KAFKA_ACK_MODE=manual`).
- **ErrorHandlingDeserializer:** Bozuk bir mesaj deserialize edilemezse consumer aynı offset'te takılıp
  kalmaz. Hata error handler'a iletilir, kayıt DLT'ye gider (*poison pill* koruması).
- **Zamanlama ayarları:**
  - `session.timeout.ms` / `heartbeat.interval.ms`: consumer'ın canlı olduğu arka plandaki heartbeat ile anlaşılır.
  - `max.poll.interval.ms`: iki `poll()` arasındaki en uzun süre. İşlem bundan uzun sürerse consumer gruptan
    atılır ve rebalance olur.
  - `fetch.min.bytes` / `fetch.max.wait.ms`: gecikme ile verimlilik arasındaki denge.

## 5. Consumer'da hata yönetimi: retry ve recovery

`DefaultErrorHandler` şu sırayla çalışır:

1. Listener exception fırlatır.
2. Exception **retry edilebilir** ise aynı kayıt backoff ile tekrar denenir. Projede
   `ExponentialBackOffWithMaxRetries(2)`: 1 sn, sonra 2 sn bekler.
3. Retry edilemez ise (`IllegalArgumentException`, `DeserializationException`...) ya da denemeler bittiyse
   kayıt **recoverer**'a verilir.
4. Recoverer kaydı DLT'ye ve/veya veritabanına yazar. Offset commit edilir ve sıradaki kayda geçilir.

`RetryListener` her başarısız denemede log basar. Recovery modları `LibraryEventRecoverer` sınıfında.

## 6. Transaction ve exactly-once

- `transaction-id-prefix` tanımlanınca producer transactional olur. Birden fazla mesaj ya hep birlikte görünür
  ya da hiçbiri görünmez.
  - Yaklaşım 1: `@Transactional` (Spring Boot bir `KafkaTransactionManager` oluşturur).
    → `LibraryEventService.publishNewEvent / publishUpdateEvent`
  - Yaklaşım 2: `kafkaTemplate.executeInTransaction(...)`.
    → `LibraryEventsProducer.sendAllInTransaction` (`/v1/libraryevents/batch`)
- Consumer `isolation.level=read_committed` ile yalnızca commit edilmiş mesajları okur. Abort edilen
  transaction'ların mesajlarını hiç görmez.

## 7. Test

- **Birim test:** `@WebMvcTest` + `@MockitoBean` ile Kafka olmadan controller test edilir.
- **Entegrasyon testi:** `@EmbeddedKafka` gerçek bir broker'ı JVM içinde başlatır.
  Consumer testlerinde PostgreSQL, Testcontainers ile gerçek bir container'da çalışır.
- Listener'ın partition'ları almasını beklemek için `ContainerTestUtils.waitForAssignment(...)` kullanılır.
  Beklenmezse test mesajı listener hazır olmadan gönderilebilir.
- Retry sayısını doğrulamak için `@MockitoSpyBean` + `verify(..., timeout(...).times(3))`.

## 8. Actuator, Docker, Kubernetes

- `/actuator/health/liveness`: uygulama yaşıyor mu? Başarısız olursa Kubernetes pod'u **yeniden başlatır**.
- `/actuator/health/readiness`: trafik almaya hazır mı? Başarısız olursa pod Service'ten **çıkarılır**.
  Kafka ya da DB erişimi readiness'a eklenmeli, liveness'a eklenmemeli. Aksi halde Kafka kesintisinde tüm
  pod'lar boş yere yeniden başlar.
- Docker imajı iki aşamalı: JDK ile derlenir, sadece JRE ile çalışır. Jar `-Djarmode=tools extract --layers`
  ile katmanlara ayrılır. Kod değişince yalnızca son ve küçük katman yeniden oluşur.
- Kubernetes'te ayarlar **ConfigMap**'te, parolalar **Secret**'ta tutulur ve `envFrom` ile container'a
  ortam değişkeni olarak verilir. Spring Boot bunları `${DB_URL}` gibi placeholder'larla okur.

## 9. Statik kod analizi: SonarQube

- **Statik analiz:** Kod çalıştırılmadan, kaynak kod ve bytecode üzerinden kurallarla incelenir. Derleyicinin
  yakalamadığı hata riskleri, güvenlik açıkları ve bakım zorluğu yaratan kalıplar bulunur.
- **Mimari:** Scanner (burada Maven eklentisi) analizi geliştiricinin makinesinde veya CI'da yapar ve raporu
  sunucuya yollar. Sunucudaki *Compute Engine* raporu işleyip veritabanına yazar, arayüz sonuçları gösterir.
- **Software qualities:** Bulgular *Security*, *Reliability* ve *Maintainability* olarak sınıflanır,
  önem derecesi Blocker / High / Medium / Low / Info'dur. Her kalite için A–E arası bir not verilir.
- **Quality Profile:** Bir dil için hangi kuralların aktif olduğu. Projede `Sonar way comprehensive` kullanılıyor.
- **Quality Gate:** Analizin geçip geçmediğine karar veren koşullar. *Clean as You Code* yaklaşımıyla koşullar
  **yeni koda** uygulanır: eski borç yavaşça temizlenirken yeni eklenen kodun temiz olması zorunlu tutulur.
- **Kapsam (coverage):** SonarQube testleri kendisi çalıştırmaz. JaCoCo'nun XML raporunu okur
  (`sonar.coverage.jacoco.xmlReportPaths`).
  → `pom.xml` içindeki `jacoco-maven-plugin`, `sonar-maven-plugin` ve `sonar.*` özellikleri, `docker-compose-sonar.yml`,
  `.github/workflows/ci.yml`.
