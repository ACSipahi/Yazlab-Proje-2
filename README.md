# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

SUMO'da çalışan gerçek bir yol ağının (OpenStreetMap) ışıklı kavşaklarından araç verisi üretilir,
Kafka ve Spark Structured Streaming ile kısa zaman pencerelerinde işlenir, ClickHouse'a yazılır
ve Grafana'da izlenir. Eşik tabanlı karar servisi pencere sonuçlarına göre sinyal planını TraCI ile
günceller (kapalı çevrim). Sabit zamanlı kontrol ile adaptif kontrol karşılaştırılır.

## Mimari

```mermaid
flowchart LR
    OSM[OpenStreetMap] --> SUMO[SUMO + TraCI]
    SUMO --> P[Python Kafka Producer]
    P --> K[Apache Kafka]
    K --> S[Spark Structured Streaming]
    S --> CH[(ClickHouse)]
    CH --> G[Grafana]
    CH --> D[Eşik Tabanlı Karar Servisi]
    D -- TraCI: sinyal planı --> SUMO
```

| Bileşen | Görev |
|---|---|
| SUMO + TraCI | Trafik simülasyonu, ölçüm alma, sinyal planını değiştirme |
| Kafka (`traffic-raw`) | Ham ölçümlerin akışı |
| Spark | 30 sn'lik (simülasyon zamanı) pencerelerde kuyruk, bekleme, hız, doluluk ortalamaları |
| ClickHouse | `traffic.metrics` (pencere sonuçları), `traffic.decisions` (kontrol kararları) |
| Karar servisi | Düşük / orta / yüksek seviye, ardışık pencere şartı, histerezis, minimum kontrol aralığı |
| Grafana | Kavşak durumu, seçili plan, kuyruk/bekleme, kontrol değişiklikleri, gecikme |

## Gereksinimler

- Docker Desktop (Docker Compose dahil)
- Python 3.10 veya üstü
- SUMO 1.29 (`sumo --version` çalışmalı, `SUMO_HOME` tanımlı olmalı)

## Kurulum ve çalıştırma

```bash
# 1) Altyapıyı başlat: Kafka, ClickHouse, Spark, Grafana
docker compose up -d

# 2) Python paketlerini kur
pip install -r requirements.txt

# 3) Tek bir koşu (örnek: yoğun senaryo, adaptif kontrol, seed 1)
cd SUMO/2026-12-10-20-01-16
python ../../simulator/producer.py --config osm.sumocfg --scenario yanyol --mode adaptive --seed 1
```

`--mode fixed` sabit zamanlı, `--mode adaptive` eşik tabanlı adaptif kontroldür.

### Tüm deneyler (3 senaryo x 2 yöntem x 3 seed = 18 koşu)

```bash
python experiments/run_experiments.py --only fixed      # hızlı, Spark gerekmez
python experiments/run_experiments.py --only adaptive   # her koşu yaklaşık 9 dk
```

Sonuçlar `results/summary.csv` dosyasına yazılır (bekleme, seyahat süresi, ortalama hız,
duruş sayısı, throughput, CO2, kuyruk, gecikme).

### Dashboard

http://localhost:3000 adresini aç. İlk giriş: kullanıcı `admin`, şifre `aziz6112`.
**Dashboards → Trafik Sinyal Kontrolü**, üstteki **Koşu** menüsünden bir koşu seçilir.

## Klasörler

| Klasör | İçerik |
|---|---|
| `SUMO/` | Haritalar ve senaryo klasörleri (normal, yan yol katılımı, şerit kapanması) |
| `simulator/` | TraCI ölçümü, Kafka producer, kapalı çevrim kontrol döngüsü |
| `controller/` | Eşik tabanlı karar mantığı, ClickHouse istemcisi |
| `config/controller.json` | Eşikler, plan ölçekleri, kavşak/ışık eşlemesi |
| `spark/` | Spark Structured Streaming işi |
| `clickhouse/` | Tablo tanımları |
| `grafana/` | Veri kaynağı ve dashboard tanımı |
| `experiments/` | Deney koşturucu |
| `results/` | Deney sonuçları |

## Senaryolar

Harita: OpenStreetMap, Kocaeli / İzmit (Gazanfer Bilge Bulvarı, Prof. Dr. Baki Komsuoğlu Bulvarı ve
Eski İstanbul Caddesi çevresi, yaklaşık 40.780–40.785 K, 29.928–29.935 D).

| Senaryo | Açıklama |
|---|---|
| `normal` | Baz senaryo, dengeli trafik |
| `yanyol` | Yan yoldan yüksek katılım (talep artışı) |
| `serit` | Şerit kapanması (yerel kapasite azalması) |

## Kontrol mantığı

Her 30 sn'lik pencere için kuyruk ve bekleme ortalamasına bakılır. Eşikler `config/controller.json`
içindedir. Seviye değişmek için ardışık 2 pencerede aynı yönde sinyal gerekir, düşmek için eşiklerin
%80'inin altına inilmelidir (histerezis) ve iki değişiklik arasında en az 90 sn geçmelidir.
Seviyeye göre çevrim süresi ölçeklenir, yeşil süreler kuyruğu uzun olan faza oranlı dağıtılır.
Yeni plan temiz bir çevrim başında uygulanır.

## Kullanılan yazılımlar ve kütüphaneler

Eclipse SUMO (TraCI, sumolib), OpenStreetMap verisi, Apache Kafka, Apache Spark 3.5,
ClickHouse, Grafana (ClickHouse veri kaynağı eklentisi), Docker Compose, kafka-python-ng.

## Sık karşılaşılan sorunlar

- `docker compose ps` ile dört servisin de `Up` olduğunu kontrol et.
- Spark'ı sıfırlamak için: `docker compose up -d --force-recreate spark`
- Adaptif koşuda `UYARI: pencere bulunamadı` çıkıyorsa Spark yetişemiyordur, `docker compose logs spark`.
