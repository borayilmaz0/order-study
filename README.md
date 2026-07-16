# Kafka ile Asenkron Mikroservis — Order Örneği

Kafka üzerinden **event-driven (olay güdümlü)** haberleşmeyi öğrenmek için
hazırlanmış, çalışan bir örnek. Üç mikroservis, iki farklı dil, tek bir Kafka.

```
İstemci ──POST /orders──► Order Service (Python/FastAPI)
   (product, quantity,          │  yayınlar (produce)
    unit_price, customer)       ▼
                        [ topic: orders ]  ORDER_CREATED
                               │
                               ▼
                        Inventory Service (Python/FastAPI)
                               │  yayınlar (produce)
                               ▼
                        [ topic: inventory ]  STOCK_RESERVED / STOCK_FAILED
                          │            │
             dinler ◄─────┤            └──────► Invoice Service (Python/FastAPI)
       Order Service      │                        │  (sadece STOCK_RESERVED)
   (durumu günceller)     │                        ▼
                          │                 [ topic: invoices ]  INVOICE_CREATED
                          │                        │
                          ▼                        ▼
                   Notification Service (Node/Express) — üç topic'i de dinler
```

**Event enrichment:** `unit_price` ve `customer` bilgisi Order servisinden
başlar, Inventory üzerinden geçer, Invoice servisine ulaşır. Her servis, bir
sonrakinin ihtiyaç duyacağı veriyi event'e ekleyerek taşır.

## Neden bu tasarım?

Bu bir **choreography** (koreografi) örneği: merkezi bir "orkestra şefi" yok.
Her servis kendi işini yapıp bir event yayınlıyor, ilgilenen servisler o event'i
dinliyor. Servisler birbirini doğrudan (HTTP ile) çağırmıyor — sadece Kafka
topic'leri üzerinden gevşek bağlı (loosely coupled) şekilde konuşuyorlar.

**Asenkronluğun püf noktası:** `POST /orders` çağrısı stok kontrolünü
*beklemez*. Sipariş anında `PENDING` döner; onay/iptal saniyeler sonra Kafka
üzerinden arka planda gelir. İstemci bloke olmaz.

## Temel Kafka kavramları (bu projede nerede?)

| Kavram | Anlamı | Projede |
|---|---|---|
| **Topic** | Mesajların yazıldığı adlandırılmış kanal | `orders`, `inventory`, `invoices` |
| **Producer** | Topic'e mesaj yazan | Order, Inventory & Invoice servisleri |
| **Consumer** | Topic'ten mesaj okuyan | Dört servis de |
| **Consumer group** | Aynı grup işi paylaşır, her grup mesajın kopyasını alır | `order-service`, `inventory-service`, `invoice-service`, `notification-service` |
| **Offset** | Bir consumer'ın topic'te nereye kadar okuduğu | `auto_offset_reset="earliest"` ile baştan okuruz |

> Önemli: `orders` topic'ini hem Inventory hem Notification dinliyor ama
> **farklı consumer group**'larda oldukları için ikisi de mesajın kendi
> kopyasını alır. Aynı gruptaki iki consumer olsaydı mesajları paylaşırlardı.

## Çalıştırma

Gereken tek şey Docker + Docker Compose.

```bash
docker compose up --build
```

Servisler ayağa kalkınca:

- Order API dokümanı  → http://localhost:8000/docs
- Invoice API         → http://localhost:8002/invoices
- Kafka UI (görsel)   → http://localhost:8080
- Bildirimler         → http://localhost:3000/notifications

## Denemeler (asıl öğrenme burada)

### 1) Başarılı sipariş — stok yeterli
```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"product_id": "kahve-01", "quantity": 2, "unit_price": 45.0, "customer": "ahmet"}'
```
Dönen cevapta `status: "PENDING"` göreceksin. Bir saniye sonra:
```bash
# order_id'yi yukarıdaki cevaptan al
curl http://localhost:8000/orders/<ORDER_ID>
```
Artık `status: "CONFIRMED"`. Arada Kafka üzerinden şu zincir işledi:
`ORDER_CREATED → STOCK_RESERVED → durum güncellendi + fatura kesildi`.

Faturayı gör (2 × 45 = 90 net, %20 KDV ile toplam 108 TL):
```bash
curl http://localhost:8002/invoices/<ORDER_ID>
```

### 2) Başarısız sipariş — stok yok
```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"product_id": "su-03", "quantity": 1, "unit_price": 15.0, "customer": "ayse"}'
```
`su-03` stoğu 0 olduğu için sonuç `CANCELLED` olacak — **ve fatura kesilmeyecek**
(Invoice servisi sadece `STOCK_RESERVED`'a tepki verir).

### 3) Bildirimleri izle
```bash
curl http://localhost:3000/notifications
```
Python servislerinin yaydığı event'leri Node.js servisinin nasıl okuduğunu gör.

### 4) Kafka UI'da mesajları gözlemle
http://localhost:8080 → Topics → `orders` → Messages. Yayınlanan ham JSON
event'leri burada görebilirsin.

## Kendi başına dene (öğrenmeyi derinleştir)

- **Offset deneyi:** `notification-service` konteynerini durdurup birkaç
  sipariş oluştur, sonra tekrar başlat. `fromBeginning: true` sayesinde kaçırdığı
  mesajları yine de işleyecek. (Kafka mesajları saklar — HTTP'de bu olmazdı!)
- **Consumer group deneyi:** `inventory-service`'i `docker compose up
  --scale inventory-service=2` ile iki kopya çalıştır. Aynı group'ta oldukları
  için siparişleri paylaşırlar — biri birini, öteki diğerini işler.
- **Yeni servis ekle:** `orders` topic'ini dinleyen bir "analytics-service"
  yaz; her siparişi sayıp toplasın. Mevcut servislere hiç dokunmadan sisteme
  yeni davranış eklemenin kolaylığını gör. İşte gevşek bağlılık bu.
- **Yeni ürün:** `inventory-service/main.py` içindeki `stock` sözlüğüne ürün
  ekle ve sipariş ver.

## Dosya yapısı

```
kafka-microservices/
├── docker-compose.yml          # Kafka (KRaft) + Kafka UI + 4 servis
├── order-service/              # FastAPI: producer + consumer + REST API
│   ├── main.py
│   ├── models.py
│   ├── requirements.txt
│   └── Dockerfile
├── inventory-service/          # FastAPI: consumer + producer (REST'siz)
│   ├── main.py
│   ├── requirements.txt
│   └── Dockerfile
├── invoice-service/            # FastAPI: STOCK_RESERVED dinler, fatura keser
│   ├── main.py
│   ├── models.py
│   ├── requirements.txt
│   └── Dockerfile
└── notification-service/       # Express.js: üç topic'i dinleyen consumer
    ├── index.js
    ├── package.json
    └── Dockerfile
```

## Sorun giderme

- **Servisler "connection refused" veriyor:** Kafka'nın hazır olması ~15-20 sn
  sürer. `depends_on: healthcheck` ve Node tarafındaki retry döngüsü bunu
  yönetir; birkaç saniye bekle.
- **Port çakışması:** 8000/8080/3000/9092 doluysa `docker-compose.yml` içinde
  sol taraftaki port numarasını değiştir (örn. `"8001:8000"`).
- **Baştan temiz başlangıç:** `docker compose down -v` (topic verilerini de siler).
```
