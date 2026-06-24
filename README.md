# Backend Engineering Technical Assessment

## 🚀 Cara Menjalankan

### Prerequisites

- **Docker Desktop** (untuk infrastructure)
- **Go 1.22+** (untuk menjalankan service)

### Langkah-langkah

**1. Jalankan infrastructure** (Postgres, Redis, Kafka, Kafka UI):

```bash
make infra-up
```

**2. Jalankan service**:

```bash
make run-all
```

API Server : `http://localhost:8080`
Kafka UI : `http://localhost:8090`

## 🧪 Skenario & Demo

### 🔒 Section 1 — Race Condition

**Masalah:**
Sebuah platform penjualan tiket konser memiliki 1 tiket VIP yang tersisa.
Dua pengguna atau lebih melakukan pembelian pada waktu yang hampir bersamaan.
Proses saat ini:

1. Sistem membaca jumlah tiket yang tersedia.
2. Jika tiket masih tersedia, sistem mengurangi stok sebanyak 1.
3. Sistem menyimpan transaksi pembelian.
   Setelah kedua transaksi selesai diproses, ternyata kedua pengguna berhasil mendapatkan tiket.
   Bagaimana cara untuk membuat hanya 1 transaction yang berhasil dan yang satunya gagal

**Solusi — Redis Distributed Lock :**

1. **Redis Lock (SETNX)** — Hanya 1 user yang bisa proses tiket yang sama di satu waktu
2. **CHECK and UPDATE database** — `UPDATE tickets SET stock = stock - 1 WHERE id = ? AND version = ?` sebagai safety net di level database

![Scenario 1 Diagram](images/scenario-1.png)

**Cara Menjalankan:**

```bash
make demo-sc1
```

**Cara Test ::**
API untuk cek data ticket :
http://localhost:8080/tickets/1

API untuk cek transaksi :
http://localhost:8080/transactions/{transaction_id}/status

### ⚡ Section 2 — High Traffic Processing

**Masalah:**
Sebuah aplikasi menerima lebih dari 10.000 transaksi dalam waktu kurang dari 1 menit.
Bagaimana cara setiap transaction success tersimpan di database tanpa ada satupun yang
gagal.

**Solusi — Semaphore Pattern + Micro Batching + Kafka Buffer:**

1. **Non-blocking API** — Handler langsung return `202 Accepted`, proses dilanjutkan di background jobs worker
2. **Semaphore Pattern (max 100 concurrent)** — Batasi publisher goroutine agar tidak membanjiri Kafka
3. **Kafka sebagai buffer** — 10.000 message publish di Kafka
4. **Batch Consumer** — Kumpulkan message sampai **500 item** atau **100ms timeout**, lalu tulis ke DB sekaligus dalam 1 transaction dengan `SELECT FOR UPDATE`

![Scenario 2 Diagram](images/scenario-2.png)

**Cara Menjalankan:**

```bash
make demo-sc2
```

**Cara Test ::**
Hit API ini secara berulang untuk memantau stok ticket yang akan berkurang (semaphore pattern):
http://localhost:8080/tickets/2

Hit API ini secara berulang untuk memantau aktivitas transaksi :
http://localhost:8080/outbox/stats

### 💼 Section 3 — External API Integration

**Masalah:**
Setiap transaksi yang berhasil harus dikirim ke layanan pihak ketiga dalam hal ini accounting
software.

Sistem mengirim request berikut:

POST /transaction

Namun layanan pihak ketiga mengembalikan bukan success response seperti contoh.
HTTP 500 Internal Server Error.

Apa yang harus dilakukan untuk memastikan semua transaction success terkirim dan diterima
oleh pihak ketiga.

**Solusi — Transaction Outbox Pattern:**

1. **Transaction DB dan Outbox** — Simpan transaksi + simpan di tabel `outbox`
2. **Background Jobs Worker** — Background jobs worker akan melakukan cek tabel outbox dan mengirim ke pihak ketiga
3. **Retry Mekanisme** — Background worker akan melakukan retry dengan interval waktu tertentu, setelah 3 kali gagal akan masuk kedalam DLQ untuk dilakukan pengecekan manual

![Scenario 3 Diagram](images/scenario-3.png)

**Cara Menjalankan:**

```bash
make demo-sc3
```

**Cara Test ::**
Sebelum melakukan demo section 3 pastikan terlebih dahulu proses pada API outbox/stats telah selesai semua (Pending = 0)

Hit API ini Sebelum 15 Detik :
curl -s http://localhost:8080/outbox/stats | python3 -m json.tool

Hit API untuk History Transaction :
curl -s http://localhost:8080/outbox | python3 -m json.tool

### 🛡 Section 4 — Duplicate Request

**Masalah:**
Saat mengirimkan transaction ke pihak ketiga, pihak ketiga akan process di background dan
akan mengirimkan hook berupa data payment yang harus di simpan ke transaction_payment.
Karena masalah jaringan di internal system, pihak ketiga tidak menerima respon sesuai
harapan mereka dan mereka menggunakan sistem retry untuk mengirim data kembali
Karena anomali di sistem pihak ketiga, mereka kemudian mengirim ulang 2 request di waktu
yang sama dan memiliki data yang sama.
Bagaimana menghandle process ini sehingga data tidak duplikat.

**Solusi — 4 Layered Defense:**

1. **Layer 1 - Signature Webhook** — Validasi signature dari webhook
2. **Layer 2 - Redis Seen Cache** — `GET webhook:seen:{event_id}` untuk deteksi sequential duplicate (TTL 24 jam)
3. **Layer 3 - Redis Distributed Lock** — `SETNX lock:webhook:{event_id}` untuk blokir concurrent duplicate
4. **Layer 4 - DB Transaction** — Upsert data ke database

![Scenario 4 Diagram](images/scenario-4.png)

**Cara Menjalankan:**

```bash
make demo-sc4
```

**Cara Test:**
Dalam Response sudah terdapat detailed process yang dilakukan pada tiap request, untuk melakukan check data yang berhasil bisa menjalankan query berikut

```bash
SELECT id, event_id, transaction_id, status FROM transaction_payment ORDER BY id DESC LIMIT 5;
```

atau

```bash
docker exec concert-postgres psql -U postgres -d concert_db -c "SELECT id, event_id, transaction_id, status FROM transaction_payment ORDER BY id DESC LIMIT 5;"
```

Cek webhook_log

```bash
SELECT id, event_id, action FROM webhook_log ORDER BY id DESC LIMIT 5;
```

atau

```bash
docker exec concert-postgres psql -U postgres -d concert_db -c "SELECT id, event_id, action FROM webhook_log ORDER BY id DESC LIMIT 5;"
```

### 🔄 Section 5 — Data Synchronization

**Masalah:**
Tiket sistem harus mengirim update ketersediaan tiket data ke sistem lain.
Update pertama:
Quantity = 5

Update kedua:
Quantity = 2

Karena latency jaringan, update kedua diterima terlebih dahulu, kemudian update pertama.
Akibatnya data pada sistem tujuan menjadi tidak sesuai dengan kondisi sebenarnya yang
seharusnya system tujuan memunculkan quantity 2 tetapi memunculkan 5.
Bagaimana cara mencegah ini terjadi?

**Solusi — Sequence Process (Redis INCR):**

1. **Redis INCR** — Setiap update diberi `seq` (sequence number) yang selalu naik secara otomatis (increment)
2. **Kafka Partition Key** — Semua update tiket yang sama masuk ke partisi yang sama dan diproses secara berurutan (sequential)
3. **Conditional Upsert** — Database hanya update jika `seq` (sequence number) yang datang lebih besar dari yang ada di database

![Scenario 5 Diagram](images/scenario-5.png)

**Cara Menjalankan:**

```bash
make demo-sc5
```

**Cara Test:**
Dalam Response bisa dilihat terkait dengan prosesnya dan sequence request yang terjadi, untuk cek apakah sukses dalam update data sesuai dengan sequence bisa menjalankan query berikut

```bash
SELECT ticket_id, quantity, sequence_number FROM ticket_availability WHERE ticket_id = 3;
```

atau

```bash
docker exec concert-postgres psql -U postgres -d concert_db -c "SELECT ticket_id, quantity, sequence_number FROM ticket_availability WHERE ticket_id = 3;"
```
