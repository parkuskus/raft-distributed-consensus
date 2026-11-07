# IF3130 — Tugas Besar Raft

Server Raft menggunakan TypeScript/Node.js 20+, HTTP + JSON, dan npm workspaces. Tahap ini menyediakan empat node awal, bootstrap Leader sementara, heartbeat, quorum `ping`, penyimpanan state lokal, serta konfigurasi demo Docker Compose.

## Prasyarat

- Docker Engine/Desktop dengan Docker Compose v2
- Node.js 20+ dan npm untuk menjalankan test/typecheck dari host
- Bash untuk menjalankan self-test script `tc` dari host (atau jalankan dari container Linux)

## Jalankan demo empat node

```sh
docker compose up --build -d
docker compose ps
docker compose logs -f node-1 node-2 node-3 node-4
```

Node pertama adalah bootstrap Leader sementara. Host dapat mengakses port loopback `7001`–`7004`; komunikasi antarnode menggunakan DNS service Compose (`node-1`–`node-4`) dari `config/cluster.example.json`.

Contoh PowerShell untuk memanggil `ping` dari host:

```powershell
$body = @{ command = "ping"; args = @(); clientId = "demo"; seq = 1 } | ConvertTo-Json -Compress
Invoke-RestMethod -Uri http://127.0.0.1:7001/client/execute -Method Post -ContentType "application/json" -Body $body
Invoke-RestMethod -Uri http://127.0.0.1:7002/client/execute -Method Post -ContentType "application/json" -Body $body
```

Node 1 harus memberi `PONG` setelah quorum ACK; node 2 memberi `NOT_LEADER` dengan alamat Leader yang diketahui. Belum ada election atau pengalihan otomatis request client.

Timing dapat diubah tanpa mengedit kode. Default sesuai keputusan tim adalah heartbeat `500` ms dan RPC timeout `1000` ms. Set `RAFT_HEARTBEAT_INTERVAL_MS` dan/atau `RAFT_RPC_TIMEOUT_MS` sebagai positive integer sebelum menjalankan Compose; Compose meneruskannya ke semua node. Nilai yang sama dapat diatur di environment saat menjalankan server langsung.

```powershell
$env:RAFT_HEARTBEAT_INTERVAL_MS = "750"
$env:RAFT_RPC_TIMEOUT_MS = "1500"
docker compose up --build -d
```

## Uji quorum dan persistence

Untuk memisahkan dua follower dari jaringan Raft sehingga Leader tidak lagi memiliki quorum empat node:

```sh
docker network disconnect raft-demo-network raft-node-3
docker network disconnect raft-demo-network raft-node-4
```

Panggil `ping` ke `http://127.0.0.1:7001/client/execute`; hasilnya harus gagal (`NO_QUORUM`), bukan `PONG`. Pulihkan koneksi DNS service sebelum melanjutkan:

```sh
docker network connect --alias node-3 raft-demo-network raft-node-3
docker network connect --alias node-4 raft-demo-network raft-node-4
```

Restart follower tanpa menghapus named volume state-nya:

```sh
docker compose exec node-2 cat /app/data/node-2/raft-state.json
docker compose restart node-2
docker compose logs --since 1m node-1 node-2
```

State node disimpan di named volume terpisah per node. Jangan gunakan `docker compose down -v` jika state ingin dipertahankan.

## Network impairment (`tc`)

Compose memberi setiap container `NET_ADMIN`; image memasang `iproute2`. Script mensyaratkan interface secara eksplisit dan memasang konfigurasi netem `delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5%`:

```sh
docker compose exec node-1 ip -br link
IFACE=SET_AFTER_QNA
docker compose exec node-1 /app/scripts/tc-add.sh "$IFACE"
docker compose exec node-1 /app/scripts/tc-del.sh "$IFACE"
```

**Konfirmasi QnA interface Docker yang benar sebelum menjalankan impairment.** Jangan mengasumsikan `eth0`; konfigurasi yang keliru dapat memutus konektivitas demo. Selalu jalankan `tc-del.sh` pada interface yang sama untuk membersihkan qdisc.

## Node cadangan

Dua container cadangan tersedia opt-in untuk demo membership berikutnya. Saat ini keduanya idle dan **bukan voter** karena konfigurasi membership belum diimplementasikan:

```sh
docker compose --profile membership-demo up --build -d
```

## Development lokal

Konfigurasi contoh ditujukan untuk jaringan Compose. Untuk menjalankan beberapa server langsung di host, salin `config/cluster.example.json` dan ubah host semua node menjadi `127.0.0.1` (port tetap berbeda), lalu jalankan tiap node dengan `RAFT_CLUSTER_CONFIG` dan `RAFT_NODE_ID` yang sesuai. State default berada di `data/<node-id>/raft-state.json`; `RAFT_STATE_PATH` dapat menggantinya.

```powershell
npm install
$env:RAFT_CLUSTER_CONFIG = "../config/cluster.local.json"
$env:RAFT_NODE_ID = "node-1"
npm run server
```

## Pemeriksaan

```sh
npm test
npm run typecheck
docker compose config
docker compose --profile membership-demo config
bash scripts/test-tc-controls.sh
```

Saat ini hanya heartbeat AppendEntries dan `ping` yang aktif. Request vote, replikasi command, request-log, membership, dan client React tetap menjadi pekerjaan lanjutan. Pastikan Docker daemon aktif untuk menjalankan smoke test container; konfirmasi interface `tc` melalui QnA masih pending.
