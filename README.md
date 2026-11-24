# IF3130 — Tugas Besar Raft

Server Raft menggunakan TypeScript/Node.js 20+, HTTP + JSON, dan npm workspaces. Tersedia empat voter awal, heartbeat, election, replikasi log, read barrier, membership change melalui joint consensus, state persisten, dan client React dengan redirect serta panel add/remove. [Panduan demo lengkap](docs/demo.md) mencakup seluruh urutan spesifikasi asisten.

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

Semua node mulai sebagai Follower. Follower yang tidak menerima heartbeat selama election timeout acak menjadi Candidate, menaikkan term, memilih dirinya sendiri, lalu meminta vote ke node lain; Candidate yang mendapat `floor(n/2) + 1` vote menjadi Leader dan langsung mengirim heartbeat. Host dapat mengakses port loopback `7001`–`7004`; komunikasi antarnode menggunakan DNS service Compose (`node-1`–`node-4`) dari `config/cluster.example.json`.

Contoh PowerShell untuk memanggil `ping` dari host:

```powershell
$body = @{ command = "ping"; args = @(); clientId = "demo"; seq = 1 } | ConvertTo-Json -Compress
Invoke-RestMethod -Uri http://127.0.0.1:7001/client/execute -Method Post -ContentType "application/json" -Body $body
Invoke-RestMethod -Uri http://127.0.0.1:7002/client/execute -Method Post -ContentType "application/json" -Body $body
```

Leader memberi `PONG` setelah quorum ACK; node lain memberi `NOT_LEADER` dengan alamat Leader yang diketahui (`leader: null` jika Leader belum diketahui, misalnya saat election berlangsung). Node tidak pernah meneruskan request client; redirect dilakukan oleh client.

### Leader election

Lihat Leader saat ini dan proses election di log terminal:

```sh
docker compose logs -f node-1 node-2 node-3 node-4
docker compose stop node-1      # matikan Leader (ganti dengan Leader saat ini)
docker compose start node-1     # nyalakan lagi dengan alamat dan state yang sama
```

Tiga node sisa akan memilih Leader baru dengan term lebih tinggi. Node yang dinyalakan lagi memuat `currentTerm`/`votedFor` dari disk dan kembali sebagai Follower Leader baru.

Respons RequestVote dengan term lebih tinggi selalu disimpan dan membuat node turun menjadi Follower, termasuk jika respons datang setelah node memenangkan election atau sudah turun. Grant hanya dihitung untuk term election yang masih aktif; respons dari term lama tidak menambah vote.

Timing dapat diubah tanpa mengedit kode. Default sesuai keputusan tim adalah heartbeat `500` ms, RPC timeout `1000` ms, dan election timeout acak `2000`–`4000` ms. Set variabel berikut sebagai positive integer sebelum menjalankan Compose; Compose meneruskannya ke semua node. Nilai yang sama dapat diatur di environment saat menjalankan server langsung.

| Variabel | Default | Keterangan |
|---|---|---|
| `RAFT_HEARTBEAT_INTERVAL_MS` | `500` | Interval heartbeat Leader |
| `RAFT_RPC_TIMEOUT_MS` | `1000` | Timeout RPC antarnode |
| `RAFT_ELECTION_TIMEOUT_MIN_MS` | `2000` | Batas bawah election timeout acak (harus > heartbeat) |
| `RAFT_ELECTION_TIMEOUT_MAX_MS` | `4000` | Batas atas election timeout acak |

```powershell
$env:RAFT_HEARTBEAT_INTERVAL_MS = "750"
$env:RAFT_RPC_TIMEOUT_MS = "1500"
$env:RAFT_ELECTION_TIMEOUT_MIN_MS = "3000"
$env:RAFT_ELECTION_TIMEOUT_MAX_MS = "6000"
docker compose up --build -d
```

## Client web

Client React dijalankan dari host, di luar container node:

```sh
npm install
npm run client     # buka http://localhost:5173
```

- Panel **Nodes** berisi alamat node sebagaimana terlihat dari browser (default `http://127.0.0.1:7001`–`7004`). Tambahkan node cadangan di sini saat demo membership. Pilih radio untuk menentukan node tujuan.
- Perintah dapat dikirim lewat form (command, key, value — value boleh kosong) atau baris perintah dengan bentuk `set 1 A` maupun `set("1", "A")`. `strlen` diterima sebagai alias `strln`; `request_log()` juga dapat diketik.
- Jika node menjawab `NOT_LEADER`, client mengirim ulang ke Leader yang dilaporkan. Alamat Leader dicocokkan berdasarkan `id` ke daftar Nodes, karena host di dalam Docker (`node-2`) tidak dapat di-resolve dari browser. Jika node tujuan tidak bisa dihubungi atau Leader belum diketahui, client mencoba node lain di daftar. Setiap hop terlihat di History.
- Tiap tab memiliki `clientId` sendiri (disimpan di `sessionStorage`) dan nomor `seq`. Hanya satu request aktif per tab; session memeriksa hasil definitif sebelum menaikkan `seq`. Jika hasil belum diketahui (timeout atau `NO_QUORUM`), request tetap tersimpan termasuk setelah reload, dan perintah `execute` berikutnya diblokir sampai hasilnya definitif. Pilih node yang dapat dihubungi lalu gunakan **Retry**, yang mengirim ulang pasangan `clientId`/`seq` dan payload yang sama serta mengikuti redirect Leader. Buka dua tab untuk mengirim request dari dua client hampir bersamaan.

## Uji quorum dan persistence

Temukan Leader saat ini di log. Pilih **dua follower**, lalu ganti nama container pada contoh berikut sesuai hasil pemeriksaan; contoh ini menganggap Leader bukan node-3/node-4:

```sh
docker network disconnect raft-demo-network raft-node-3
docker network disconnect raft-demo-network raft-node-4
```

Panggil `ping` ke port **Leader yang tadi ditemukan**. Dengan hanya dua dari empat voter terhubung, hasilnya harus gagal (`NO_QUORUM` atau `NOT_LEADER` jika node sudah turun), bukan `PONG`. Pulihkan koneksi DNS service sebelum melanjutkan:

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

Compose memberi setiap container `NET_ADMIN`; image memasang `iproute2` dan `iputils-ping`. Script mensyaratkan interface secara eksplisit dan memasang konfigurasi netem `delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5%`.

Periksa rute aktual antar-container pada **keempat node**. `dev` pada keluaran `ip route get` menunjukkan interface yang membawa RPC Raft. Ini berbeda dari `lo` jika RPC melewati bridge Docker:

```sh
for NODE in node-1 node-2 node-3 node-4; do
  echo "$NODE"
  docker compose exec -T "$NODE" sh -c '
    PEER=node-1
    [ "$RAFT_NODE_ID" != node-1 ] || PEER=node-2
    PEER_IP=$(getent ahostsv4 "$PEER" | awk "NR == 1 {print \$1}")
    ip -4 route get "$PEER_IP"
  '
done
```

Ukur koneksi sebelum memasang netem:

```sh
docker compose exec -T node-1 ping -n -c 10 -W 2 node-2
```

Pasang netem di semua node. Contoh berikut menggunakan `eth0` **hanya jika hasil rute keempat node menunjukkan `dev eth0`**; gunakan interface masing-masing jika hasilnya berbeda. `tc-add.sh` memakai `add`, sehingga gagal jika sudah ada root qdisc kustom (misalnya netem dari pemasangan sebelumnya) dan tidak menimpa konfigurasi itu. Jika salah satu pemasangan gagal, bersihkan pemasangan yang berhasil sebelum mencoba lagi.

```sh
IFACE=eth0
for NODE in node-1 node-2 node-3 node-4; do
  docker compose exec -T "$NODE" /app/scripts/tc-add.sh "$IFACE" || break
done
for NODE in node-1 node-2 node-3 node-4; do
  docker compose exec -T "$NODE" tc qdisc show dev "$IFACE"
done
docker compose exec -T node-1 ping -n -c 10 -W 2 node-2
docker compose logs --since 30s node-1 node-2 node-3 node-4
```

Tunjukkan perubahan RTT dan qdisc `netem` sebelum demo, lalu kirim `ping` aplikasi dari client host ke Leader (harus `PONG`) dan ke follower (harus `NOT_LEADER`, lalu redirect dari client). Ping ICMP membuktikan delay jaringan; `ping` aplikasi membuktikan quorum. Loss/duplicate dari netem boleh tampak pada keluaran ICMP. RTT mencakup perjalanan pergi-pulang melalui kedua interface, sehingga tidak harus tepat 100 ms.

Lepas netem dari **setiap interface yang berhasil dipasang** saat selesai atau jika pemeriksaan gagal. Skrip menghapus root qdisc pada interface yang diberikan, jadi gunakan hanya pada netem yang tadi dipasang:

```sh
for NODE in node-1 node-2 node-3 node-4; do
  docker compose exec -T "$NODE" /app/scripts/tc-del.sh "$IFACE"
done
docker compose exec -T node-1 ping -n -c 10 -W 2 node-2
```

Kesesuaian penggunaan interface bridge sebagai pengganti `lo` pada instruksi demo masih perlu dikonfirmasi melalui QnA asisten. Pemeriksaan rute di atas memverifikasi jalur jaringan secara teknis, bukan jawaban QnA.

## Node cadangan

Dua server cadangan tersedia opt-in. Keduanya mulai sebagai learner, memakai alamat server sendiri dan contact node-1, lalu mengikuti redirect dan `/cluster/join` secara otomatis. Daftar voter awal tetap empat node:

```sh
docker compose --profile membership-demo up --build -d node-5
# Jalankan node-6 terpisah saat dibutuhkan.
```

Untuk memasang netem sebelum admission, set `RAFT_NODE_5_JOIN_ON_START=0` atau `RAFT_NODE_6_JOIN_ON_START=0` sebelum menjalankan service itu. Server tetap learner dan menunggu **Add member** dari client. Mode default `1` menjalankan join otomatis. Pada server langsung, variabel yang sama bernama `RAFT_JOIN_ON_START`.

Panel **Cluster membership** memakai ID, host, dan port yang diiklankan server (Docker: `node-5`, host `node-5`, port `7005`). Browser URL opsional adalah `http://127.0.0.1:7005`; alamat itu dimasukkan ke address book setelah final committed. Add/remove dapat berjalan bersamaan dengan request data; server menserialisasi perubahan konfigurasi. Retry memakai operasi/alamat yang sama dan baru dianggap sukses pada fase final. Panel Nodes mengatur address book browser.

Transisi konfigurasi: catch-up learner → joint(old,new) → final(new). Voter baru mengaktifkan voting saat menerima joint entry setelah admission dan catch-up; ACK sebelum menerima joint entry tidak memenuhi quorum baru. Election, commit, ping, dan read barrier memakai mayoritas old **dan** new sampai final committed. Node mati tetap voter, perubahan yang timeout dapat diselesaikan belakangan, dan Leader baru melanjutkan transisi dari log. Leader yang dihapus turun menjadi non-voter sesudah final committed; node yang dihapus tidak dapat campaign/vote.

Endpoint `POST /cluster/join`, `/cluster/add`, `/cluster/remove` menerima `{"address":{"id":"node-5","host":"node-5","port":7005}}`. Follower menjawab `NOT_LEADER`; redirect dilakukan client. Respons sukses `{ "ok": true, "result": { "phase": "final" } }` baru diberikan setelah konfigurasi final committed. `NO_QUORUM` berarti hasil belum pasti; `CATCHUP_TIMEOUT`/`LEARNER_UNAVAILABLE` dapat di-retry setelah node siap. `ADDRESS_CONFLICT`/`IDENTITY_MISMATCH` menolak ID atau endpoint yang tidak cocok, dan `LAST_VOTER` mencegah cluster kosong.

`/raft/admit-learner` adalah RPC internal untuk menyimpan bootstrap voters serta term/indeks admission sebelum replikasi. Retry admission lama tidak mengubah status voter atau memundurkan indeks admission; promosi memerlukan joint entry dari admission yang sesuai pada prefix log yang sudah dikonfirmasi melalui replikasi. Learner belum admitted menolak ACK; entry konfigurasi historis tidak dapat mempromosikannya. Node dengan state hilang yang mencoba memakai ID voter aktif ditolak `STATE_REQUIRED`: remove ID lama melalui quorum lalu add ulang sebagai learner. Jangan menghapus volume dan menghidupkan ulang voter lama sebagai bootstrap baru.

Untuk D-M3 dengan port host default dan node-6 yang sudah berjalan sebagai learner, helper ini memulai remove/add serta kedua perintah `set` secara bersamaan:

```sh
npm exec -- tsx scripts/demo-membership.ts http://127.0.0.1:7001 node-4 node-4 7004 node-6 node-6 7006
```

Ganti URL dengan Leader aktual dan pilih member yang akan dihapus. Helper mengikuti redirect dan mempertahankan ID/sequence/payload pada retry; `RAFT_DEMO_NODES` menerima address book JSON bila port host berbeda. Lihat [panduan D-M3](docs/demo.md).

## Development lokal

Konfigurasi contoh ditujukan untuk jaringan Compose. Untuk menjalankan beberapa server langsung di host, salin `config/cluster.example.json` dan ubah host semua node menjadi `127.0.0.1` (port tetap berbeda), lalu jalankan tiap node dengan `RAFT_CLUSTER_CONFIG` dan `RAFT_NODE_ID` yang sesuai. State default berada di `data/<node-id>/raft-state.json`; `RAFT_STATE_PATH` dapat menggantinya.

```powershell
npm install
$env:RAFT_CLUSTER_CONFIG = "../config/cluster.local.json"
$env:RAFT_NODE_ID = "node-1"
npm run server
```

Alternatif CLI: `npm run server -- <ip> <port> [contactIp contactPort]`. Untuk node baru, berikan contact agar server mulai sebagai learner dan mendaftarkan diri; `RAFT_NODE_ID` menetapkan ID stabil. Mode environment menerima `RAFT_NODE_HOST`, `RAFT_NODE_PORT`, serta `RAFT_CONTACT_ADDRESS` berupa JSON `{"id":"node-1","host":"127.0.0.1","port":7001}`. Contact hanya tujuan awal: jika bukan Leader, proses join mengikuti redirect. Saat restart, gunakan address dan file state yang sama; konfigurasi membership dipulihkan dari state, bukan di-reset ke fixed list.

## Pemeriksaan

```sh
npm test
npm run typecheck
npm run build --workspace @raft/client
docker compose config
docker compose --profile membership-demo config
npm run test:tc
```

`npm test` juga menjalankan self-test `tc` sebelum test workspace. Self-test memakai `tc` tiruan: memeriksa executable bit, argumen, parameter netem, dan propagasi error tanpa mengubah jaringan host. Pemeriksaan netem aktual tetap dilakukan di container sesuai langkah di atas. Test server membatasi empat file paralel agar persistence `fsync` tidak membuat fixture RPC lokal timeout hanya karena beban test runner; timing produksi tetap memakai konfigurasi di atas.

Verifikasi fondasi pada 10 November 2026: 105 test workspace dan self-test `tc` lulus, typecheck serta kedua konfigurasi Compose valid. Empat container diuji pada bridge terpisah; rute RPC seluruhnya melalui `eth0`. RTT ICMP rata-rata berubah dari 0,197 ms menjadi 210,223 ms dengan netem sesuai spek, lalu kembali ke 0,139 ms setelah netem dilepas. Heartbeat, `PONG` dengan quorum, redirect follower, penolakan `PONG` saat hanya dua dari empat voter tersedia, dan pemulihan setelah restart berhasil. Angka RTT bergantung lingkungan; ini hasil pengujian teknis, bukan konfirmasi QnA.

Verifikasi replikasi pada 10 November 2026: 129 test workspace, self-test `tc`, typecheck, dan build produksi client lulus. Uji Docker empat node dengan netem sesuai spek (RTT rata-rata 216,496 ms) meluluskan D-L1–D-L4, termasuk dua client bersamaan dan redirect dari follower berbeda. Prefix log committed sama di keempat node; retry tidak menggandakan mutasi dan payload konflik ditolak. `request_log` menolak saat hanya dua voter tersedia, lalu kembali berhasil setelah node dipulihkan. Test HTTP juga mencakup timeout respons committed, failover, restart dengan state persisten, dan pemulihan hasil retry.

Verifikasi membership pada 10 November 2026: 161 test workspace (141 server, 20 client) dan self-test `tc` lulus. Seluruh D-H1–D-H2, D-L1–D-L4, D-E1–D-E7, dan D-M1–D-M4 berhasil pada cluster Docker terisolasi dengan empat voter awal serta node-5/node-6 yang ditambahkan bertahap. Netem dipasang pada seluruh node yang berpartisipasi; RTT sampel rata-rata 244,900 ms pada audit terakhir. Restart Leader lama memakai volume/alamat yang sama dan join melalui contact Leader baru berhasil. Helper TypeScript menjalankan remove/add bersamaan dengan dua `set`, seluruh final configuration committed, dan prefix log committed sama di voter aktif. Remove Leader tambahan juga berhasil, diikuti election dan pembacaan nilai yang tetap konsisten. Test otomatis mencakup learner admission, joint quorum kedua sisi, recovery transisi, node mati yang tetap voter, dan penolakan join dengan state hilang. Audit retry mencakup admission duplikat setelah promosi/restart/readmission, kompatibilitas state tanpa admission term, admission term baru dengan indeks lebih rendah, dan suffix joint lama yang belum committed. Test HTTP membuktikan quorum dari hanya sisi lama maupun hanya sisi baru menolak operasi selama joint. RPC admission duplikat juga diuji langsung pada voter Docker dan tidak menurunkannya kembali menjadi learner.

## Status

Sudah jalan:

- Heartbeat AppendEntries kosong dari Leader dan quorum `ping`.
- Leader election: election timeout acak, RequestVote paralel, satu vote per term yang di-persist sebelum membalas, penolakan candidate dengan log yang kalah baru (`lastLogTerm`, lalu `lastLogIndex`), step down saat melihat term lebih tinggi, dan split vote ditangani timeout acak. Hanya voter pada konfigurasi yang ikut election.
- `execute` dan `request-log` pada node bukan Leader dijawab `NOT_LEADER` + alamat Leader.
- Client React dengan redirect sisi client, retry dengan `clientId`/`seq` yang sama, dan tampilan `request_log`.
- Log replication: `execute` di Leader menambah entry ke log, mereplikasi lewat AppendEntries dengan `nextIndex`/`matchIndex` per follower, lalu menjawab client setelah entry di-commit oleh mayoritas `floor(n/2) + 1` dan diterapkan ke KVStore. `get` dan `strln` juga lewat log; `strlen` diterima sebagai alias.
- Follower memeriksa `prevLogIndex`/`prevLogTerm`, membuang suffix yang konflik, dan saat menolak mengirim petunjuk `matchIndex` supaya Leader melompati satu term sekaligus. Satu loop replikasi per follower: entry yang masuk selama RPC berjalan dikirim sebagai satu batch (D-L3).
- Entry `noop` saat Leader baru terpilih, supaya entry dari term lama ikut ter-commit.
- Deduplikasi `clientId` + `seq` di state machine: retry dengan command dan args identik mengembalikan hasil pertama tanpa eksekusi ulang. Command/args berbeda untuk pasangan yang sama ditolak dengan `REQUEST_CONFLICT`; sequence yang lebih lama ditolak dengan `STALE_REQUEST`. Replay log committed memulihkan identitas payload serta hasil terakhir tiap client setelah restart.
- Jika commit tidak tercapai dalam `RAFT_ELECTION_TIMEOUT_MIN_MS`, Leader menjawab `NO_QUORUM` (client retry dengan seq sama). Leader yang turun menjawab request yang menunggu dengan `NOT_LEADER`.
- `request-log` memakai read barrier sesuai [Raft §8](https://raft.github.io/raft.pdf): tunggu entry current-term committed/applied, kirim heartbeat kosong baru ke voter, lalu tunggu indeks commit yang diamankan sudah applied. ACK term lama atau penolakan log tidak dihitung. Kehilangan quorum menghasilkan `NO_QUORUM`; perubahan role/term selama barrier menghasilkan `NOT_LEADER`. Respons `{ log, commitIndex }` adalah salinan log Leader; client menandai entry committed/uncommitted berdasarkan indeksnya. Beberapa pembacaan boleh menunggu noop yang sama tanpa saling menimpa waiter.
- Node yang restart dengan state persisten membangun ulang KVStore dan session deduplikasi dari log committed, lalu mengejar entry yang tertinggal dari Leader. Test integrasi mencakup request uncommitted yang mendapat `NO_QUORUM` sebelum restart, serta respons committed yang hilang karena timeout sebelum failover dan restart. Retry identik mempertahankan hasil pertama tanpa menerapkan mutasi dua kali; payload konflik tetap ditolak sesudah pemulihan.

Membership tersedia:

- Join/add/remove melalui Leader, learner admission dan catch-up, joint quorum, antrean perubahan, recovery setelah restart/failover, serta penghentian voting pada node yang dihapus.
- Panel membership React dengan redirect, operasi paralel terhadap request data, retry payload yang sama, dan pesan sukses setelah final committed.

Konfirmasi eksternal:
- Konfirmasi interface `tc` di Docker melalui QnA masih pending. Pastikan Docker daemon aktif untuk menjalankan smoke test container.
