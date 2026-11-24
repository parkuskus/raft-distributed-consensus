# Demo IF3130: Raft dan membership change

Panduan ini mengikuti setup S0–S9 dan demo D-H, D-L, D-E, D-M pada spesifikasi asisten. Jalankan perintah shell dari root repository dalam Bash (Git Bash/WSL dapat dipakai di Windows). Gunakan terminal terpisah untuk log, client Vite, dan kontrol Docker.

## Persiapan dan setup (S0–S8)

1. Perlihatkan `git status` dan `git log -8 --oneline`. Jelaskan pembagian transport HTTP, RaftNode, state machine, persistence, dan konfigurasi joint.
2. Jalankan empat server awal di bridge Docker dan client dari host, di luar keempat container:

```sh
npm ci
docker compose up --build -d node-1 node-2 node-3 node-4
docker compose ps
npm run client
```

Client dibuka di `http://localhost:5173`. Jalankan perintah `npm run client` di terminal tersendiri agar terminal kontrol tetap tersedia. Client memiliki alamat browser `http://127.0.0.1:7001`–`7004`; server memakai alamat internal `node-1:7001`–`node-4:7004`. Daftar voter awal di `config/cluster.example.json` tetap empat node; add/remove dilakukan lewat API setelah cluster berjalan.

3. Tampilkan log dan tentukan Leader aktual; Leader tidak di-hardcode ke node-1:

```sh
docker compose logs -f node-1 node-2 node-3 node-4
```

4. Tunjukkan konfigurasi timing sebelum demo. Default heartbeat 500 ms, RPC timeout 1000 ms, election timeout acak 2000–4000 ms. Penyesuaian memakai environment `RAFT_HEARTBEAT_INTERVAL_MS`, `RAFT_RPC_TIMEOUT_MS`, `RAFT_ELECTION_TIMEOUT_MIN_MS`, `RAFT_ELECTION_TIMEOUT_MAX_MS`. Tampilkan perubahan environment di awal (S6); kode utama tidak perlu diedit.
5. Periksa interface yang benar pada setiap node:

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
docker compose exec -T node-1 ping -n -c 5 -W 2 node-2
```

Pada bridge Docker yang diuji, rute RPC memakai `dev eth0`. Gunakan hasil rute aktual. Perintah spesifikasi pada `lo` memengaruhi loopback, sehingga tidak memberi delay pada RPC yang lewat bridge. Kesesuaian penggantian interface untuk penilaian masih perlu dikonfirmasi melalui QnA asisten; panduan ini mencatat alasan teknisnya, bukan menganggap QnA sudah disetujui.

6. Jika semua rute di atas memakai `eth0`, tentukan interface dan helper berikut pada terminal kontrol yang sama:

```sh
IFACE=eth0
enable_tc() {
  for NODE in "$@"; do
    docker compose exec -T "$NODE" /app/scripts/tc-add.sh "$IFACE" || return 1
    docker compose exec -T "$NODE" tc qdisc show dev "$IFACE" || return 1
  done
}
enable_tc node-1 node-2 node-3 node-4
docker compose exec -T node-1 ping -n -c 10 -W 2 node-2
```

Jika interface berbeda antar-node, pasang/lepas dengan interface masing-masing. Jika pemasangan gagal, berhenti dan bersihkan pemasangan yang sudah berhasil sebelum mencoba ulang. Skrip memakai `add` dan tidak menimpa root qdisc kustom yang sudah ada.

7. **Perlihatkan qdisc dan kenaikan RTT sebelum demo (S5).** Parameter netem: `delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5%`. RTT pergi-pulang melewati dua interface; hasil tidak harus tepat 100 ms. Ping ICMP membuktikan impairment; `ping` aplikasi membuktikan quorum Raft. Jika jaringan menyebabkan perilaku tak terduga, jelaskan sambil memeriksa log dan melakukan retry (S7).

## Heartbeat (D-H1–D-H2)

- Perlihatkan `heartbeat accepted` pada follower dan ACK pada Leader. Tunjukkan role dan term di terminal.
- Pada client, pilih follower dan kirim `ping`. History harus menampilkan `NOT_LEADER`, redirect dari client, lalu `PONG` dari Leader.
- Semua request memakai quorum konfigurasi aktif: empat voter memerlukan tiga ACK. Node mati tetap anggota sampai remove manual.

## Log replication (D-L1–D-L4)

Pilih Leader pada client, lalu kirim satu per satu:

```text
set("1", "A")
append("1", "BC")
set("2", "SI")
append("2", "S")
get("1")
```

Hasil terakhir `"ABC"`. Pilih follower dan jalankan `get("1")`, `get("2")`; hasil setelah redirect `"ABC"` dan `"SIS"`.

Buka dua tab client melalui tab baru, pastikan `clientId` yang ditampilkan berbeda. Siapkan dan kirim hampir bersamaan:

| Tab 1 | Tab 2 |
|---|---|
| `set("ruby-chan", "choco-minto")` | `set("ayumu-chan", "strawberry-flavor")` |
| `append("ruby-chan", "-yori-mo-anata")` | `append("ayumu-chan", "-yori-mo-anata")` |

Pilih dua follower berbeda dan baca kedua key. Hasil: `"choco-minto-yori-mo-anata"` dan `"strawberry-flavor-yori-mo-anata"`. Request data baru dikirim setelah entry committed dan applied; retry menggunakan ID, sequence, serta payload yang sama.

## Leader election dan restart (D-E1–D-E7)

1. Catat Leader aktual, lalu matikan. Contoh berikut perlu diganti dengan Leader dari log:

```sh
OLD_LEADER=node-2
docker compose stop "$OLD_LEADER"
docker compose logs --since 30s node-1 node-2 node-3 node-4
```

2. Tunjukkan election tiga node tersisa, term naik, dan Leader baru. Dengan empat voter, ketiga node yang tersisa diperlukan untuk quorum.
3. Kirim ke Leader baru:

```text
strlen("1")
strlen("2")
del("1")
append("2", "TE")
append("2", "R")
```

Hasil `strlen` adalah `3`, `3`; `del` mengembalikan `"ABC"`; nilai key `2` menjadi `"SISTER"`. `strlen` diterima sebagai alias `strln`.

4. Hidupkan node lama dengan **alamat dan volume state yang sama**, serta contact Leader baru. Ganti `NEW_LEADER` berdasarkan log:

```sh
NEW_LEADER=node-3
CONTACT="{\"id\":\"$NEW_LEADER\",\"host\":\"$NEW_LEADER\",\"port\":$((7000 + ${NEW_LEADER#node-}))}"
export "RAFT_NODE_${OLD_LEADER#node-}_CONTACT_ADDRESS=$CONTACT"
docker compose up -d --no-build --no-deps --force-recreate "$OLD_LEADER"
docker compose logs --since 30s "$OLD_LEADER"
enable_tc "$OLD_LEADER"
```

Environment contact adalah konfigurasi startup; named volume dipertahankan. Tunjukkan `requesting membership`, redirect bila diperlukan, `membership join committed`, serta catch-up dari Leader baru. Container yang dibuat ulang memiliki interface/qdisc baru, sehingga netem dipasang kembali. Jangan gunakan `down -v` atau menghapus file state saat restart ini.

5. Kirim ke Leader:

```text
set("3", "")
append("3", "UwU")
append("4", "Onii-Chan")
append("4", "Daisuki")
```

6. Pilih node yang baru hidup dan kirim `get("2")`, `get("3")`, `get("4")`. History harus memperlihatkan redirect dan hasil `"SISTER"`, `"UwU"`, `"Onii-ChanDaisuki"`.
7. Pilih Leader dan tekan `request_log`. Tunjukkan log, `commitIndex`, dan penanda committed/uncommitted. Read barrier menunggu entry current-term committed dan ACK quorum baru.

## Membership change (D-M1–D-M4)

Untuk memasang netem **sebelum admission**, demo memakai mode manual. Default node cadangan tetap melakukan `/cluster/join` otomatis melalui contact address; `RAFT_NODE_5_JOIN_ON_START=0`/`RAFT_NODE_6_JOIN_ON_START=0` membuatnya menunggu perintah pengguna sebagai learner.

1. Jalankan node-5 sebagai learner; profile tidak mengubah empat voter awal:

```sh
export RAFT_NODE_5_JOIN_ON_START=0
docker compose --profile membership-demo up -d --no-build --no-deps node-5
docker compose exec -T node-5 sh -c '
  PEER_IP=$(getent ahostsv4 node-1 | awk "NR == 1 {print \$1}")
  ip -4 route get "$PEER_IP"
'
enable_tc node-5
docker compose logs --since 30s node-5
```

Pada client, panel **Cluster membership**: ID `node-5`, server host `node-5`, port `7005`, browser URL `http://127.0.0.1:7005`. Klik **Add member**. Tunjukkan catch-up saat masih learner, entry `joint`, lalu `final`; tunggu pesan **Final membership configuration committed**. Learner baru mulai voting setelah catch-up dan menerima joint entry. Quorum joint memakai mayoritas lama **dan** baru; aturan itu bertahan sampai final committed.

2. Pilih node-5 di daftar alamat client dan tekan `request_log`. Tunjukkan `NOT_LEADER`, alamat Leader, lalu hasil log dari Leader setelah redirect. Menambah/menghapus alamat pada panel Nodes hanya mengatur alamat browser; perubahan cluster memakai panel membership.

3. Jalankan node-6, periksa rutenya, dan pasang netem:

```sh
export RAFT_NODE_6_JOIN_ON_START=0
docker compose --profile membership-demo up -d --no-build --no-deps node-6
docker compose exec -T node-6 sh -c '
  PEER_IP=$(getent ahostsv4 node-1 | awk "NR == 1 {print \$1}")
  ip -4 route get "$PEER_IP"
'
enable_tc node-6
```

Siapkan add node-6 dan remove satu follower lama di panel; kirim kedua perubahan sambil menjalankan kedua perintah data di tab lain tanpa menunggu catch-up selesai. Untuk memastikan tiga pekerjaan dimulai bersamaan, gunakan helper TypeScript berikut dari host. Ganti URL dengan Leader aktual dan pilih member yang akan dihapus; contoh memakai node-4:

```sh
npm exec -- tsx scripts/demo-membership.ts http://127.0.0.1:7003 node-4 node-4 7004 node-6 node-6 7006
```

Helper memulai remove/add dan request data bersamaan. Server mengantre perubahan konfigurasi; job data mengirim `set("crocodilo","bombardino")`, lalu `set("tung-tung-tung","sahur")` dengan satu clientId dan sequence berurutan. Timeout/`NO_QUORUM` di-retry dengan payload yang sama sebelum sequence berikutnya dikirim. Output memuat request ID dan hop redirect. Untuk port host kustom, berikan address book JSON melalui `RAFT_DEMO_NODES`.

4. Tambahkan alamat browser node-6 pada panel Nodes jika belum ada (helper tidak mengubah address book browser). Pilih node-6 dan tekan `request_log`; tampilkan redirect lalu log Leader. Baca kedua key data untuk memastikan nilainya benar. Tunjukkan urutan `joint → final → joint → final` untuk dua perubahan yang diantrekan, dan bahwa node yang dihapus tidak lagi dihitung sebagai voter.

## Kasus tambahan untuk dijelaskan

- Remove Leader: final config harus committed sebelum Leader turun menjadi learner/non-voter; voter tersisa memilih Leader baru. Node yang dihapus menolak campaign/vote dan tidak mengganggu cluster dengan RequestVote term lebih tinggi.
- Tanpa quorum, `execute`, `ping`, dan `request_log` tidak boleh sukses. Selama joint, ACK dari hanya satu sisi tidak cukup.
- Jika disk state hilang, hidupkan dengan contact/learner mode. Join terhadap identitas voter yang masih aktif ditolak `STATE_REQUIRED`, dan node itu tidak ACK sebelum admission. Operator harus remove identitas lama melalui quorum, kemudian add ulang sebagai learner. Jika quorum sudah hilang, jangan memaksakan reset daftar voter.
- Add/remove yang timeout mungkin selesai belakangan. Retry operasi dan alamat yang sama; konfigurasi tidak dibatalkan hanya karena client timeout.
- `REQUEST_CONFLICT` berarti clientId/seq yang sama dipakai untuk command/args berbeda. Retry identik memulihkan hasil lama tanpa mengulang mutasi, termasuk setelah restart.

## Windows tanpa `tc`: clumsy (S4)

Jika demo memakai server native di Windows dan `tc` tidak dapat digunakan, atur alamat server menjadi `127.0.0.1` dengan port berbeda dan jalankan clumsy 0.3: filter `outbound and loopback`, preset `localhost ipv4 all`, Lag 100 ms, Drop 5%, Duplicate count 2 chance 2%, Out of order 8% (inbound dan outbound). Tunjukkan delay antarnode sebelum demo. Konfigurasi ini untuk loopback native, bukan asumsi bahwa filter loopback memengaruhi jaringan internal Docker.

## Penutup dan cleanup (S9)

Lepas qdisc dari setiap container yang masih berjalan dan memakai netem pada interface yang dipilih:

```sh
for NODE in $(docker compose --profile membership-demo ps --status running --services); do
  docker compose exec -T "$NODE" tc qdisc show dev "$IFACE"
  docker compose exec -T "$NODE" /app/scripts/tc-del.sh "$IFACE"
done
docker compose exec -T node-1 ping -n -c 5 -W 2 node-2
```

Sesuaikan target ping jika salah satu node sudah dihentikan. Pada Windows/clumsy, hentikan impairment. `docker compose --profile membership-demo down` boleh dipakai untuk menghentikan lingkungan sambil mempertahankan state; hindari `-v` jika state masih diperlukan.

Sebelum pengumpulan, jalankan `npm test`, `npm run typecheck`, build client, dan latihan seluruh alur ini. Demo dinilai individu: semua anggota perlu memahami seluruh sistem. Pengumpulan melalui release GitLab private sebelum **26 November 2026, 23.30 WIB**; pembuatan release/push dilakukan terpisah dari panduan implementasi ini.
