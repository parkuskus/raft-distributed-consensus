# IF3130 — Tugas Besar Raft

Implementasi protokol konsensus Raft sederhana dengan server TypeScript/Node.js dan client React + TypeScript.

## Prasyarat

- Node.js 20 atau lebih baru
- npm yang disertakan dengan Node.js

## Instalasi

```sh
npm install
```

Salin `config/cluster.example.json` ke `config/cluster.json`, lalu sesuaikan alamat dan port empat node awal.

## Menjalankan

```sh
npm run server
npm run client
```

Server menyediakan kontrak HTTP, KVStore, logger, penyimpanan state Raft atomik, bootstrap Leader, heartbeat, dan quorum `ping`. Secara default `npm run server` menjalankan `node-1` memakai `config/cluster.example.json`; jalankan proses di terminal terpisah untuk `node-2`, `node-3`, dan `node-4` dengan `RAFT_NODE_ID` (contoh PowerShell: `$env:RAFT_NODE_ID="node-2"; npm run server`). `RAFT_CLUSTER_CONFIG` memilih file cluster lain, sedangkan state disimpan per node di `data/<node-id>/raft-state.json` atau di jalur `RAFT_STATE_PATH`. File state yang rusak membuat startup gagal—jangan dihapus otomatis. API server: `POST /raft/append-entries`, `POST /raft/request-vote`, `POST /client/execute`, dan `GET /client/request-log`; hanya AppendEntries heartbeat dan `ping` yang aktif, sementara election, replikasi command, request-log, membership, dan client React tetap tahap berikutnya.

## Pemeriksaan

```sh
npm test
npm run typecheck
```

`npm test` menjalankan test yang tersedia di workspace; test komponen akan ditambahkan seiring implementasi.

## Konfigurasi cluster

`config/cluster.example.json` berisi contoh empat node lokal dan `node-1` sebagai bootstrap Leader sementara. Jangan gunakan konfigurasi contoh ini begitu saja untuk jaringan demo; alamat Docker/VM perlu disesuaikan.
