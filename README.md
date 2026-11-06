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

Server saat ini menyediakan kontrak HTTP, KVStore, logger, dan penyimpanan state Raft atomik. `npm run server` memuat `data/raft-state.json` (atau `RAFT_STATE_PATH`) dan menampilkan log scaffold; server HTTP serta lifecycle Raft akan disambungkan pada tahap heartbeat berikutnya. File state yang rusak membuat startup gagal—jangan dihapus otomatis. Client masih berupa kerangka Vite/React untuk Jason kembangkan.

## Pemeriksaan

```sh
npm test
npm run typecheck
```

`npm test` menjalankan test yang tersedia di workspace; test komponen akan ditambahkan seiring implementasi.

## Konfigurasi cluster

`config/cluster.example.json` berisi contoh empat node lokal dan `node-1` sebagai bootstrap Leader sementara. Jangan gunakan konfigurasi contoh ini begitu saja untuk jaringan demo; alamat Docker/VM perlu disesuaikan.
