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

Pada tahap fondasi saat ini, perintah server hanya memastikan workspace TypeScript dapat dijalankan. HTTP transport dan endpoint Raft akan ditambahkan pada tahap berikutnya. Client saat ini hanya berupa kerangka Vite/React untuk Jason kembangkan.

## Pemeriksaan

```sh
npm test
npm run typecheck
```

`npm test` menjalankan test yang tersedia di workspace; test komponen akan ditambahkan seiring implementasi.

## Konfigurasi cluster

`config/cluster.example.json` berisi contoh empat node lokal dan `node-1` sebagai bootstrap Leader sementara. Jangan gunakan konfigurasi contoh ini begitu saja untuk jaringan demo; alamat Docker/VM perlu disesuaikan.
