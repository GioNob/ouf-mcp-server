# Toolchain Go del server MCP

Il server richiede Go 1.27.5 per correggere GO-2026-6859, GO-2026-7038, GO-2026-7049, GO-2026-7051 e GO-2026-7052 (`net/http`, `encoding/json`).
Il codice del server raggiunge la funzione vulnerabile della libreria standard (rischio R-033).
