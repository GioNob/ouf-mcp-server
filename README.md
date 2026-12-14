**Journal interno MCP:** [capture atomico di esiti incerti e attenzione di sicurezza](docs/OPERATIONAL_AUDIT_CAPTURE.md), nel journal PET esistente. È una fondazione privata: pubblicazione completa, consultazione autorizzata della storia MCP e conferma client restano gate separati.

**Punti di ripresa persistenti:** fondazione vettore e composizione qualificati (PR59/60); [accesso HTTP e tool MCP tipizzato](docs/OPERATIONAL_PUBLICATION_HTTP.md) implementato. Prove e gate correnti nel ledger di adozione. Copertura storica GATEWAY/INGESTION; ricevute client, checkpoint di consultazione e altre storie owner restano aperti.

> **Policy di piattaforma vigente:** [Resilienza, quarantena, incidenti e alert — v3](https://github.com/GioNob/ouf-deploy/blob/main/docs/OUF_RESILIENCE_POLICY.md). Obbligatoria per sviluppo e revisione; [adozione e prove](https://github.com/GioNob/ouf-deploy/blob/main/docs/OUF_RESILIENCE_ADOPTION.md).


**Resilience v3 — prima tranche integrata:** priorità incidenti e catch-up qualificati per i perimetri MCP/Ingestion/Gateway; [prove e limiti](https://github.com/GioNob/ouf-deploy/blob/main/docs/OUF_RESILIENCE_ADOPTION.md), [piano operativo](https://github.com/GioNob/ouf-deploy/blob/main/docs/OUF_OPERATIONAL_RESILIENCE_PLAN.md). Checkpoint di consultazione, correlazione dipendenze e alert reali restano aperti.

**Seconda tranche integrata e qualificata:** autorizzazione owner e proiezioni incomplete MCP; osservazione persistente delle modifiche Ingestion. [Prove e limiti](evidence/operational-read-catchup-qualified-20261011.json), [design cursor/consultazione — OPEN](https://github.com/GioNob/ouf-deploy/blob/main/docs/OUF_OPERATIONAL_CURSOR_DESIGN.md).

**Consultazione operativa:** [cursor e autorizzazione HTTP](docs/OPERATIONAL_CURSOR_HTTP.md), [budget control persistente](docs/OPERATIONAL_CONTROL_BUDGET.md), [delega aggregate](docs/OPERATIONAL_AGGREGATE_DELEGATION.md). Il checkpoint di consultazione e il rollout Gateway/target restano separati; leggere una pagina non la marca come vista.

# OUF MCP Server

Il client segue il blocco `next` di `ouf.next-step.v1`. Per un nuovo comando, MCP genera una UUIDv4 in `next.arguments.commandKey`. Il client conserva tutti gli argomenti del passo e riusa la stessa chiave a ogni retry. Con la chiave di fingerprint di installazione condivisa, anche una rilettura della stessa osservazione riproduce la chiave del comando. Il piano e le attività di `source.analysis` conservano la propria identità durevole, legata al profilo e al lavoro pianificato.

Durante il recupero di un run, MCP chiede il link a Onboarding tramite la capability interna `ouf.onboarding.ths-links.ingestion-run-recovery` via Gateway. La finestra della decisione è `decisionDeadline` di Ingestion. Per una revisione semantica, MCP invia il solo `challengeId` alla capability interna `ouf.onboarding.ths-links.semantic-review`. La scadenza della challenge governa l’attesa, con `expiresAt` del link come ripiego. In entrambi i flussi Onboarding emette il link e ne determina la validità.

Per le pagine di valori distinti, `structuredContent` contiene la pagina dell’owner e `next`. Quando la copia testuale integrale farebbe superare il tetto di 1 MiB, `content` indica dove leggere la pagina completa.

## Installazione e collaudo del collegamento ChatGPT

La [guida Keycloak, ChatGPT e policy MCP](docs/INSTALLAZIONE_KEYCLOAK_CHATGPT.md)
documenta i binding `ouf-lab`, gli scope/mapper, il Device Flow amministrativo,
le procedure policy/deploy/rollback e i limiti del collaudo del 18 settembre 2026.
Il [verbale del difetto cache](docs/CONSTRAINED_POLICY_CACHE_INCIDENT.md)
separa la correzione software dall'accettazione live ancora bloccata.

MCP 1A/1B implements the protocol kernel and durable lifecycle defined by MCP Server PET v1.2 in Reality Baseline Package v1.6.

- Go 1.27.5 and official MCP Go SDK v1.7.0 are pinned.
- `/mcp` accepts only MCP 2026-07-28 Streamable HTTP modern/stateless POST requests.
- `server/discover`, `tools/list` and closed JSON Schema descriptors are provided by the official SDK.
- Legacy initialize/session transport is disabled.
- No SQL, arbitrary query language, network destination or backend bypass is exposed.
- PostgreSQL persists immutable manifest snapshots, application sessions, idempotent attempts and append-only audit events.
- Expired `RUNNING` leases become `UNKNOWN`; application sessions remain separate from transport sessions.
- Migration is an explicit role; application processes never auto-migrate.
- Tool execution remains fail-closed until Gateway mediation and authorization land in MCP 1C.

Run `scripts/verify.sh` with Go 1.27.5. Supply exactly one database binding per process. Existing deployments can keep `MCP_DATABASE_URL`. The installer selects `MCP_DATABASE_URL_FILE` and must omit the direct variable entirely, even if empty.

## Prima installazione MCP

L'entrypoint dell'immagine è `/usr/local/bin/ouf-mcp`. Passare gli argomenti del comando esplicitamente. Il custode monta i file privati in sola lettura per l'utente del processo. Il [registro dei binding](docs/CONFIGURATION_REGISTER.md) descrive custodia e ripristino.

Ogni file DB contiene un solo URL `postgres://` o `postgresql://` con utente e password del ruolo codificati nella componente utente, un solo host, porta esplicita e nome del database nel percorso. La query richiede `sslmode=verify-full` e `sslrootcert`. Per la CA indicare un percorso assoluto nel processo oppure `system` per il trust store di sistema. Per prove su loopback numerico è ammessa anche la query `sslmode=disable`. Sono esclusi altri parametri. Omettere le variabili di connessione PostgreSQL `PG*`. Il profilo su file esclude servizi, file di password e certificati client impliciti di pgx. Per PostgreSQL remoto affidare l'osservazione all'A2 del DB.

1. Eseguire `migrate` con il solo binding DB del ruolo di migrazione. Occorrono i privilegi per creare lo schema e gestire le funzioni e i ruoli NOLOGIN delle migrazioni esistenti. Verificare in privato le versioni, i checksum e l'esito in `ouf_mcp.schema_migration` prima di autorizzare il passo successivo. In caso di esito incerto riconciliare la storia con il candidato approvato. Una divergenza blocca il passo.
2. Far concedere al custode DB i privilegi applicativi sotto indicati e verificarli con il ruolo effettivo. Escludere appartenenza al ruolo di migrazione, proprietà degli oggetti, `CREATE` sul database e sullo schema e scritture sulla storia. Smontare il file del migratore.
3. Montare il binding applicativo. Avviare `server --http <host>:<porta>` con `MCP_FINGERPRINT_KEY_FILE` stabile di almeno 32 byte, `MCP_GATEWAY_ENDPOINT` per le capability e `MCP_AUTHORIZATION_BUNDLE_ENDPOINT` per il bundle attivo. Il server valida e persiste il manifest incorporato. Richiede il primo bundle verificato prima dell'ascolto.
4. Eseguire `maintenance-worker --once` per un ciclo oppure `maintenance-worker` per il servizio continuo. Usare il binding applicativo e `MCP_GATEWAY_RECOVERY_ENDPOINT` dedicato al recupero. Nessuno dei due processi applica migrazioni. `migrate-semantic-reprocessing` resta un comando amministrativo separato. Lasciare T2 spento.

Privilegi per il collaudo da vuoto con catalogo senza upload, `ouf.system.status`, sessione e ciclo di manutenzione su DB senza arretrati. Concedere `CONNECT` sul database e `USAGE` sullo schema `ouf_mcp`. Gli oggetti della tabella appartengono a questo schema. Le altre capability e il recupero con arretrati richiedono verifiche dedicate.

| Privilegi | Oggetti |
|---|---|
| `SELECT` | `schema_migration`, `source_api_intent`, `source_api_read_budget` |
| `SELECT (attempt_id, evidence_state)` | `owner_evidence_inbox` |
| `SELECT (attempt_id, incident_key, category, detail_code, created_at)` | `security_incident` |
| `SELECT, INSERT` | `manifest_snapshot`, `attempt_admission_context`, `budget_object_debt` |
| `SELECT, INSERT, DELETE` | `application_session` |
| `SELECT, INSERT, UPDATE` | `budget_window`, `tool_attempt`, `idempotency_claim`, `budget_reservation`, `retry_equivalence_group`, `retry_guard` |
| `INSERT` | `audit_event` |
| `USAGE` | sequenza `audit_event_sequence_id_seq` |

Server e worker richiedono insieme `MCP_OIDC_TOKEN_ENDPOINT`, `MCP_OIDC_CLIENT_ID` e `MCP_OIDC_CLIENT_SECRET_FILE`. Con il binding DB su file omettere `MCP_WORKLOAD_TOKEN`, `MCP_OIDC_CLIENT_SECRET`, `MCP_FINGERPRINT_KEY` e `PGPASSWORD`. Le credenziali workload usano lo stesso flusso per Keycloak gestito e IAM esistente. Issuer, realm, audience, tenant e permessi provengono dal profilo e dai controlli IAM e Gateway.

Proiettare ogni URL HTTPS dalla propria origine e dal percorso previsto, senza credenziali, query o frammenti. Il profilo su file richiede nomi qualificati o indirizzi espliciti. Tra host usare DNS instradabile con SAN corrispondente e CA nel trust store del processo. Il generatore verifica reti, flussi e ambito degli alias Docker. Il binario non dispone dell'inventario degli host.

Le sonde `GET /health/live` e `GET /health/ready` restituiscono 204 in condizioni normali. La seconda controlla le versioni richieste nel DB. Verificare separatamente il catalogo su `/mcp`, una chiamata autorizzata a `ouf.system.status` prima e dopo il riavvio, i dinieghi, il refresh delle policy e il recupero.

Il Gateway del collaudo inoltra la chiamata a `POST /api/internal/v1/mcp/operations/status` sul binario MCP. L'API privata verifica la decisione e legge anche le colonne indicate per `owner_evidence_inbox` e `security_incident`. Per ogni chiamata verificare la risposta pubblica, il tentativo riuscito, la prenotazione riconciliata e l'evento di audit. A parità di richiesta, verificare che la fingerprint in `attempt_admission_context` resti stabile dopo il riavvio e sia assente dai log.

Da Linux con toolchain e moduli locali, eseguire `GOTOOLCHAIN=local GOPROXY=off go test -count=1 -v ./cmd/ouf-mcp ./internal/adapter/postgres -run 'TestEmptyStart|TestMigrationHistory'`. `TestEmptyStartHTTPS` usa servizi TLS sintetici e l'SDK. `TestEmptyStartNative` compila il binario offline e crea un cluster PostgreSQL temporaneo su loopback con ruoli separati e password casuali. Richiede un utente non root e `initdb` e `pg_ctl` nel PATH. Per `go test -count=1 ./...` riservare un secondo DB di test isolato a `MCP_TEST_DATABASE_URL`. La prova nativa ignora questo URL anche quando altera il checksum.

Solo in locale la mancanza dei prerequisiti consente di saltare la prova nativa. In CI il job individua i binari PostgreSQL del runner e fallisce se i prerequisiti mancano. Per la suite mirata, `scripts/check_empty_start.py` verifica gli eventi di `go test -json -count=1` per pacchetto e nome. Ogni test obbligatorio deve iniziare e concludersi con successo. Anche un solo sottocaso saltato blocca la qualifica.

See [MCP 1A traceability](docs/MCP_1A_TRACEABILITY.md) and [MCP 1B traceability](docs/MCP_1B_TRACEABILITY.md).
## MCP 1C runtime configuration

The governed server requires `MCP_AUTHORIZATION_BUNDLE_ENDPOINT`, `MCP_GATEWAY_ENDPOINT`, a renewable workload identity, and a minimum 32-byte fingerprint key. Production workload identity uses `MCP_OIDC_TOKEN_ENDPOINT`, `MCP_OIDC_CLIENT_ID`, and `MCP_OIDC_CLIENT_SECRET_FILE`; the client-credentials access token is cached only until shortly before expiry and the client secret file is reread on refresh so rotation does not require a process restart. `MCP_WORKLOAD_TOKEN` remains a compatibility path for tests only. Production fingerprint material should use `MCP_FINGERPRINT_KEY_FILE`; `MCP_FINGERPRINT_KEY` remains for test compatibility. Service endpoints are deployment configuration, never tool arguments; production endpoints must use HTTPS and redirects are disabled.

See `docs/MCP_1C_TRACEABILITY.md` for the bounded PET coverage and explicit deferrals.

The maintenance worker additionally requires `MCP_GATEWAY_RECOVERY_ENDPOINT` and the same renewable workload identity configuration. It never contacts an owner directly: outcome lookup is Gateway-mediated and keyed by the persisted backend request ID.

MCP 1E preserves object-budget uncertainty as durable debt. `MCP_MAX_UNKNOWN_HOLD` defaults to `24h`; expiry changes `UNKNOWN` to `UNRESOLVED` without releasing debt or retry blockers. Only verified Evidence Inbox records can drive late compensation. See `docs/MCP_1E_TRACEABILITY.md`.

## R4a MCP runtime

La [procedura versionata di build, snapshot, staging e rollback](docs/R4A_MCP_RUNTIME_ROLLOUT.md) registra il checkpoint del laboratorio e i gate ancora aperti. `urban.object.search` resta INACTIVE; R-INSTALL resta OPEN.
