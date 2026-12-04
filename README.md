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

## Manifest MCP 1.25.0, linea V

Il manifest `1.25.0-source-api-activation-v1` pubblica i nove tool della linea V. Il
catalogo è comune ai principal. L’esecuzione richiede un attore `HUMAN` delegato
dal Gateway e un grant applicabile. Per `ouf.ingestion.delta.read` il grant è
`ingestion.operations.read`. Alla prima interazione le istruzioni MCP indicano
`source.onboarding.notices.read`, che mostra solo gli avvisi autorizzati e
restituisce `NO_APPLICABLE_GRANT` se manca il grant.

I tool `source.api.*` lavorano con binding, collezioni e profili governati.
Il profilo di estrazione approvato determina la proiezione `fields` e gli stati
nativi `status` usati per leggere gli item del verticale.

Il rilascio segue T2 e richiede le famiglie `source-api` e
`source-api-conversation` nel bundle Gateway. La readiness MCP verifica
PostgreSQL. La disponibilità delle rotte Gateway va qualificata prima del rilascio.
La compatibilità con `1.24.0-analysis-renewal-v1` conserva la catena delle analisi
e il checksum di scrittura CSV. Questa attivazione non richiede una migrazione.

Per V4, `ouf.ingestion.delta.read` propone `source.onboarding.revision.prepare`
quando l’owner restituisce i riferimenti dell’incidente, dello schema osservato,
del padre e del profilo della collezione. Il bundle Gateway deve includere il
contratto di revisione per incidente. La ricevuta `REVISION_PENDING` di
Onboarding apre l’attesa THS firmata. Con un avviso aperto, la lettura del delta
resta in attesa della conferma della posizione.

## Installazione e collaudo del collegamento ChatGPT

La [guida Keycloak, ChatGPT e policy MCP](docs/INSTALLAZIONE_KEYCLOAK_CHATGPT.md)
documenta i binding `ouf-lab`, gli scope/mapper, il Device Flow amministrativo,
le procedure policy/deploy/rollback e i limiti del collaudo del 18 settembre 2026.
Il [verbale del difetto cache](docs/CONSTRAINED_POLICY_CACHE_INCIDENT.md)
separa la correzione software dall'accettazione live ancora bloccata.

MCP 1A/1B implements the protocol kernel and durable lifecycle defined by MCP Server PET v1.2 in Reality Baseline Package v1.6.

- Go 1.27.4 and official MCP Go SDK v1.7.0 are pinned.
- `/mcp` accepts only MCP 2026-07-28 Streamable HTTP modern/stateless POST requests.
- `server/discover`, `tools/list` and closed JSON Schema descriptors are provided by the official SDK.
- Legacy initialize/session transport is disabled.
- No SQL, arbitrary query language, network destination or backend bypass is exposed.
- PostgreSQL persists immutable manifest snapshots, application sessions, idempotent attempts and append-only audit events.
- Expired `RUNNING` leases become `UNKNOWN`; application sessions remain separate from transport sessions.
- Migration is an explicit role; application processes never auto-migrate.
- Tool execution remains fail-closed until Gateway mediation and authorization land in MCP 1C.

Run `scripts/verify.sh` with Go 1.27.4. Commands are `ouf-mcp migrate`, `ouf-mcp server`, and `ouf-mcp maintenance-worker` and require `MCP_DATABASE_URL`.

See [MCP 1A traceability](docs/MCP_1A_TRACEABILITY.md) and [MCP 1B traceability](docs/MCP_1B_TRACEABILITY.md).
## MCP 1C runtime configuration

The governed server requires `MCP_AUTHORIZATION_BUNDLE_ENDPOINT`, `MCP_GATEWAY_ENDPOINT`, a renewable workload identity, and a minimum 32-byte fingerprint key. Production workload identity uses `MCP_OIDC_TOKEN_ENDPOINT`, `MCP_OIDC_CLIENT_ID`, and `MCP_OIDC_CLIENT_SECRET_FILE`; the client-credentials access token is cached only until shortly before expiry and the client secret file is reread on refresh so rotation does not require a process restart. `MCP_WORKLOAD_TOKEN` remains a compatibility path for tests only. Production fingerprint material should use `MCP_FINGERPRINT_KEY_FILE`; `MCP_FINGERPRINT_KEY` remains for test compatibility. Service endpoints are deployment configuration, never tool arguments; production endpoints must use HTTPS and redirects are disabled.

See `docs/MCP_1C_TRACEABILITY.md` for the bounded PET coverage and explicit deferrals.

The maintenance worker additionally requires `MCP_GATEWAY_RECOVERY_ENDPOINT` and the same renewable workload identity configuration. It never contacts an owner directly: outcome lookup is Gateway-mediated and keyed by the persisted backend request ID.

MCP 1E preserves object-budget uncertainty as durable debt. `MCP_MAX_UNKNOWN_HOLD` defaults to `24h`; expiry changes `UNKNOWN` to `UNRESOLVED` without releasing debt or retry blockers. Only verified Evidence Inbox records can drive late compensation. See `docs/MCP_1E_TRACEABILITY.md`.

## R4a MCP runtime

La [procedura versionata di build, snapshot, staging e rollback](docs/R4A_MCP_RUNTIME_ROLLOUT.md) registra il checkpoint del laboratorio e i gate ancora aperti. `urban.object.search` resta INACTIVE; R-INSTALL resta OPEN.
