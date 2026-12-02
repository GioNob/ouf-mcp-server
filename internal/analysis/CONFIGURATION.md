# Registro D-065 · ouf.analysis.summary.v2

Il manifest distribuito contiene i default del profilo T0 in `source.analysis.read.operationalLimits`. Il kernel valida gli override all’avvio. Il tetto di risposta comprende il risultato MCP serializzato, con testo, contenuto strutturato, cursore e passo successivo.

| Parametro | Default | Intervallo e unità |
|---|---:|---|
| `OUF_ANALYSIS_MAX_COLUMN_REFORMULATIONS` | 7 | 0–7 nuove ricerche per ordinale del profilo e identità, con un intento di 1–3 parole. Zero disabilita la riformulazione. Il consumo si ricostruisce dai task di discovery oltre il primo per ordinale. Le copie dello stesso input al cambio di epoca sono contate una volta. La tabella 018 funge da cache. |
| `OUF_ANALYSIS_PREVIEW_PAGE_SIZE` | 128 | 1–128 colonne richieste per pagina owner |
| `OUF_ANALYSIS_SUMMARY_PAGE_BYTES` | 65536 | 4096–1048576 byte, entro il budget del tool |
| `OUF_ANALYSIS_CURSOR_SECONDS` | 900 | 1–86400 secondi dalla prima pagina, senza rinnovo alla continuazione |

`SUMMARY.limit` è un parametro della richiesta, con default 32 e massimo 128. Il cursore usa la chiave di fingerprint dell’installazione e il dominio `ouf.analysis.summary.v2`. Le repliche che servono lo stesso piano richiedono la stessa chiave. L’obiettivo onboarding viene fissato al primo piano creato con la chiave emessa dal binario. Un piano manuale conserva l’obiettivo di sola analisi. Le letture usano la finestra ordinaria e il limite configurato con `OUF_ADMISSION_CALLS_PER_MINUTE`.

## Archivi PostgreSQL

| Tabella nello schema `ouf_mcp` | Contenuto e ciclo di vita |
|---|---|
| `analysis_preview_progress` | Prefisso contiguo del profilo verificato. Il confronto dell’offset impedisce di aggiungere due volte una pagina. |
| `analysis_column` | Una riga corrente per ordinale. Contiene intestazione del profilo, riferimento al task o job e destinazione del prossimo passo. |
| `analysis_column_version` | Versioni degli esiti indicizzate per analisi, ordinale e sequenza. |
| `analysis_job_completion` | Attestazione immutabile del conteggio finale, legata al job e all’analisi. Vale anche per una successiva risposta che omette il campo. |
| `analysis_counts` | Versioni dei cinque contatori e del totale, obiettivo iniziale e arresto del piano. |
| `analysis_summary_read` | Scope, riferimento della decisione, sequenza e intervallo servito. La prima pagina conserva il passo dello snapshot. Per `STATUS` gli estremi valgono entrambi −1. |

La migrazione 016 aggiunge queste strutture alla 015. Il piano v1 conserva la propria revisione e il vincolo sul checksum del manifest. I nuovi archivi seguono la custodia del piano. La scadenza limita l’accesso allo snapshot tramite cursore. Il dimensionamento e la conservazione fisica dello storico e delle letture vanno qualificati nell’installazione prima del rilascio. La prova di ritorno usa il predecessore `092bcdc2f5cc7e20a41c6c419e3e5466da822448`.

## Misure PET

`TestSummaryPostgresSnapshotAndCost` conta le righe restituite dalle query di lettura e somma i byte dei campi ricevuti da pgx, prima della decodifica. Riporta `STATUS`, prima pagina e pagina 480–511 a 1.000 colonne. Controlla il piano con `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`. Le letture fisiche delle pagine disco dipendono dalla cache di PostgreSQL. La prova SDK misura separatamente la busta MCP e verifica la revoca fra pagine.

## D-065 · profilo T1 `ouf.semantic.published-batch.v1`

I parametri sono in `semantic.search.batch.operationalLimits` nello snapshot versionato del manifest. Il kernel valida il profilo attivo all'avvio. Il piano fissa il checksum dello snapshot e la visibilità della ricerca. Le lingue sono tag ASCII ordinati e univoci dopo la conversione in minuscolo.

| Parametro | Default | Dominio |
|---|---:|---|
| `batchMaxIntents` | 64 | 1–64 intenti distinti |
| `batchMaxRequestBytes` | 65536 | 1–65536 byte per la busta serializzata |
| `batchMaxResponseBytes` | 262144 | 1–262144 byte, entro `hardMaxResultBytes` |
| `limitPerIntent` | 3 | 1–8 hit |
| `preferredLanguages` | `["it"]` | 1–5 tag secondo A.1 |

La composizione rispetta anche la riserva di 100 oggetti per lettura semantica. Con 3 hit ammissibili per intento entrano fino a 33 intenti per lotto, con un solo hit fino a 64. Il consumo conta le revisioni distinte restituite.

Lo snapshot di confronto proviene da Gateway task-51m. La copia in `internal/manifest/testdata/semantic-search-batch-v1.json` conserva la provenienza A.1–A.3 e ha SHA-256 `e28936bd3d40d90adf903091cfe42c86f57570d44578daf30050393adb719edd`.

Il tipo predefinito per un'intestazione è PROPERTY. La versione Unicode è **15.1**. `unicode151/Generate.java` genera `tables.gz` dal JAR ICU4J **75.1**. Include decomposizioni canoniche complete, classi combinanti, coppie componibili, default case folding e White_Space. Per rigenerare con JDK 21 dalla directory `unicode151` usare `java -cp icu4j-75.1.jar Generate.java tables.gz`.

La migrazione 017 registra scope, digest della richiesta iniziale, motivo di compatibilità ed eventuale arresto in `analysis_published_plan`. Il task del lotto conserva intenti, gruppi di ordinali e risposta accettata nello stesso commit dei pin, degli esiti e degli eventuali task figli. Una discovery residua conserva la chiave owner prima del dispatch. Lo stato HELD conserva il riferimento al tentativo per la riconciliazione.

Il passo pubblico T1 consuma la finestra interattiva ordinaria. Il dispatch owner usa la finestra di lettura semantica o discovery già configurata. Un 429/503 esplicitamente transitorio usa il budget persistente del task. Il motivo `PUBLISHED_BATCH_UNAVAILABLE` indica il percorso di compatibilità. Un diniego ferma gli altri dispatch del piano.

Il PET `MCP-50T-05` conta i veri `CallTool` SDK dal piano al riepilogo seguendo `next`. PostgreSQL conserva il piano e un owner sintetico usa le 18 intestazioni di `e2e-20261123.json`. La finestra di ammissione del test rimane aperta per misurare il percorso senza attese. I PET degli errori usano anche l'ammissione PostgreSQL.

La colonna additiva `analysis_column.published_first` e il relativo indice danno precedenza ai lotti aperti anche dopo una ripartizione. I writer v1 usano il default `false`.

| PET | Prova |
|---|---|
| MCP-50T-01 | Confronto ricorsivo dello schema con lo snapshot Gateway 51m e dei vincoli di pubblicazione |
| MCP-50T-02 | Identità norm-v1, digest JCS, lingue, tipo, contesto, visibilità e policy |
| MCP-50T-03 | Composizione per numero e byte, ordinali lontani e confine 1024 |
| MCP-50T-04 | Risposta coerente per tutto il lotto, suddivisione e riduzione del limite |
| MCP-50T-05 | Conteggio delle chiamate SDK sui 18 ordinali del 23/11 |
| MCP-50T-06 | Riepilogo di 1000 ordinali, pin, job condiviso e blocco DATATYPE |
| MCP-50T-07 | Errori A.3, compatibilità, riapertura della connessione e scadenza del budget |
| MCP-50T-08 | Path HTTP, busta effettiva e soglia di trasporto |
| MCP-50T-09 | Migrazione 016 → 017, esecuzione del piano ea4033e e ritorno del predecessore |

### Dinieghi delle letture Semantic

`STALE_POLICY_BUNDLE` e `NO_POLICY_BUNDLE` usano il budget transitorio già previsto per le letture. Lo stesso vale per un diniego di policy con `policyVersion` inferiore alla versione della decisione MCP verificata per l’invio. Il MCP accetta la versione come intero JSON fra 0 e 2⁶³−1. Una versione assente mantiene stabile il diniego di permesso. La ricevuta invalida richiede sempre un operatore. Il checkpoint conserva tentativi e `notBefore`, rispetta `Retry-After` e termina il retry automatico con `RETRY_BUDGET_EXHAUSTED`. Questi casi usano la configurazione esistente.

L’identità del piano include il digest di `BundleID` e `BundleVersion`. Ogni `replanOf` copia gli input persistiti sotto il lock della riga sorgente e crea i task e la ricevuta del comando in una transazione. Restano applicabili i limiti per task, colonne, argomenti e capacità complessiva del piano. La vista storica espone i contatori del piano originale. Per il formato precedente il server verifica l’epoca del lotto dalla decisione di ammissione registrata. I tentativi locali di ripianificazione seguono la retention ordinaria delle ricevute.

Nel nuovo piano i figli derivati restano esclusi dalla vista e dal budget delle chiamate fino alla conferma del lotto padre. La transazione che registra l’esito attiva i figli prodotti dal lotto e scarta gli altri input sospesi nelle sue colonne. Ogni split confermato genera i propri figli quando termina.
## Mandato D-104 per BATCH_V1

Il profilo è facoltativo. Configurare tutte le variabili del profilo per abilitare l'avvio e il worker del primo giro.

| Variabile | Valore |
| --- | --- |
| `MCP_ANALYSIS_BATCH_GATEWAY_ENDPOINT` | Origine HTTPS del listener Gateway D-104 |
| `MCP_ANALYSIS_BATCH_GATEWAY_CA_FILE` | CA che verifica il certificato del listener Gateway |
| `MCP_ANALYSIS_BATCH_WORKLOAD_CERT_FILE` e `MCP_ANALYSIS_BATCH_WORKLOAD_KEY_FILE` | File del certificato e della chiave mTLS del workload MCP che il Gateway riconosce |
| `MCP_ANALYSIS_BATCH_STATE_LISTEN` | Indirizzo e porta del listener mTLS privato per la prova di lavoro |
| `MCP_ANALYSIS_BATCH_STATE_CERT_FILE` e `MCP_ANALYSIS_BATCH_STATE_KEY_FILE` | File dell'identità TLS del listener MCP |
| `MCP_ANALYSIS_BATCH_STATE_CA_FILE` | CA del certificato client usato dal Gateway per interrogare lo stato MCP |
| `MCP_ANALYSIS_BATCH_STATE_GATEWAY_CERT_SHA256` | SHA-256 esadecimale del certificato client Gateway in DER |

Il profilo Gateway `mcpState.url` indica l'URL HTTPS del listener MCP con path `/internal/analysis-batch/v1/state`. Il listener richiede la verifica della catena e del certificato client configurato. Su Linux la prova richiede un orologio sincronizzato e la lettura dello stato del kernel tramite `adjtimex`.

La migrazione 026 conserva i binding del Gateway e i checkpoint MCP. Il Gateway autentica il comando interattivo iniziale con `X-OUF-Analysis-Batch-Start`. La prova di avvio resta nella richiesta. Il campo `schemaHash` di `source.analysis.plan(BATCH_V1)` usa 64 caratteri esadecimali minuscoli. Il profilo verificato Onboarding conserva il prefisso `sha256:`.

Il mandato abilita la ricerca pubblicata e la prima discovery, incluse le due letture di discovery. La riformulazione richiede una nuova autorizzazione di lavoro. Le decisioni esplicite di adozione, proposta ed esclusione restano sul percorso HUMAN.

## Piano server T2 · analysis-run-v2

Predecessore `9be4dd80e1e7c6a0d1b3f86eda8fb02c4909fc91`, migrazione additiva 030. I tre processi sono il server MCP, `analysis-worker` e `analysis-reservations`. Usano lo stesso PostgreSQL. Il listener delle prenotazioni ha un proprio pool e un proprio endpoint HTTPS. Lo start richiede la delega HUMAN corrente. Il worker usa la credenziale di workload già configurata per il Gateway.

| Parametro di installazione | Uso |
|---|---|
| `OUF_ANALYSIS_RUN_ENABLED` | Booleano stretto. Assente o `false` conserva la preview T1 e produce `ANALYSIS_EXECUTOR_DISABLED` per uno start T2 esplicito. `true` carica il profilo e il manifest. |
| `OUF_ANALYSIS_MANIFEST_FILE` | File UTF-8 immutabile, distribuito byte per byte anche come `manifestFile` al Gateway. Il contenuto JSON deve coincidere con il catalogo compilato. Il mandato usa SHA-256 del file effettivo, inclusi terminatori di riga. |
| `OUF_ANALYSIS_WORKLOAD` | Identità del client di servizio verificata dal Gateway al dispatch. È separata dall'identità del client interattivo memorizzata nello scope. |
| `OUF_ANALYSIS_MANDATE_SCOPES` | Lista OAuth separata da spazi per il client SERVICE ordinario di issue, dispatch, revoke e status. Default `ouf.analysis.mandate.issue ouf.analysis.mandate.dispatch ouf.analysis.mandate.revoke ouf.analysis.mandate.status`. Con bearer statico predisporre gli scope sul token. |
| `OUF_ANALYSIS_RUN_LIMITS` | Oggetto JSON completo del profilo seguente. L'installazione conserva gli stessi parametri sulle repliche. Un cambio incompatibile ferma il piano per riconciliazione. |
| `OUF_ANALYSIS_RESERVATION_LISTEN` | Bind privato del comando `analysis-reservations`. Il Gateway invia POST a `/internal/analysis/v1/reservations/check`. |
| `OUF_ANALYSIS_RESERVATION_CERT_FILE`, `OUF_ANALYSIS_RESERVATION_KEY_FILE` | Identità TLS server del listener privato. |
| `OUF_ANALYSIS_GATEWAY_CA_FILE`, `OUF_ANALYSIS_GATEWAY_CLIENT_URI` | Trust store dedicato e URI SAN esatto del certificato client Gateway. Il listener richiede mTLS e TLS 1.3. |

La ricevuta di creazione della discovery e ogni risposta che richiede un altro status fissano il prossimo poll tramite `pollAfterSeconds`. In assenza del valore, il worker attende cinque secondi. Il checkpoint conserva la scadenza anche dopo un riavvio.

Default del profilo:

```json
{
  "OwnerDedupQualified": false,
  "ProofSeconds": 5,
  "WaitSeconds": 3600,
  "LifetimeSeconds": 86400,
  "PreviewPageSize": 64,
  "ActivePlans": 1,
  "InstallationActivePlans": 4,
  "ProviderSlots": 1,
  "Maximum": {"Calls":4096,"Attempts":4096,"Objects":409600,"Bytes":67108864,"Millis":3600000},
  "Shared": {
    "TenantQueue":32,"SourceQueue":4,"TenantSlots":4,"SourceSlots":1,"DependencySlots":4,
    "TenantPerMinute":120,"SourcePerMinute":30,"DependencyPerMinute":120,
    "TenantBytes":1073741824,"SourceBytes":134217728
  }
}
```

`OwnerDedupQualified` registra la decisione d'installazione dopo la qualificazione owner. Il worker richiede entrambi i flag. Il Gateway mantiene il proprio gate indipendente. Il deploy attiva i processi dopo le prove D-090. Per il ritorno, fermare i worker, chiudere il dispatch Gateway e attendere scadenza delle prove concesse e riconciliazione degli effetti in volo.

La lease di verifica dura al massimo `ProofSeconds` (1–30 s) e termina comunque entro la scadenza del tentativo, del mandato e del budget. Il tetto per incidente è 128 tentativi per operazione e intento in una sessione finita. Chiamate e tentativi sono unità intere, byte e millisecondi contano sul piano. Le frequenze condivise usano una finestra mobile di 60 secondi. Il calcolo dei byte condivisi conserva le riserve incerte e addebita anche payload già ridotti a evidenza. Lo scope sorgente usa il riferimento immutabile all'asset. I pool di dipendenza sono Onboarding e Semantic. Le lease dei provider remoti dietro Semantic richiedono la verifica owner.

| Archivio PostgreSQL, schema `ouf_mcp` | Contenuto protetto |
|---|---|
| `analysis_run`, `analysis_run_command` | Scope, profilo e policy fissati, configurazione, mandato, prima chiave e alias, attesa, fence, coda e checkpoint. |
| `analysis_run_attempt`, `analysis_run_request` | Prenotazione, hash, ordinali, worker, prova concessa, limiti e consuntivo, riferimenti di decisione e relazione job–intento. Le prenotazioni con effetto incerto mantengono il massimo originario. |
| `analysis_run_outcome`, `analysis_run_snapshot`, `analysis_run_read` | Versioni degli esiti per ordinale, contatori e audit delle pagine. `STATUS` legge dati locali. |
| `analysis_run_incident`, `analysis_run_budget_session` | Incidente stabile, versione attesa, attore HUMAN, motivo, riferimento alla decisione, limiti e storia delle sessioni. Il punto di confine fra sessioni è una fence. |

La procedura di rinnovo richiede un adattatore di autorità corrente per la decisione esatta. Questo candidato fornisce la transazione e l'interfaccia Go. Il binding HUMAN di esercizio e la qualifica con gli owner reali restano aperti. Per il controllo del mandato in pausa e la retention si applica l’addendum 50v seguente.

### Ammissione dei piani · D-091 / 55e

| Campo di `OUF_ANALYSIS_RUN_LIMITS` | Default | Valori ammessi |
|---|---|---|
| `InstallationActivePlans` | 4 piani | Intero da 1 a 128 |
| `InstallationRef` | Valore configurato di `OUF_ANALYSIS_WORKLOAD` | Riferimento opaco di 1–128 caratteri ASCII, iniziale alfanumerica, seguita da alfanumerici o `_.:-` |

Tutte le repliche usano lo stesso database, riferimento logico e profilo di capacità. Per più workload della stessa installazione si configura lo stesso `InstallationRef`. I piani precedenti hanno già il workload di servizio in `spec.Workload`. Per l'aggiornamento si mantiene quell'identità. Un riferimento esplicito uguale al workload e il limite esplicito 4 si normalizzano come i campi omessi. L'introduzione di un'identità diversa o di limiti diversi richiede la riconciliazione dei piani del profilo precedente.

Avvio e approvazione del rinnovo usano una transazione PostgreSQL `READ COMMITTED`. L'ordine degli advisory lock di transazione è installazione (5022), emittente e tenant (5018), identificativo del piano (5021). Segue il lock della riga del piano, se presente. Dopo l'eventuale attesa la query di ammissione vede il commit del concorrente. La chiamata di verifica al Gateway avviene prima della transazione che consuma il posto.

Ogni riga `ISSUING` o `RUNNING` con budget valido e mandato ancora valido, se emesso, occupa un posto. Il conteggio per installazione comprende tutti i tenant e gli emittenti. `ActivePlans` limita il soggetto identificato da emittente e principal anche fra tenant. `TenantQueue` e `SourceQueue` mantengono gli scope emittente–tenant ed emittente–tenant–asset. Il replay del piano e il cambio di fence conservano il posto. Le prenotazioni owner continuano a usare `DependencySlots`.

Sotto pressione lo store restituisce `ANALYSIS_BACKOFF` con `notBefore`. Prima dell'ammissione il chiamante conserva il comando di avvio. Per il rinnovo la transazione salva `not_before` sul piano bloccato, con incidente aperto e proposta ancora approvabile. La risposta HTTP di rinnovo comunica `Retry-After` in secondi. Il nuovo controllo richiede una prova valida. La quota globale entra in vigore quando tutti i processi che ammettono piani usano il candidato. La versione 034 dello schema contiene già i dati necessari.

| PET PostgreSQL | Verifica |
|---|---|
| `MCP-55E-01` | Quattro posti condivisi fra repliche, tenant, client e workload |
| `MCP-55E-02` | Quinto piano e secondo piano del soggetto in attesa, limiti di tenant e sorgente |
| `MCP-55E-03` | Ordine dei lock osservato in PostgreSQL e gara sull'ultimo posto per avvio e rinnovo diretto o THS |
| `MCP-55E-04` | Ripresa con un'altra connessione, nuova fence e alias a installazione piena |

Le prove richiamano `PET-mcp-068` e `PET-mcp-115`.

### Rinnovo del budget di piano · D-091 / 55a

Il profilo iniziale del piano fissa due campi opzionali di `OUF_ANALYSIS_RUN_LIMITS`. I profili creati prima della 032 usano i default. Un valore esplicito deve essere un intero.

| Campo | Default | Intervallo e unità |
|---|---:|---|
| `RenewalPercent` | 25 | 1–25 per cento del tetto iniziale di ciascuna dimensione |
| `RenewalSeconds` | 3600 | 1–3600 secondi per sessione di rinnovo |

Per ogni voce di `increment` il massimo è `floor(initialMaximum × RenewalPercent / 100)`. Sono ammessi zeri in singole dimensioni e almeno una voce deve crescere. La prenotazione verifica `totalMaximum = initialMaximum + increment` su `Calls, Attempts, Objects, Bytes, Millis`, addebitando anche la spesa precedente alla fence di rinnovo. La sessione termina alla prima fra la fine della durata approvata, `expiresAt` della proposta, la scadenza del mandato e `started + LifetimeSeconds` del piano. La deadline del poll conserva il valore originario.

La transazione confronta `expectedSeq`, consuma il diritto per `(analysisId, incidentId)` e registra sessione e ripresa insieme. Un secondo esaurimento riapre lo stesso incidente. Un’ulteriore approvazione autorizzata riceve `ANALYSIS_RENEWAL_USED`. Il verificatore attesta la decisione del titolare per `renew-budget`. Il ledger conserva `requestHash, decisionRef, grantRef` e i riferimenti alla proposta. Prima del dispatch riparte il controllo del mandato.

La migrazione additiva 032 riconosce il primo rinnovo già presente nella 031 e conserva anche le eventuali sessioni successive. Il predecessore esatto è `563acd3e506230e205eeb0ae9a858d52bbaf6ac8`. Per il ritorno si usa il suo profilo di configurazione e la procedura di arresto del dispatch descritta sopra. Il predecessore può leggere nelle colonne originarie la fence e il residuo spendibile, limitato al massimo di sessione che la 031 sa rappresentare. Le sue scritture di prima sessione consumano il diritto anche sulla 032.

| PET PostgreSQL | Verifica |
|---|---|
| `MCP-55A-01` | Due approvazioni della stessa sequenza, una sola sessione e un solo avanzamento |
| `MCP-55A-02` | Esaurimento dopo la ripresa, lettura da un nuovo pool, storico 031 e unicità attraverso la migrazione |
| `MCP-55A-03` | Arrotondamento per difetto in cinque dimensioni, incremento minimo positivo, durata, scadenze e override D-065 |
| `MCP-55A-04` | Pressione, revoca durante l’approvazione, prenotazione owner incerta, prova o sequenza invalida |

I PET `MCP-50U-01`–`16` coprono file e hash, configurazione, deadline, alias, claim concorrenti, lease, fixture SDK a 18 colonne, crash, rinnovo HUMAN, autenticazione del listener, ritorno 017→030→50t→candidato, pausa/revoca, disattivazione, ripresa, schemi e retry finiti di issue. Le fixture usano riferimenti sintetici. La fixture SDK misura separatamente il percorso pubblico e le chiamate interne; il PET del listener verifica mTLS su loopback.

### Addendum T2 del task-50v · D-058, D-065, D-082

L’installazione configura i valori interi seguenti e li rilegge al riavvio. Il job di manutenzione legge i TTL a ogni invocazione.

| Parametro | Default | Intervallo |
|---|---:|---:|
| `OUF_ANALYSIS_STATUS_SECONDS` | 30 s | 5–300 s |
| `OUF_ANALYSIS_RESERVATION_DAYS` | 30 giorni | 1–3650 giorni |
| `OUF_ANALYSIS_ATTEMPT_DAYS` | 90 giorni | 1–3650 giorni |
| `OUF_ANALYSIS_SNAPSHOT_DAYS` | 30 giorni | 1–3650 giorni |
| `OUF_ANALYSIS_READ_DAYS` | 90 giorni | 1–3650 giorni |

**Mandato in pausa.** Il worker interroga `POST /internal/analysis/v1/mandates/status` con la credenziale del workload e i soli campi `mandateId` e `generation`. Ogni turno serve al massimo un controllo e una prenotazione owner. Il primo controllo è dovuto all’ingresso in backoff, in attesa di capacità, di osservazione owner o di riconciliazione. PostgreSQL assegna una lease di 5 s e il client usa un timeout di 3 s. Token, versione e generazione proteggono il commit. Un riscontro ACTIVE successivo a `not_before` abilita una sola prenotazione entro una cadenza. Un crash che supera questa finestra richiede un nuovo controllo. Il Gateway resta responsabile dell’autorizzazione a ogni dispatch.

| Evento | Scope e transizione |
|---|---|
| REVOKED o 404 `ANALYSIS_MANDATE_UNKNOWN` | Intero mandato, `BLOCKED / ANALYSIS_MANDATE_REVOKED`. Si conservano checkpoint, prove e addebiti. |
| EXPIRED o scadenza locale del mandato | Intero mandato, `BLOCKED / ANALYSIS_MANDATE_EXPIRED`. |
| 409 stale, risposta con identità, generazione o scadenza incoerente, drift di profilo, manifest o policy | Intero piano, `ANALYSIS_SCOPE_DRIFT`. |
| Trasporto del poll indisponibile, 429, 502, 503 o 504 | Rimane attivo il vincolo sulla prenotazione. Il controllo segue la cadenza, il backoff e Retry-After. La deadline originaria delimita l’attesa del Gateway e produce `WAIT_DEADLINE_EXPIRED`. |
| Errore permanente di discovery o evidenza owner invalida | Si conserva l’eventuale requestId e si scrive `BLOCKED` con motivo per ogni ordinale dell’intento. Il worker avanza gli intenti indipendenti. Il riepilogo con esiti misti chiude `PARTIAL`. Se tutti gli ordinali sono bloccati vale lo stato B `BLOCKED`. |
| Lettura a lotti respinta | Divisione del lotto multi-intento in letture più piccole. Il singolo intento fallito conserva il motivo per tutti i suoi ordinali. Un rifiuto owner di una pagina preview interessa gli ordinali di quella pagina. Una risposta incompatibile col profilo fissato ferma il piano. |
| Effetto incerto | La riconciliazione ammessa riusa la chiave owner. Se richiede intervento, la quarantena conserva il lavoro, la prenotazione e l’eventuale slot owner. Gli altri gruppi restano soggetti alla capacità effettivamente disponibile. |
| Massimo tentativi per operazione e intento | Quarantena dell’elemento di coda, un incidente OPEN per piano e chiave di scope. Gli ordinali ricevono `ANALYSIS_BUDGET_EXHAUSTED`. La quarantena protegge il lavoro originario per la riconciliazione. |
| Limite cumulativo o scadenza del budget del piano | Quarantena di piano con l’incidente stabile 030. Una nuova sessione governata verifica anche il mandato prima del primo invio. |

**Rilascio 030→031 (D-072, D-080).** Eseguire `migrate` con il normale ruolo applicativo proprietario dello schema. La 031 registra il checksum, aggiunge i dati di stato e gli archivi e crea la vista di eleggibilità. Il percorso amministrativo `MigrateSemanticReprocessing` è vincolato alla transizione 012→013.

Prima di avviare la retention, impostare `MCP_DATABASE_URL` sulla connessione amministrativa autorizzata, `MCP_MIGRATION_DATABASE_OID` sull’OID del database e `MCP_MIGRATION_APPLICATION_ROLE` sul ruolo applicativo. Usare il binario del candidato.

```sh
ouf-mcp migrate-analysis-retention-032
```

Il binario include l’SQL del comando amministrativo. La transazione verifica il checksum della migrazione ordinaria 031, il database, il ruolo applicativo e il ruolo NOLOGIN, prende lo stesso lock delle migrazioni, installa le funzioni e ne trasferisce la proprietà a `ouf_mcp_retention_owner`. Solo questo ruolo riceve i privilegi di tabella necessari alla pulizia. Il ruolo di manutenzione riceve `EXECUTE`. L’amministratore effettua il trasferimento direttamente. La fase può essere ripetuta. Se manca o fallisce alla prima installazione, il piano resta leggibile e il job di pulizia fallisce conservando i dati. La readiness dello schema certifica solo la fase ordinaria.

Nella stessa transazione l’installer revoca `DELETE` e `TRUNCATE` al ruolo applicativo sulle tre tabelle di retention e verifica che entrambi i privilegi effettivi siano assenti. Se il ruolo applicativo possiede le tabelle, occorre un amministratore con diritti sufficienti per la revoca, altrimenti l’esito è `UNVERIFIED`.

**Retention.** Il job monouso `ouf-mcp analysis-retention-once` usa `MCP_DATABASE_URL` con il ruolo di manutenzione e `OUF_ANALYSIS_WORKLOAD` per selezionare il workload. `OUF_ANALYSIS_RETENTION_BATCH` limita le righe per tabella e invocazione (default 256, intervallo 1–256). Lo scheduler d’installazione ne stabilisce la frequenza in base ai volumi. Per la riga condivisa prenotazione/tentativo vale il maggiore dei due TTL. Devono essere abbastanza vecchi sia l’ultimo snapshot del piano sia la riga candidata. I piani RUNNING e ISSUING, i BLOCKED con coda o ordinali pendenti e quelli con lavori owner aperti, effetti da riconciliare o quarantene conservano il grafo. Le letture hanno precedenza nella pulizia. L’ultimo snapshot e quelli con letture ancora in retention restano consultabili. Gli esiti ordinali, le sessioni e le chiavi di deduplicazione restano persistiti.

Entrambi i comandi emettono su stdout un oggetto JSON. Con uscita 0, `status` vale `VERIFIED`, `sqlSha256` identifica l’SQL incorporato, `ownerAclSha256` identifica i privilegi verificati e `counts` contiene gli interi `reads`, `snapshots` e `attempts`. La migrazione restituisce conteggi zero. In caso di errore, `status` vale `UNVERIFIED`, `ownerAclSha256` e `counts` valgono `null` e il processo termina con codice diverso da zero.

Esempio di uscita di `analysis-retention-once` con digest segnaposto.

```json
{"status":"VERIFIED","sqlSha256":"<digest SQL>","ownerAclSha256":"<digest ACL>","counts":{"reads":2,"snapshots":1,"attempts":0}}
```

**Incidenti di dipendenza.** La vista protetta `analysis_dependency_counts` espone episodio, scope opaco, dipendenza, causa e conteggi distinti di piani, coppie piano–intento e coppie piano–ordinale. Lo scope include issuer, workload, servizio e tenant. Per il rate limit comprende anche il soggetto, perché il codice owner da solo non dimostra una quota condivisa fra soggetti. La correlazione usa i codici espliciti di indisponibilità dell’autorità Gateway e di indisponibilità o rate limit del lotto Semantic. La sola pressione locale non identifica un guasto condiviso. Per la preview il gruppo semantico deve ancora essere identificato. Le osservazioni ripetute conservano gli stessi conteggi. L’episodio si chiude dopo riscontri positivi su tutti gli ordinali interessati. Il dettaglio del lavoro in quarantena resta nell’archivio protetto. La vista degli incidenti espone riferimenti e conteggi.

**PET e ritorno.** `MCP-50V-01` verifica il client fittizio. `02–03` coprono osservatori concorrenti, esiti terminali, indisponibilità e deadline. `04–06` coprono indipendenza, quarantena e correlazione fra piani. `07` verifica i TTL e gli snapshot referenziati. `08` estende la prova D-080 in `scripts/predecessor_return/run.sh` con i predecessori esatti qualificati e le rispettive immagini. `09` verifica i limiti d’installazione. `MCP-50V-10` verifica la seconda installazione amministrativa, il proprietario, i privilegi e la pulizia effettiva come ruolo di manutenzione. Il ciclo D-080 controlla anche i privilegi del ruolo applicativo di runtime. Per il ritorno si fermano worker, dispatch e job di pulizia secondo la procedura 50u. Lo schema 031 e gli archivi restano installati. Il predecessore T1 riprende il percorso ordinario con i propri gate.

### Rinnovo tramite THS (033-034)

Il processo `analysis-reservations` serve anche le due POST `/internal/analysis/v1/renewals/read` e `/internal/analysis/v1/renewals/decide`. Usa la CA e il SAN URI Gateway già richiesti dal listener TLS. Il Gateway attesta i byte inoltrati su quel canale. MCP controlla emittente, destinatario, client, soggetto, tenant, scopo, scadenza e SHA-256 del corpo. La chiave HMAC resta al Gateway, che verifica nuovamente la firma su `renewal-check`.

| Parametro | Valore ammesso |
|---|---|
| `OUF_ANALYSIS_RENEWAL_REVIEW_BASE` | URL HTTPS della scheda, con percorso esatto `/trusted-human/analysis-renewal/` e slash finale. |
| `OUF_ANALYSIS_RENEWAL_CHECK_ENDPOINT` | URL HTTPS completo con percorso `/internal/analysis/v1/mandates/renewal-check`. Entrambi gli URL escludono credenziali, query e frammenti. |
| `OUF_ANALYSIS_RENEWAL_ISSUER`, `OUF_ANALYSIS_RENEWAL_AUDIENCE` | Valori esatti di `iss` e `aud` della delega. |
| `OUF_ANALYSIS_WORKLOAD`, `OUF_ANALYSIS_RENEWAL_THS_CLIENT` | Client distinti per il servizio MCP e la THS, identici ai valori configurati nel Gateway. |
| `OUF_ANALYSIS_RENEWAL_BODY_BYTES` | Limite del corpo sulle rotte MCP, da 1 a 131072 byte, default 131072. |
| `OUF_ANALYSIS_RENEWAL_PROPOSAL_SECONDS` | Intero opzionale da 1 a 3600, default 3600. Ogni scadenza è limitata anche dal mandato e dalla durata assoluta del piano. `RenewalSeconds` regola la durata della sessione concessa. |

Configurare gli stessi parametri di canale nel processo MCP e nel listener. Con un profilo incompleto le rotte restituiscono `503 ANALYSIS_AUTHORITY_UNAVAILABLE`. Il client riusa le credenziali SERVICE di installazione. Il flusso client credentials richiede lo scope `ouf.analysis.mandate.renewal-check` con una propria cache. Un bearer statico, se configurato, deve già possedere questo scope. La verifica IAM corrente appartiene al Gateway.

Per ogni lettura della scheda, il listener risolve `reviewRef` nello scope del titolare e interroga `mandates/status` presso lo stesso Gateway con il client SERVICE ordinario. Un mandato attivo, corrente e della generazione della proposta autorizza la risposta. Se il diritto è decaduto, la rotta restituisce `404 ANALYSIS_MANDATE_UNKNOWN`. Se IAM è indisponibile, restituisce `503 ANALYSIS_AUTHORITY_UNAVAILABLE`.

La 033 aggiunge lo storico delle proposte e la 034 aggiunge le ricevute. Un incidente aperto dal predecessore può materializzare la propria prima proposta alla lettura autorizzata dello stato. Il materiale di revisione conserva basename e numero di colonne quando la preview owner espone `fileName`. Per i profili privi di questo metadato usa il numero di colonne. Un esaurimento precedente all'emissione del mandato o con tutte le dimensioni di incremento a zero mantiene l'incidente aperto.

Il rinnovo acquisisce fuori transazione la prova legata al comando. Al rientro ricontrolla ricevuta, versione, mandato, fence, budget e scadenza. Le tre decisioni persistono la prova e la ricevuta con i loro effetti. La chiusura conserva la quarantena per intento e le prenotazioni da riconciliare. Lo store controlla la scadenza a ogni accesso. Un turno libero del worker di controllo materializza anche la scadenza di una proposta senza richieste THS.

Le prove `MCP-55B-01…05` coprono il catalogo, il canale Gateway, revisione, replay, concorrenza, esiti indipendenti e quarantena. Richiamano `PET-mcp-057` e `PET-mcp-163`. Per le prove PostgreSQL impostare `MCP_TEST_DATABASE_URL` su un database di test dedicato.
