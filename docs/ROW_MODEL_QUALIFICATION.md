# Qualifica MCP delle stazioni e misura composta

Sprint 05, task 33. Base sorgente `42f933e987754cb91fe417f4941c595532eae3a3`. Tutte le misure pubblicate sono diagnostiche locali su dati sintetici. Nessuna osservazione del sito, nessun accesso al banco D-134. D-135 §4 esclude soglie p99 e decisioni di rilascio basate sulla latenza.

## Riproduzione offline

Con Go 1.27.5 e dipendenze in cache, dalla radice del repository su Linux, senza configurazione del sito, eseguire

```sh
export GOPROXY=off GOTOOLCHAIN=local
go test -count=1 ./internal/analysis -run '^TestRowModelV2Vectors$'
go test ./...
go test ./... -run 'Row|Reconcile|Load'
go test -count=1 -v ./internal/kernel -run '^TestRowModel(Stations|ManagedReview)$'
```

La macchina di sviluppo dispone di Go 1.27.4 per Windows. Il pin 1.27.5 blocca entrambe le suite prima della compilazione. Per la sola diagnosi si è usato un modfile temporaneo con direttiva 1.27.4 e le stesse dipendenze, più un overlay Windows che restituisce sempre ErrPermit da ReadDeploymentFile, funzione che dipende da syscall Linux. Il binario di produzione e il manifest restano invariati. Ripetere senza overlay in CI. I test su PostgreSQL e sullo scambio fra moduli richiedono le fixture sotto indicate.

## Vettori e responsabilità

[Matrice caso per caso](../evidence/row-33/parity.tsv). Per ciascuno degli 8 casi v1 e 10 v2 le quattro componenti indicano stato, campi, errori e obblighi. Lo scarto zero richiede anche il confronto dei testi ordinati degli errori e degli obblighi, delle destinazioni, dei ruoli, delle etichette, dei verdetti, dei lettori, dei codici e dei percorsi con direzione. La voce lista locale del prototipo non ha IRI di proprietà. MCP ne espone il produttore tramite nativeList e il test separato ne verifica ambito e dipendenza.

* Riferimento Python giro 25 `f286425` tramite gli export congelati. I 26 JSON v1 e 52 v2 sono identici byte per byte alla consegna. Prima di ogni confronto della matrice si verificano le 51 H v2. Il confronto usa gli stessi identificatori sintetici in entrambi i lati, quindi la corrispondenza è l'identità. Nessuna modifica di dati, IRI, testi, decisioni o hash. Il prototipo non viene rieseguito.
* `TestRowPythonParity` prende il modello owner incluso con input e decisioni, verifica il catalogo, passa dal parser Go e da `RowResult.Items(COMPARE)`. Legge i pin delle mappe dal modello privato, esclusi dalla chat. Il calcolo della proposta dagli input e le prove native spettano a 31/32. Per gli esempi positivi e negativi del modello verifica accettazione o motivo. SCHEMA raggruppa gli errori strutturali, i dettagli v1 sono in `esempi/motivi.json`.
* Estensioni OUF separate dal confronto Python includono terna, trasformazioni composte, contenitore decimale, comando di riconciliazione e ricevute. Per bundle, esiti e due lotti è verificata solo H. 32/34 verificano produzione e lettura della busta nativa con publication, mapping ed evidence. 34/35 verificano RAW, KEEP_RAW, grafo, esiti, visibilità e ACK. Le righe N/D indicano il proprietario. La simulazione non produce attestazioni di tali moduli.
* Per rigenerare la matrice dopo review usare `MCP_TEST_ROW_MATRIX=1 go test -count=1 ./internal/analysis -run '^TestRowPythonParity$'`. La modalità ordinaria confronta la matrice salvata e non scrive file.

### Selezione per 32 e 37

[Oggetto di scambio sintetico](../contracts/row-units-synthetic.json) ottenuto da tenant e unitProfileRef dei casi v2 prima e liste in quest'ordine, con la terna completa. H indipendente ricalcolata in Python con chiavi ordinate UTF-16, array stabili, UTF-8 senza spazi e SHA-256 vale `sha256:766163f4473697f8f8709908060c0f4653feb007dbd402abd91e33812f60b6ac`. Questa impronta riguarda l'oggetto units intero. Restano distinti H(source), schemaHash nativo, H della proiezione e ruleHash. La fonte viene risolta da Onboarding sul riferimento firmato. Le cinque proprietà dell'avvio restano quelle di [ROW_MODEL_STATIONS](ROW_MODEL_STATIONS.md).

Per la prova congiunta, iniettare nel processo di test `OUF_ANALYSIS_ROW_MODEL_V2_UNITS` generato da 37 e `OUF_ANALYSIS_ROW_MODEL_V2_UNITS_HASH` pubblicato separatamente da 32 per la stessa selezione sintetica. Eseguire `MCP_TEST_ROW_EXCHANGE=1 go test -count=1 ./internal/analysis -run '^TestRowProfileExchange$'`. L'assenza del riferimento indipendente rende la parità fra moduli non attestata. Nessun fallback in caso di discordanza.

| Prova | v1 e D-129 | v2 isolata | Limite |
|---|---|---|---|
| Flag e ripresa | Base spenta blocca API_SCHEMA. v2 spenta o unità esclusa conserva v1 | Coppia esatta tenant e unità, terna fissata. Scambio CSV/API, alias, duplicati, chiavi extra, spegnimento o deriva bloccati | 32 verifica nuova pratica, fonte, versione ed eleggibilità |
| Avvio e chat | TestRowModelStations/v1 e unselected, TestRowModelAPIStartSwitch | TestRowModelStations/v2 e direct, TestRowModelManagedReview | SDK in memoria, trasporto e autorità simulati |
| Pagine e THS | SEARCH, COMPARE, PROPOSE, VERIFY, attesa limitata | Indice zero, H alternativa e planHash, revisione e offset salvati, nuova chat, rettifica, ritiro del link su DA_RIVEDERE | Un passo per risposta, al massimo 8 campi e 8192 byte inclusa busta nel test SDK. Nessuna approvazione in chat |
| Guasti | Resta il percorso storico, nessuna nuova rotta di riconciliazione v1 | TestRowModelV2CommandEnvelope ricostruisce il checkpoint prima e dopo il timeout. UNKNOWN/PENDING sospendono, REJECTED restituisce codice, conflitto dà IDEMPOTENCY_KEY_REUSE, SUCCEEDED richiede rilettura. TestRowModelStations verifica replay, effetti e revoca | M8 prima di leggere, nessun dispatch API, ITEMS o run nella simulazione. Revoca blocca nuove richieste e riuso del link. Verificare su IAM e Gateway effettivi |
| Arresto e ritorno | Letture, scritture e retry storici predisposti | Transazione fallita, intento unico, riapertura del pool, stato REVOKED e nessuna colonna in coda | D-080 non attestato per entrambe le versioni |

### D-082 per il coordinatore

| Riga matrix-mcp.md | Requisito | Evidenza ripetibile | Da chiudere |
|---|---|---|---|
| 18 | PET-mcp-004 | CI proposta, TestRowModelStations e TestRowModelAPIStartSwitch | Lista e invocazione negativa del candidato in esercizio |
| 26 | PET-mcp-012 | TestRowModelVectors, no-conferma e rettifica in TestRowModelStations | Diniego owner THS senza commit sulla vecchia base |
| 30 | PET-mcp-016 | TestRowModelV2CommandEnvelope, TestRowModelStations e TestRowModelPostgresRestartAndFence | Replay e conflitto con ricevute reali dopo riavvio |
| 87 | PET-mcp-068 | TestRowLoadOffline e campioni per operazione | Contesa, pool, capacità riservata e disponibilità concorrente in esercizio |

## Carico e scambio con Deploy 37

Con lo stesso Go, risorse, seme e profilo, eseguire in una directory d'uscita nuova

```sh
out=$(mktemp -d)
GOMAXPROCS=4 MCP_TEST_ROW_LOAD_OUTPUT="$out" go test -count=1 -v -timeout=5m ./internal/analysis -run '^TestRowLoadOffline$'
go run ./scripts/rowload "$out/v1.json.gz"
go run ./scripts/rowload "$out/v2.json.gz"
go test -count=1 ./scripts/rowload ./internal/analysis/rowload -run Load
```

[Rapporto v1](../evidence/row-33/v1.json) e [rapporto v2](../evidence/row-33/v2.json). Per ogni versione sono presenti [9.000 campioni v1](../evidence/row-33/v1.json.gz) e [9.000 campioni v2](../evidence/row-33/v2.json.gz) compressi. Il test di regressione li rilegge e confronta i risultati salvati.

| Profilo locale | Stato p99 ms | Pagina p99 ms | Decisione p99 ms | ACK durevole | Visibilità |
|---|---:|---:|---:|---|---|
| v1, flag v2 spento | 100,720 | 108,578 | 100,720 | N/D | N/D |
| v2, flag v2 acceso | 100,806 | 103,734 | 100,825 | N/D | N/D |

Profilo station-33, Windows amd64, GOMAXPROCS=4. Base abilitata in entrambi i casi. PCG con seme 33 e numero di processo, RTT simulato per operazione di 80 ms più 0–20 ms uniformi, diviso in andata e ritorno. Cento worker, 3.000 processi logici per versione, 1.000 campi in memoria derivati dal modello prima dopo la verifica. Cento processi di riscaldamento esclusi. La coda di lavoro è senza buffer. Drenaggio dal termine della consegna dei lavori alla fine dell'ultimo worker.

| Versione | Riscaldamento s | Durata s | Completati/s per classe locale | Drenaggio ms | Timeout, errori, 429, incompleti locali |
|---|---:|---:|---:|---:|---|
| v1 | 0,323 | 8,322 | 360,50 | 291,203 | 0, 0, 0, 0 |
| v2 | 0,311 | 8,335 | 359,93 | 292,801 | 0, 0, 0, 0 |

Ogni processo sonda tre precondizioni indipendenti. Il tempo monotono comprende il ritardo simulato, la richiesta, la transizione Go e la serializzazione locale. Per pagina si proiettano tutti i campi con Items e si misura una pagina COMPARE campionata per processo. Per decisione si arriva alla ricevuta locale di PROPOSE, con preparazione dell'intento in v2. Esclusi tempo umano, database, persistenza, SDK, rete reale, IAM e owner. Il limite della busta completa si verifica separatamente con TestRowModelStations. Le misure del riavvio sotto carico, del pool PostgreSQL popolato, della coda esterna, del polling, degli ACK e della visibilità sono assenti. La macchina locale non contiene i relativi produttori. Non estrapolare una prestazione di servizio.

### Prova composta da eseguire in isolamento

37 predispone i DB popolati e ripete spento/acceso con risorse, seme e rete uguali. Identifica un run e una versione per invocazione. Il coordinatore distribuisce un profilo comune come negli esempi, con scope `composed`, tempi effettivi della corsa escluso il riscaldamento, stato del database e descrizione del riavvio. I moduli restituiscono JSON o JSON gzip con lo stesso profile e array samples disgiunti. Eseguire, per ciascuna versione

```sh
go run ./scripts/rowload "$traceMCP" "$traceHandoff" "$traceVisibility"
```

* La chiave è run, version, process (da 1 a processes), class e sequence da zero. Scegliere una sequence per operazione logica, conservandola fra i retry. Usare lo stesso process per il lotto e le sue fasi. Per osservazioni multiple esplicitare anche i campioni mancanti. Una classe priva di osservazioni per un processo conta un incompleto nella prova composta. Profili discordanti, chiavi duplicate e rapporti già aggregati sono rifiutati.
* Un osservatore misura `elapsedNs` sul proprio orologio monotono per l'intero intervallo. Per status e page dalla richiesta alla risposta completa. Per decision dall'invio alla ricevuta. Per ack dall'invio handoff all'ACK durevole. Per visibility dal primo invio lotto alla prima lettura autorizzata, compreso il polling. Includere `pollNs` come ritardo di osservazione misurato dallo stesso osservatore. Se manca è una prova incompleta. Nessuna sottrazione di orologi di host diversi. Se sono disponibili solo segmenti interni, registrare incomplete.
* `outcome` ammette ok, timeout, error, 429, expectedInvisible (solo visibility) e incomplete. Esempio di campione sintetico di formato, esterno alle misure pubblicate, `{"process":1,"sequence":0,"class":"visibility","outcome":"ok","elapsedNs":123000000,"pollNs":3000000}`. Un lotto invalido visibile è un errore funzionale. Duplicazioni e accessi indebiti vanno indagati separatamente dalla latenza.
* Per classe e versione ordinare i soli completati, prendere il rango a base uno ceil(0,99 × N) e convertire da ns a ms. Con N zero il percentile è null. Mai sommare né mediare percentili. Il throughput divide i completati per la durata osservata, inclusa la coda finale. TestLoadRankAndCorrelation copre 101 campioni suddivisi 99+2, mancanti, esiti separati e conflitti.

## Ritorno D-080 predisposto, non attestato

Il riferimento di esercizio registrato in `.github/workflows/predecessor-return.yml` è il commit `1d6252ec6bf84d21a63a065fc90863519783a624`, immagine `sha256:4b0d45e9f1e49c274edb72ccc76de6a1668a9774d06d8d7aec6c09466a7c9820`. L'attualità del digest sul sito resta da confermare con 37. Il predecessore sorgente dt2 è una prova distinta. Nessuna nuova migrazione in questa modifica. Il percorso fissato verifica schema 29 → 31, storia e checksum 1–29 invariati. Conservare manifest_snapshot, profile_analysis e relativi task, idempotency_claim, tool_attempt, audit_event, attempt_admission_context, budget_window e budget_reservation, analysis_batch_mandate, source_api_intent e budget di lettura. 030 aggiunge l'uso del batch, 031 le bozze tabellari. Il candidato usa il JSON profile per il pin e i riferimenti di ripresa.

Solo per CI isolata Linux con immagini già locali e verificate, PostgreSQL 17 e Python 3.12 Alpine del profilo di test. Fornire OLD_IMAGE e NEW_IMAGE come ID immutabili, PREDECESSOR_IMAGE_ID dal registro approvato e RUNNER_TEMP come directory temporanea del job. In aggiunta ai test normali eseguire

```sh
CGO_ENABLED=0 go test -c -o "$RUNNER_TEMP/source-api.test" ./internal/kernel
CGO_ENABLED=0 go test -c -o "$RUNNER_TEMP/row.test" ./internal/adapter/postgres
SOURCE_API_PROBE="$RUNNER_TEMP/source-api.test" ROW_D080_PROBE="$RUNNER_TEMP/row.test" \
ROW_D080_PREDECESSOR="$PREDECESSOR_IMAGE_ID" bash scripts/predecessor_return/run.sh
```

Il banco esistente usa una rete Docker isolata senza uscita, identità sintetiche e configurazione equivalente tra i due server. Avvia il predecessore, popola lo storico, applica le migrazioni additive, legge e scrive con il candidato. Chiude il server candidato agli avvii. Il solo processo di prova candidato scrive v2 sul medesimo DB, provoca un rollback della transazione prima del commit, verifica un solo intento per PROJECT e uno per PROPOSE dopo commit, riapre il pool, ripete e altera la decisione, nega lo scrittore tardivo e revoca il mandato. La sonda termina prima del riavvio dell'immagine esatta. Il test ricontrolla diniego al soggetto storico, stato revocato, assenza di colonne eseguibili, storia SQL, letture, scritture e retry v1. Non prova l'equivalenza dell'IAM esterno. Le prove PostgreSQL dedicate si eseguono con MCP_TEST_DATABASE_URL del solo DB usa e getta e `go test -count=1 -v ./internal/adapter/postgres -run '^TestRowModelPostgres'`.

Attivare v2 solo sulle nuove pratiche selezionate dopo verifica di lettori, IAM, M8, rotte e parità delle regole. Per il ritorno chiudere gli avvii, mantenere revoche e ACK, drenare o isolare pratiche API e CSV, mandati, intenti, code e scrittori tardivi. Spegnere il profilo e riavviare solo nel contesto autorizzato. Il banco copre l'isolamento API e la regressione storica. Restano da qualificare il salto effettivo, i CSV in corso e gli altri moduli. Nessun SQL inverso, ripristino da backup o dichiarazione rollbackCompatible. Nessuna modifica ai workflow.
