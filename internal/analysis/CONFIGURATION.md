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

## D-065 · stazioni API su ouf.row-model.v1 e v2

| Parametro | Default | Uso |
|---|---|---|
| `OUF_ANALYSIS_ROW_MODEL_ENABLED` | `false` | Solo `true` abilita le nuove forme del manifest e l'avvio `API_SCHEMA` versione 1 su `collection:0`. Impostazione di avvio uguale su tutte le repliche. |
| `OUF_ANALYSIS_ROW_MODEL_V2_ENABLED` | `false` | Richiede anche `OUF_ANALYSIS_ROW_MODEL_ENABLED`. Solo per nuove pratiche API e CSV gestiti delle unità abilitate, dopo la qualifica dei lettori e delle rotte. Spegnerlo sospende le pratiche v2. Per i CSV serve anche `OUF_ANALYSIS_FILE_UNIT_BATCH_ENABLED`. |
| `OUF_ANALYSIS_ROW_MODEL_V2_UNITS` | assente | Oggetto JSON con il solo array ordinato `units`. Ogni elemento contiene `tenant`, `unitProfileRef` integrale e `contracts` con `model=ouf.row-model.v2`, `bundle=ouf.mapping-bundle.v1`, `outcome=ouf.lot-outcome.v1`. |
| `OUF_ANALYSIS_ROW_MODEL_V2_UNITS_HASH` | assente | H canonica dell'intero oggetto, con prefisso `sha256:`, fornita indipendentemente dal profilo concordato con Onboarding. |
| `OUF_ANALYSIS_TABLE_CATALOG_HASH` | assente | Pin SHA-256 della release verificata da Semantic, 64 cifre esadecimali minuscole con prefisso `sha256:` facoltativo. Riutilizza il parametro delle tabelle. |
| `OUF_MCP_TABLE_REVIEW_ENABLED` | `false` | Impostare a `true` solo se la pagina `/trusted-human/table-review/` e i relativi servizi sono attivi. Non condiziona la revisione CSV V2. |
| `MCP_TABLE_REVIEW_ORIGIN` | assente | Origine HTTPS autorizzata per i link THS emessi da Onboarding, senza percorso, credenziali, query o frammento. |
| `publishedDataUrl` nella proiezione `ROW_MODEL` | assente | Campo facoltativo di Onboarding, governato da `ouf.onboarding.published-data.enabled`. Nessun interruttore MCP. Richiede l’origine `MCP_TABLE_REVIEW_ORIGIN` già configurata. Solo per la risposta corrente, escluso da registri e checkpoint. [Comportamento e limiti](../../docs/csv-published-data.md). |
| `MCP_OPEN_DATA_PUBLIC_BASE_URL` | assente | Base HTTPS pubblica di UDP, incluso il prefisso configurato, senza query o frammento. Se manca, il chatbot non riceve le istruzioni sui dati aperti. Se manca o non corrisponde a quello di UDP, l’indirizzo pubblico non si mostra, resta la pagina di gestione e la pratica prosegue. |
| `openData` | assente | Proiezione corrente di Onboarding. Stati OFF, ACTIVE, HELD e STOPPED, conteggi interi non negativi, pagina pubblica sotto la base e pagina di gestione della pratica su `MCP_TABLE_REVIEW_ORIGIN`. Nessun salvataggio nel checkpoint. La pagina di gestione deve appartenere alla pratica. Un riepilogo fuori contratto mette in attesa la lettura. I conteggi `excludedByPerson`, `excludedByRule` e `toDecide` descrivono la pubblicazione su internet. Se mancano, restano sconosciuti. In HELD il file può essere quello precedente. Un indirizzo pubblico esterno alla base viene omesso con il solo nome del campo nel log `CSV_OPEN_DATA_IGNORED`. L'invito a pubblicare vale una volta per persona e pratica: il database ne conserva solo l’impronta. Se non risponde, si mostra solo la pagina di gestione. |
| `visibilityUrl`, `publicColumns`, `closedByOther` | assenti | Proiezione corrente di Onboarding. Stessa origine e pagina di `publishedDataUrl`. Numero da zero alle colonne caricate. Data UTC facoltativa della chiusura da segnalare, mostrata nel fuso di `OUF_DISPLAY_TIME_ZONE`. Nessun valore salvato nel checkpoint. |
| `OUF_DISPLAY_TIME_ZONE` | `Europe/Rome` | Nome IANA del fuso di date e ore mostrate in chat. Vuoto equivale al valore di serie. Un nome sconosciuto o `Local` ferma l’avvio con un errore. Uguale su tutte le repliche. |
| `OUF_ANALYSIS_BATCH_PAGE_BYTES` | 8192 | 4096–8192 byte per risultato MCP completo. Fino a otto campi per pagina. |

L'installazione estrae dalle regole Onboarding le unità ammesse per MCP, nello stesso ordine su ogni replica. Prima dell'apertura confrontare H con l'impronta di questa estrazione. L'impronta locale da sola non dimostra lo stato del servizio remoto. Con v2 acceso, configurazione assente, duplicati, membri ignoti o impronta discordante fermano la selezione. Una mappa valida con `{"units":[]}` lascia tutte le nuove pratiche su v1. La chiave comprende tenant, `profileId`, `profileVersion`, `unitRef` e `schemaHash` firmati. Sono ammessi solo `collection:0` e `table:0`. L'impronta della proiezione può essere diversa. Una discordanza con il profilo fissato sospende l'operazione.

Per API servono la pubblicazione e gli scope di `ouf.source.api.prepare` e `ouf.source.api.read`, i binding e il mandato M8 attivo. I POST privati usano l'origine Gateway configurata per il trasporto MCP. Onboarding verifica che la pratica sia nuova e la fonte compatibile. Le richieste di lettura ammettono una risposta completa fino a 1 MiB. Il flag non concede permessi e non attiva la lettura delle istanze. Se mancano pin, origine o prove, la pratica si ferma. Valgono i limiti di `ouf.wait` e la prima scadenza fra link THS e mandato. Non attivare in esercizio prima dell'allineamento descritto nel [contratto di raccordo e nella matrice D-082](../../docs/ROW_MODEL_STATIONS.md).


## D-065 · Qualifica offline delle stazioni

[Comandi, significato dei campioni e limiti della prova](../../docs/ROW_MODEL_QUALIFICATION.md). Nessun nuovo archivio di esercizio, nessuna nuova configurazione del server. I test opzionali sono spenti se i parametri sono assenti. Usare esclusivamente il profilo sintetico.

| Nome | Tipo e contenuto | Segreti | Cattura | Ripristino |
|---|---|---|---|---|
| OUF_ANALYSIS_ROW_MODEL_V2_UNITS, OUF_ANALYSIS_ROW_MODEL_V2_UNITS_HASH | JSON e stringa SHA-256 già registrati sopra | Nessuno, configurazione di installazione riservata | Conservare la coppia con versione delle regole 32/37 e ordine approvato | A profilo spento verificare H indipendente e ripristinare insieme sulle repliche. Non riassegnare le pratiche |
| contracts/row-units-synthetic.json | JSON di due unità sintetiche ordinate | No | Versionato nel repository | Riprendere la stessa revisione e verificare TestRowProfileReference |
| MCP_TEST_ROW_EXCHANGE | Stringa 1, abilita il controllo della coppia sintetica esterna | No | Profilo del job | Reiniettare con le due fixture 32/37 |
| MCP_TEST_ROW_MATRIX, evidence/row-33/parity.tsv | Stringa 1 di rigenerazione e tabella UTF-8 di confronto | No | Versionare il TSV con il codice e i contratti immutati | Recuperare dal repository e confrontare con TestRowPythonParity |
| MCP_TEST_ROW_LOAD_OUTPUT | Percorso della directory temporanea vuota del job di carico | No | Parametro locale del job | Predisporre una nuova directory, nessuna sovrascrittura dei campioni |
| evidence/row-33/v1.json.gz, v2.json.gz e input posizionali di scripts/rowload | JSON grezzo anche gzip, profilo, correlazioni sintetiche, esiti, tempi monotoni in ns | No | Salvare integralmente per corsa, profilo e versione | Recuperare gli originali e verificare decompressione e TestLoadPublishedReports. Una nuova misura può avere tempi diversi |
| evidence/row-33/v1.json, v2.json | Rapporti JSON per classe, conteggi, p99, throughput, lacune | No | Salvare con i campioni e il seme | Rigenerare con scripts/rowload dai campioni corrispondenti |
| ROW_D080_PREDECESSOR, ROW_D080_PROBE, MCP_TEST_ROW_D080 | Digest approvato, percorso del binario di test PostgreSQL e selettore interno 1 | No | Metadati della prova isolata, digest e revisione del candidato | Verificare immagine e digest, ricompilare la sonda dalla stessa revisione, eseguire il banco su DB usa e getta |
| DB temporaneo D-080 | PostgreSQL già previsto dal banco, storico sintetico e profili, intenti, mandati e ricevute | Solo fixture senza credenziali reali | Conservare il risultato del test senza DSN o argomenti | Ricostruire da zero per un nuovo test. Nello stesso test il predecessore riapre il medesimo DB senza ripristino |
