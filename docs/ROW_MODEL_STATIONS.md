# Stazioni MCP su ouf.row-model.v1 e v2

Sprint 05, prima fetta D-135. Il [contratto](../contracts/ouf.row-model.v1/CONTRATTO.md) definisce la fotografia di dominio. Il [registro D-065](../internal/analysis/CONFIGURATION.md) descrive l'abilitazione. Il manifest di base e lo stato di pubblicazione delle capability restano quelli del rilascio. Il profilo opzionale viene composto da `manifest.Load` prima del calcolo del checksum. Una modifica del profilo richiede la rigenerazione delle compatibilità con `go generate ./internal/manifest`.

## Avvio firmato, ondata 1

Dopo la scelta della collezione, `source.api.read` con `view=UNIT`, `practiceRef` e profilo pronto emette un unico passo verso `source.analysis.plan`. L'avvio schema ha esattamente cinque proprietà.

| Proprietà | Vincolo |
|---|---|
| `mode` | `BATCH_V1` |
| `discoveryKind` | `API_SCHEMA` |
| `discoveryVersion` | intero 1 |
| `unitProfileRef` | `profileId`, `profileVersion`, `unitRef=collection:0`, `schemaHash` nativo con prefisso |
| `commandKey` | UUID v4 della richiesta |

Gateway deve firmare insieme i due discriminatori, i quattro campi del riferimento e il contesto M8 esistente. `assetId` è assente nella richiesta e vuoto nel binding. `profileId` e `schemaHash` esterni del binding derivano dal riferimento, con il digest esterno senza prefisso. Vietati `tableDiscoveryVersion` (riservato ai file), descrizioni e campioni del chiamante. Il percorso API storico senza discriminatori resta distinto. Nessuna conversione automatica di una pratica storica.

Authorization e Gateway devono mantenere i due discriminatori in `startBinding` e nella prova privata `ouf.analysis.batch.mandate.v1` per issue ed expire. Restano obbligatori identità HUMAN, delega, scope, prova Gateway, epoca, mandato attivo, versione e scadenza. Nessun dispatch autonomo per questo percorso. Il Gateway media le chiamate interattive a Onboarding con la delega HUMAN e il permesso corrispondente a ogni operazione. Nessuna istanza, nessun accesso diretto al verticale, nessun run.

## Apertura e lettura privata

MCP salva l'avvio con un UUID di modello, il pin del catalogo e l'origine THS. Il mandato resta legato all'ID esadecimale MCP. Dopo la sua attivazione, il client usa l'origine configurata di Gateway e i POST privati sotto `/api/internal/v2/onboarding/row-model`. Solo il coordinatore sceglie la rotta. Il selettore interno non entra nella busta. Le forme pubbliche di `source.api.read` e `source.api.prepare` restano invariate. Gateway produce la ricevuta di delega per Onboarding.

| POST | Capability | Campi in `Arguments` |
|---|---|---|
| `/project` | `ouf.source.api.prepare` | `batchId,analysisId,unitProfileRef,expectedVersion=0` |
| `/read` | `ouf.source.api.read` | `batchId,analysisId,practiceRef,unitProfileRef,contract=ouf.row-model.v1,view=ROW_MODEL` |
| `/propose` | `ouf.source.api.prepare` | `batchId,analysisId,practiceRef,expectedVersion,expectedRevision,basisHash,commandKey,readingHash,reason` |

`analysisId` negli argomenti è l'UUID del modello. `batchId` è l'ID MCP. Onboarding risolve la pratica univoca per soggetto, tenant e profilo. MCP salva il suo UUID `practiceRef` prima della lettura. Il conteggio delle foglie rimane zero fino alla prima fotografia verificata. La risposta di lettura ha un limite di 1 MiB, senza troncamento.

| Risposta owner | Significato |
|---|---|
| `analysisId` | Identificatore MCP esadecimale a 64 caratteri, anche per la ripresa |
| `version,state,next` | Versione evento, stato e indicazione di ripresa. Per PROJECTED, CHANGES_REQUESTED e INVALIDATED MCP offre una nuova lettura, senza riproporre foglie, base o link. Il passo MCP è costruito localmente. |
| `model` | Fotografia chiusa con UUID già assegnato, stesso tenant e tutti e quattro i campi del riferimento nativo |
| `verifiedCatalog` | Versione, publicationSetId e hash della release verificata da Semantic. MCP confronta il digest configurato e i tre valori del modello |
| `evidenceVerified` | Attestazione dell'owner sulle prove native della fotografia corrente. In assenza di un riscontro positivo MCP si ferma |
| `reviewUrl`, `reviewExpiresAt` | Link THS emesso dall'owner per la revisione e scadenza RFC 3339. L'origine deve corrispondere alla configurazione. Il link non viene salvato nel profilo |
| `verifiedReceiptRef` | Riferimento che Onboarding ha verificato su materiale APPROVAL-01…04. Obbligatorio e uguale alla ricevuta di `ATTESA_LOTTO` |

In ATTESA_LOTTO il link deve essere assente. I digest locali controllano il contenuto. Solo i titolari possono verificare il materiale nativo e confermare la proposta. Le prove sintetiche non qualificano le rotte, le firme reali o la custodia THS.

## Conversazione e persistenza

1. La prima fotografia verificata apre SEARCH alla revisione 1. La ricerca `source.analysis.read` con `view=SEARCH` ammette `term` e cerca nei puntatori, nelle descrizioni e negli IRI delle letture pubblicate già presenti nel piano.
2. `view=COMPARE` affianca destinazioni, percorsi orientati e motivi sulle stesse foglie. `alternative` seleziona l'indice dell'alternativa, con default zero. I dati della fonte, la risposta THS e i commenti rimangono in `data`. Le pagine usano `expectedRevision` e l'offset restituito da MCP. Una pagina non rappresentabile blocca l'avanzamento.
3. `source.analysis.decide` accetta `rowAction=PROPOSE` con `analysisId`, `expectedRevision`, `basisHash`, `commandKey`, `readingHash` e `reason`. La scelta è il piano corrente oppure l'impronta opaca dell'alternativa relativa a quella base. MCP invia la scelta a Onboarding con la versione evento letta e la revisione del modello. Per il piano corrente usa `planHash`. Per l'alternativa calcola H canonico di `[basisHash,indice,[[field,alternativa],…]]` seguendo l'ordine delle foglie che hanno quella alternativa. `VERIFY` usa gli stessi identificatori con una nuova chiave, senza scelta o testo. Rilegge le prove dell'owner. L'alternativa richiede riesame THS e non può ereditare la verifica del piano originario.
4. `WAIT_FOR_HUMAN` contiene un riferimento firmato per `ouf.wait` e una scadenza limitata dal link e dal mandato. Ogni osservazione ricontrolla i diritti. In un'altra chat dello stesso ambito basta `source.analysis.read` con `analysisId`. La rettifica deve riferirsi alla base precedente e includere le dipendenze di entrambe le versioni. Il nuovo confronto mostra anche la destinazione precedente. `ATTESA_LOTTO` richiede la conferma sulla candidata n+1, piano e regole invariati rispetto all'ultima verifica, oltre ai quattro obblighi differiti.
5. Le transizioni usano `profile_analysis.profile` in modalità isolata `API_SCHEMA_V1`, la revisione locale come controllo di concorrenza e la revisione owner per i comandi. Ricevuta e stato cambiano nella stessa transazione. Una ripetizione restituisce la ricevuta registrata, con un passo di ripresa se nel frattempo lo stato è cambiato. Una chiave riutilizzata con contenuto diverso produce `IDEMPOTENCY_KEY_REUSE` nell'ambito della capability e dell'identità. Nessuna chiamata owner sotto lock. Nessuna nuova migrazione o coda.

Per entrambe le scritture si riusa `source_api_intent`. La chiave di trasporto del progetto è l'UUID del modello. La proposta usa la `commandKey` ricevuta. Prima di inviarla MCP salva chiave, impronta e versione attesa con controllo di concorrenza. Dopo una risposta riuscita già registrata, la ripresa recupera il riferimento della pratica o il successo della proposta senza un nuovo invio. Una lettura pubblica per chiave non può restituire gli argomenti privati. Restano i budget persistenti della fonte API e la ripresa su richiesta. Un esito di trasporto ambiguo resta sospeso per riconciliazione. Il percorso storico v1 resta invariato.

## Ondata 2 · profilo congiunto

Il [pacchetto sintetico v2](../contracts/ouf.row-model.v2/impronte.json) comprende i tre schemi, il catalogo, gli esempi, i casi e l'intento comune. Nessuna rotta privata entra nel manifest. Gateway appone `X-OUF-Source-Api-Receipt` su rotta, byte e capability nel tratto verso Onboarding. MCP trasmette la delega HUMAN e limita a 65536 byte la busta privata completa.

Il flag v2 va acceso soltanto su un profilo di installazione concordato per le fonti e le versioni abilitate. Onboarding verifica l'associazione univoca alla nuova pratica e la regola della fonte sul riferimento firmato. In avvio MCP non riceve un sourceId. L'avvio firmato resta di cinque campi. Alla creazione MCP fissa `ouf.row-model.v2`, `ouf.mapping-bundle.v1` e `ouf.lot-outcome.v1` nel profilo JSON. La lettura privata invia `contract=ouf.row-model.v2`. Un discriminante diverso, una terna parziale o la disabilitazione del profilo bloccano la pratica. I profili storici privi della terna usano v1.

Le pagine mostrano dichiarazioni, prove, percorso, accesso e letture concorrenti. Per le liste native distinguono la lista con eventuale ambito attestato dalla voce che dipende dal produttore. Per CODELIST espongono la valutazione dichiarata e il pin, senza esportare la definizione della mappa. Semantic verifica i significati e le prove native. La conferma resta in THS. La ripresa con ROW_MODEL segue la pagina salvata. Revisione, vista, filtro, indice e offset devono concordare. La stazione avanza alla fine della pagina conclusiva. In caso di invalidazione la pagina viene ritirata. La rettifica mostra richiesta, campi riesaminati, destinazioni precedenti e collisioni. UNKNOWN deve preservare nodi e foglie.

### Selezione e ricevute v2

Prima di scrivere, MCP confronta il tenant e l'intero riferimento di unità firmato con la [mappa di installazione e la relativa impronta](../internal/analysis/CONFIGURATION.md). Solo una corrispondenza esatta abilita v2. Il profilo resta fissato anche cambiando chat. La disabilitazione o la deriva della regola non consentono di ripetere una scrittura su un altro profilo.

PROJECT e PROPOSE restituiscono esclusivamente `practiceRef,version,state,next` entro 65536 byte. Prima di chiudere l'intento MCP rilegge la stessa pratica con versione almeno pari alla ricevuta, anche dopo SUCCEEDED. La risposta di lettura può arrivare a 1 MiB. Con `DA_RIVEDERE` Onboarding restituisce soltanto `analysisId,version,state,next`. MCP ritira cursore, link e ricevuta corrente anche in `ouf.wait`. Offre una sola rilettura ROW_MODEL costruita localmente. Una nuova verifica sulla stessa base richiede una versione evento superiore e riapre SEARCH da zero. Le ricevute storiche restano nell'audit.

### CSV gestito

La chat conserva gli argomenti esistenti, compreso l'identificatore esadecimale dell'analisi. Per `table:0` abilitata MCP verifica l'avvio firmato, il contesto HUMAN e l'epoca. Dopo l'autorizzazione di `ouf.managed-source.onboarding.review.prepare` su fonte e versione, fissa un UUIDv4 per `onboardingVersionId` nel profilo JSON del batch prima dell'ammissione. Il primo scrittore determina l'UUID anche per i replay. La revisione della scheda tabellare resta indipendente. Il mandato della prima discovery può essere già terminato. La preparazione usa la delega HUMAN corrente e una revoca registrata blocca anche il replay.

Solo gli Arguments privati di `managed.file/review-prepare` aggiungono `rowModelBinding` con `contract=ouf.row-model.v2`, `batchId` e `analysisId` UUID. L'intera busta è limitata a 65536 byte. Gateway firma `X-OUF-Managed-File-Receipt` per `/api/internal/v1/onboarding/managed-file-mcp/review-prepare`. Onboarding verifica la selezione e conserva l'associazione con `practiceRef=onboardingVersionId`. La conferma usa la scheda tabellare esistente. Il comando esclude il CSV e non passa per PROJECT.

### Esito di un comando interrotto

Con il profilo v2, il salvataggio della revisione locale e dell'intento `source_api_intent` avviene in una sola transazione. Prima dell'ammissione una generazione senza tentativi consente il primo invio con la stessa chiave e lo stesso budget. Dopo un tentativo con esito incerto, anche cambiando chat, MCP ricontrolla mandato, identità, epoca e diritti originali. Usa POST `/api/internal/v2/onboarding/row-model/reconcile` con `ouf.source.api.read`. I soli Arguments sono `batchId,analysisId,operation,commandKey,requestHash`. La chiave è l'UUID del modello per PROJECT o quella della proposta per PROPOSE. L'impronta è H di `[operation,Arguments originali]`. Resta distinta dal digest di trasporto e da quello della decisione MCP.

UNKNOWN e PENDING lasciano sospeso l'intento. REJECTED ferma l'operazione. Un conflitto di chiave restituisce IDEMPOTENCY_KEY_REUSE. SUCCEEDED richiede pratica, versione e stato, poi una rilettura autorizzata almeno a quella versione prima di salvare la ripresa. La riconciliazione chiude soltanto una prenotazione restituita della stessa generazione. Le prenotazioni già in recupero restano al recupero nativo. Nessuna attesa in transazione e nessuna nuova migrazione.

### Evidenza e limiti

`TestRowModelV2Vectors` verifica le 51 impronte, i dieci casi e i negativi del modello. Il caso liste CSV esercita il lettore e la proiezione delle pagine. Il percorso API rifiuta CSV. D-129 e gli avvii file restano separati. `TestRowModelStations/v2` usa il trasporto SDK in memoria con Gateway e Onboarding simulati. `TestRowModelPostgresRestartAndFence` richiede il database di prova. `BenchmarkRowModelV2Compare` misura validazione, preparazione e serializzazione delle foglie di prima, senza trasporto.

Prima di un ritorno D-080 fermare gli avvii, drenare o isolare le pratiche v2 e gli intenti ancora aperti e mantenere il profilo spento. Un predecessore ignora la nuova terna nel profilo JSON. La qualifica su database popolato, le prove IAM e Gateway reali, i due client e la latenza end-to-end restano verifiche di integrazione.

## Ondata 4 · ripresa periodica C6

`OUF_ANALYSIS_ROW_MODEL_PERIODIC_ENABLED` è spento se assente o diverso da `true`. Richiede entrambi i flag del modello, la mappa tenant/unità v2 e la relativa impronta. La lettura privata con mandato, epoca, prova del modello e identità correnti abilita il passaggio da `ATTESA_LOTTO` a `source.api.read(OPEN)` per la pratica verificata. Quando manca il riferimento, la scelta tra le pratiche autorizzate è esplicita, anche con titoli uguali. CSV e v1 conservano la conclusione precedente. La mappa MCP limita le unità ammesse. Onboarding e Ingestion restano responsabili dei controlli correnti sulla pratica, del trasporto PULL e dello snapshot completo.

La revisione della configurazione e la conferma del tempo zero sono decisioni THS distinte. L'attesa rilegge OPEN con la stessa delega e scade al termine firmato. In caso di modifica, il riepilogo è riletto prima di un'altra revisione. Nel passo di cadenza si usa la chiave offerta e si conserva la stessa chiave per gli stessi argomenti. La correzione dopo quota respinta richiede un nuovo intervallo e una nuova chiave. Onboarding convalida la durata ISO 8601 di 60–2678400 secondi interi e rilegge retention, quota e SCHEMA.

Il primo stato può riferirsi alla sola pubblicazione. Il polling mantiene la scadenza più vicina e fissa il `runId` quando appare. Il tempo zero completo richiede posizione e handoff UDP espliciti, insieme al checkpoint del risultato correlato al run. La lettura periodica parte da fonte, collezione e pubblicazione. Se è in corso, il passo successivo usa status con fonte e run. Il completamento periodico richiede il definitivo esplicito e il checkpoint del run restituito nella stessa osservazione autorizzata. La vista di recupero con avviso conserva la sua semantica. Il passaggio usa capability e controlli IAM esistenti senza dispatch autonomo, assensi o permessi impliciti.

La revisione API rilegge il modello con il mandato corrente e verifica la fonte e la terna del batch prima del comando. Non crea il binding CSV. Dopo una richiesta di modifiche, SUMMARY rilegge la stessa revisione con le prove correnti, senza avanzare il cursore. La scelta di cadenza contiene i selettori verificati e la chiave offerta. Resta da indicare `pollInterval`.

Per una lettura periodica autonoma occorre l’unità verificabile nella risposta autorizzata. Il solo identificatore della pubblicazione non abilita la regia. Nel polling firmato di status, se Ingestion omette l’unità, MCP recupera quella della continuazione solo dopo il confronto di tenant, pubblicazione, fase e run. Un indicatore di recupero discordante blocca la continuazione. Un riferimento al tempo zero già scaduto consente di proporre OPEN su richiesta dell’utente, senza invio automatico.

Limite osservato nella prova SDK di scadenza durante la chiamata. Se la finestra termina dopo l’ammissione a `ouf.wait`, il gestore comune del polling restituisce ancora il blocco per l’operatore. La pratica resta ferma. La prova `TestPeriodicResumeRowNextSDK/B7Expired` copre il riferimento già scaduto all’ingresso.

### Registro MCP D-065

| Tipo | Contenuto | Segreti | Cattura | Ripristino |
|---|---|---|---|---|
| Variabile di installazione | `OUF_ANALYSIS_ROW_MODEL_PERIODIC_ENABLED`, booleano logico con default spento. Si riusa la selezione v2 con impronta indipendente. | No | Registrare il valore nel profilo versionato con le regole selezionate. | Ripartire spenti e verificare la selezione, le capability pubblicate e i controlli dei titolari prima di riattivare. |
| Riferimento cifrato di `ouf.wait` | Impronta dei selettori della revisione o della pubblicazione e, per il polling periodico, unità selezionata. Il riferimento è autenticato per utente, tenant e versione. | Nessun nuovo segreto. Riusa la chiave di attesa esistente. | Nessun nuovo archivio. Il riferimento scade e viaggia nella risposta autorizzata. | Rileggere la pratica con identità corrente. I precedenti riferimenti di polling periodico privi dell’unità non sono riutilizzabili. |

Nessun nuovo archivio persistente, binding Gateway o migrazione SQL. Il controllo D-080 su migrazioni e scritture candidate non si applica al delta. Restano da qualificare la composizione con 59, 62 e 68, le prove di esercizio e il banco reale.

## Matrice PET D-082

| Requisito | Evidenza locale | Da qualificare |
|---|---|---|
| MCP 1.4, separazione HUMAN e THS, D-071 e D-081 | `TestRowModelStations` e `TestRowModelGatewayRoutes` coprono POST privati, confronto sede/ente, proposta, revoca, nuova chat, rettifica e conferma superata | Ricevute native, decisione THS e propagazione della proposta fra moduli |
| Matrix 1.7, autorizzazione e mandato per analisi | `TestRowModelAPIStartSwitch`, `TestRowModelStations` e test di costruzione dei passi owner | Firma Gateway, policy Authorization, rinnovo e revoca in esercizio |
| D-085, limiti e ripresa | Test SDK in memoria, 8 campi e 8192 byte inclusa la busta, attesa firmata, interruzione dopo i due comandi e replay | PostgreSQL popolato, concorrenza fra repliche, indisponibilità prolungata, due client reali |
| D-135, profilo e impronte | `TestRowModelVectors`, `TestRowModelCanonical` e `valida.py` sui vettori sintetici | E2E e banco cieco. Le prove CSV e grafo usano l'oracolo offline del contratto |
| PET-mcp-004 | `TestPeriodicResumeSeparateTHSDecisions`, `TestPeriodicResumeRowNextSDK` e `TestSourceAPIContract` verificano attese distinte e letture con capability esistenti | Dinieghi del candidato con IAM e THS reali |
| PET-mcp-012 | `TestPeriodicResumeSeparateTHSDecisions` rifiuta utente, unità e versione discordanti. `TestPeriodicResumeSourceAPINativeEvidence` scarta esiti non correlati | Conferma superata presso l'owner e assenza di commit |
| PET-mcp-016 | `TestPeriodicResumeSourceAPIQuotaKey` e `TestPeriodicResumeRowNextSDK/B2` verificano il cambio di chiave e le alternative pubblicate. `TestSourceAPIIntentRecovery` esercita la riconciliazione se collegato al DB sintetico | Replay identico con ricevuta durevole e conflitto su richiesta modificata |
| PET-mcp-068 | `TestPeriodicResumeLateRunAndPeriodicRead` e `TestPeriodicResumeSourceAPINativeEvidence` verificano la finestra limitata e le osservazioni non utilizzabili | Misura di contesa, pool e disponibilità delle richieste indipendenti in esercizio |

Selezione CI da eseguire sul candidato con il Go fissato nel repository, `GOPROXY=off GOTOOLCHAIN=local go test ./... -run 'PeriodicResume|RowNext|SourceAPI'`. La fixture `internal/nextstep/testdata/periodic-resume-c8.json` contiene solo gli argomenti e la ricevuta sintetici, con impronte C8 verificate. Queste prove non chiudono i requisiti PET di integrazione o esercizio.

Spegnere il profilo prima del ritorno e isolare le pratiche nuove. Per l’ondata 1 il predecessore sorgente è `771a072dec0ededea86264996b42771a2a6c41be`. Restano invariati gli archivi e il riferimento di scrittura CSV. I test locali non costituiscono una prova di ritorno dell'immagine, di conformità ufficiale o di rilascio.
