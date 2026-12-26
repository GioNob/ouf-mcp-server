# Tentativi MCP per le tabelle CSV

## Censimento dei punti di scelta in 105-i

| Percorso | Chiamanti e scelta da governare |
|---|---|
| Apertura | `StartBatch`, `readOwnedProfilePage`, `issueBatchMandate` e ramo BatchMode di `kernel/profile_analysis.go` propagano l'attesa. `openCSVCommand`, `csvAttempt` e `openCSV` riaprono il tentativo, attendono, fermano o leggono la pratica. |
| Registro | `orchestration.Service.Call` registra rifiuto, consegna incerta e limite temporale. `postgres.Store.Reserve` restituisce il tentativo salvato. `ObserveOwner`, `GatewayClient.Execute`, `batchNetworkFailure` e `tokenFor` forniscono i fatti di trasporto. |
| Mandato | `ClaimBatchMandateControl` acquisisce solo controlli scaduti. `issueBatchMandate` e `runMandateControl` salvano la decisione con `FinishBatchMandateControl` sotto lo stesso vincolo di acquisizione. `checkBatchMandate`, `dispatchMandate`, `mandateFailure` e `delay` applicano pausa o arresto. |
| Scoperta differita | `tableWork`, `tableFailure`, `tableRetry` trattano verifica del mandato, letture e ripetizione dell'assessment. |
| Pratica | `CSVStep` controlla la scadenza, verifica il mandato, legge pin, verifica e stato. `deliverCSV` controlla la proposta, riapre l'ammissione, riconcilia o ripete. `CSVLoaded` prova, senza salvare, che il caricamento è finito quando la ricerca non può leggerlo. `CSVRevision.pause` e `checkDeadline` applicano il budget. |
| Revisione differita | `runTableReviewEffect`, `tableReviewRequest`, `finishTableReviewFailure` e `executeTableReview` gestiscono invio, ripresa, lettura della ricevuta e stop. |
| Semantic interattivo | `semanticAttempt`, `AssessTableTarget`, `AdoptTableAssessment`, `ReconcileTableAdoption` e `kernel.registerTableAssess` gestiscono ammissioni, attesa, diagnosi e ricevuta. `kernel.adoptTableAssessment` prende il vincolo con `BeginTableAdoption` e decide se chiamare `FinishTableAdoption`. |
| Manutenzione | `internal/recovery/service.go` applica la prova del titolare, attende o sospende il recupero. |

Il perimetro comprende le tabelle CSV e i rami XLSX condivisi. I protocolli autonomi delle decisioni per colonna (`decisionEffect`), di discovery senza bozza tabellare (`kernel/discovery_adoption.go`), di Source API e del modello di riga v1 hanno registri e contratti distinti.

## Attese verificate in 523b e 523c

In 523b mancava la prova sul destinatario. In 523c la lettura del codice di Onboarding e Semantic ha identificato i casi in cui lo stesso comando recupera il risultato o completa lo stesso lavoro. [repeatCSV](../internal/analysis/csv_receipt.go) li elenca esplicitamente. Per gli altri comandi la ripetizione come lettura è disabilitata.

| Comando | Identità e prova del destinatario |
|---|---|
| Apertura CSV | [openCSV](../internal/analysis/csv_owner.go) usa la stessa chiave nel corpo e nell'invocazione, derivata da tenant, asset e profilo. Con lettori tipizzati include anche contratto, batch, modello e revisione iniziale. `RowCsvPractice.java` (464–477, 541–603) confronta chiave e argomenti, restituisce la stessa pratica o completa il collegamento al catalogo. |
| Ricerca di colonna | `csvRemote` genera `batch:` e il digest di versione, analisi, classe, ordinale e riformulazioni. `DiscoveryJobService.java` (32–67) restituisce lo stesso `requestId` e lo stato corrente. |
| Classi di riga | `TableDiscoveryApi.java` (32–37) e `DiscoveryAssessmentService.java` (88–105) ricalcolano la risposta senza effetti. |
| Valutazione con pin | `DiscoveryAssessmentService.java` (310–378, 496) vincola la ricevuta al contenuto. MCP conserva revisione e impronta di argomenti e contesto. Per le colonne tipizzate usa `ReaderRevision`. Senza pin Semantic genera un nuovo UUID (223–232), quindi resta la scala dei guasti. |

Dopo un invio senza risposta, se la decisione ammette l'attesa, la pausa locale iniziale è di 5–6 secondi. Per l'apertura e la valutazione interattive la finestra di ammissione limita gli invii successivi a circa uno al minuto. Una finestra chiusa o un'ammissione ancora in corso rinvia il controllo senza consumare tentativi né far crescere la pausa. La base di `lookPause` cresce del 50% a ogni risposta persa consecutiva. Il tetto locale di 15 minuti include il jitter. Restano vincolanti `Retry-After`, scadenza originale e mandato. Una risposta HTTP, compresi 503 `ROW_PIN_PENDING`, 408 e 425, segue la classificazione ordinaria. Un 409 resta un rifiuto. Una credenziale in attesa o una lease attiva non autorizzano un nuovo invio.

[openCSVCommand](../internal/analysis/csv_owner.go) e [semanticAttempt](../internal/analysis/table_review_effect.go) ricostruiscono dalle ammissioni le letture consecutive e quelle esenti dal limite di 128 tentativi. Il registro conserva l'ora di ripresa e verifica l'impronta. Solo la chiave locale cambia per ogni nuova ammissione. Il cursore della valutazione per colonna salva anche i due contatori quando riparte direttamente dall'ultima ammissione.

[tableWork](../internal/analysis/table_worker.go) salva `replyLooks` e `replyDigest` con la scadenza della fase, verifica il mandato e blocca una domanda cambiata. Il checkpoint restituisce il tentativo prenotato per un invio senza risposta. Il limite separato degli invii al fornitore resta attivo. Un arresto prima del checkpoint conserva la prenotazione.

Le [prove locali](../internal/analysis/csv_repeat_test.go) simulano titolari e registro. La verifica del codice dei destinatari non copre cancellazione forzata delle registrazioni né prove multiprocesso reali.

## Esecuzione e riavvio

Per una proposta, il checkpoint salva lo stato e l'ora di ripresa anche quando la finestra è piena. `Attempts` registra il passo che `CanAdvance` verifica al salvataggio. `AdmissionWaits` conta le pause di ammissione incluse in quel totale e vale zero nei checkpoint precedenti. Il budget usa la differenza, anche alla ripresa e nel passaggio al giornale dei termini. La pausa lascia invariato `ConsecutiveFailures`. Se la finestra ha impedito l'invio, la proposta torna a `PREPARED` e riutilizza lo stesso numero di ammissione. Se l'esito resta incerto, la prenotazione rimane aperta. `WindowEnd` vale quanto `Due` solo se l'ultima pausa è della finestra: soltanto allora, e prima dell'invio, la chat dice che MCP ha raggiunto il suo limite e a che ora riprende.

Nella revisione differita delle tabelle (`runTableReviewEffect`) e nella raccolta dei termini CSV (`csvTermsStep`), dopo un invio senza risposta la prima lettura della ricevuta attende 5 secondi con jitter. Le successive usano `lookPause` senza spendere tentativi. Il checkpoint conserva il numero di letture e `ResendAt` anche al riavvio. Una ricevuta negativa prima di quella data lascia aperto lo stesso invio. Solo una prova di mancato effetto alla scadenza consente una nuova ammissione con la stessa chiave. Le risposte di guasto e i reinvii seguono la scala dei guasti. Restano validi `Retry-After`, mandato e limite temporale.

`orchestration.Decision` nasce nella macchina dei tentativi. Il valore zero è invalido. `Uncertain` conserva il dubbio sulla consegna. Ogni azione `Wait` porta un motivo e una scadenza futura. `Diagnosis` alimenta la chat. Lo stop annulla la programmazione e può coesistere con un invio incerto. Il kernel applica `HoldBinding` anche in quel caso.

Il primo invio del mandato acquisisce il controllo alla creazione del record. I 65 secondi coprono l'interruzione prima del salvataggio. Una risposta sostituisce quel termine con la scadenza decisa oppure lascia il mandato in `HELD` senza controllo automatico. Una nuova acquisizione invalida la scrittura precedente.

Per un avvio CSV v2 ancora `PENDING`, la scadenza salvata da `prepare` limita l'emissione. Entro le 24 ore originarie e i 128 tentativi, il lavoratore può ancora registrare un mandato già concesso. Dopo la scadenza anche la ripresa interattiva consulta soltanto la ricevuta. `ReadStartReceipt` usa la rotta M8 `issue` con la chiave originale e senza `startProof`. Gli avvii storici privi della scadenza di avvio conservano il limite originario.

Il database prenota il tentativo prima della chiamata, anche per la consultazione immediata dopo un'emissione incerta. Solo il 403 `HUMAN_PROOF_REQUIRED` della consultazione consente di restituire quel tentativo, nello stesso aggiornamento che verifica il fence e salva l'esito. Se l'avvio è scaduto la pratica passa in `HELD`. Altrimenti il lavoratore lascia la pratica alla persona con `AwaitProof`. Restano validi il costo e l'eventuale attesa dell'emissione. Un'interruzione prima del salvataggio conserva la prenotazione. Un guasto transitorio rispetta `Retry-After` anche quando l'attesa supera la scadenza dell'avvio.

Per ogni colonna CSV v2, `attempts` conta anche gli invii riusciti. Solo `consecutiveFailures` determina il gradino del ritardo locale. Un guasto transitorio nella verifica del mandato o nell'invio incrementa il contatore. Le ripetizioni sicure dopo una risposta persa mantengono il gradino precedente. Il primo invio riuscito lo azzera, anche quando lo stato della ricerca è ancora `RUNNING`. Nei checkpoint precedenti il campo assente vale zero.

Per `assess` e `adopt` anche il controllo del mandato e la lettura del pin possono produrre `ouf.wait`. Il riferimento firmato conserva il limite della finestra di ammissione e, per un'adozione ancora vincolata, almeno la fine della lease. Dopo la riconciliazione di `PROPOSE` la macchina rilegge l'orologio prima di autorizzare il nuovo invio.

Con una bozza già vincolata `ResolveTableAdoption` consulta le ammissioni in ordine con `LookupOnly`. La chiave, il soggetto e l'impronta devono corrispondere. La consultazione non crea un tentativo e non invia il comando. Un rifiuto IAM salvato libera il vincolo anche dopo l'interruzione del processo. Un 503 con finestra illeggibile conserva il vincolo anche dopo il passaggio da `RUNNING` a `UNKNOWN`. Solo `ReadReceipt` autorizza la lettura. Il worker differito applica la stessa scelta.

Gli errori TLS e di configurazione restano permanenti anche se il Gateway indica 502 e fornisce un ritardo. Per la credenziale CSV, `MCP_CSV_GATEWAY_AUDIENCE` identifica il destinatario del Gateway privato per tutti gli scope configurati. Il valore predefinito è `ouf-api-gateway`. La verifica richiede quel valore esatto anche al riuso della credenziale.

La [matrice condivisa](../internal/testutil/attemptledger/matrix.go) attraversa la tabella, i worker, la proposta e il vincolo del kernel. La variante `Postgres` richiede un database isolato. [TestAttemptDecisionBoundary](../internal/orchestration/attempt_boundary_test.go) controlla i punti di esecuzione e le classificazioni locali nel codice Go.

## Transizioni

La funzione [DecideAttempt](../internal/orchestration/attempt.go) decide usando la stessa osservazione sia in diretta sia al riavvio. [TestAttemptTransitions e TestAttemptBudget](../internal/orchestration/attempt_test.go) coprono la tabella. Lo stato di consegna è distinto dalla fase della pratica.

**K** identifica la richiesta del titolare. Cambiare l'ammissione locale non cambia K, gli argomenti o il contesto. **U** indica che un invio precedente resta senza prova. Durante un'attesa si conserva U. Per una proposta, `DispatchOpen` identifica il tentativo da riaprire e `EarlierUnknown` conserva U prima della prenotazione. Il solo `AttemptID` attesta l'ammissione locale.

**T** è il limite più tardo tra attesa già salvata, indicazione del titolare o dell'emittente e ritardo locale applicabile. Il ritardo cresce da 5 a 15, 60, 300 e 900 secondi con jitter fino al 20%. Il budget resta quello originario, al massimo 128 tentativi e 24 ore, inclusa la durata della chiamata. Il mandato può scadere prima. Un replay non consuma un nuovo invio. La proposta conta anche le pause nel checkpoint. La manutenzione conserva il proprio limite di permanenza in `UNKNOWN`.

| Stato ed evento | Stato successivo | Chiave e azione | Attesa e budget | Chat o esito operativo |
|---|---|---|---|---|
| Mai inviato con certezza o U, riavvio prima di T | In attesa con la stessa consegna | K, restituisci il checkpoint | T invariato, zero tentativi | Attendo la ripresa della proposta. |
| In attesa, T raggiunto | Stato di consegna salvato | K, ricontrolla autorità e mandato | Nessun rinnovo | Riprendo la verifica. |
| Proposta salvata, verifica del mandato temporaneamente indisponibile, anche 503 per orologio | In attesa, conserva U | K, nessun effetto | Salva il massimo T e una pausa | Ho salvato la proposta. |
| Mandato revocato, scaduto o incoerente | Rifiutato definitivamente | Nessun invio | Stop | Diagnosi di autorizzazione o versione. |
| Versione dei permessi cambiata fra la lettura e l'invio | Stato salvato, in attesa | K, nessun invio | Almeno 5 secondi | La lettura successiva decide sulla versione nuova, vedi [ripresa](csv-access-resume.md#cambio-della-versione-dei-permessi). |
| Credenziale 400 o 401 | Rifiutato definitivamente, conserva U | K ferma, nessuna lettura della ricevuta | Stop | La credenziale del servizio è stata rifiutata. |
| Credenziale 429, 503 o timeout accertato prima dell'invio | Mai inviato con certezza oppure U, in attesa | K, stessa richiesta dopo T | Un tentativo, conserva T | Attendo la disponibilità del servizio. |
| Ammissione temporaneamente negata o registro con prova di mancato invio | Mai inviato con certezza oppure U | K, riprendi dopo la finestra | Nessun invio aggiuntivo durante la pausa | Attendo la prossima finestra. |
| Titolare 429 | In attesa, conserva U | K, stessa richiesta | Rispetta T, un tentativo | Servizio temporaneamente occupato. |
| XLSX storico, adopt 429 alla ripresa | Rifiuto registrato | K, nessuna nuova ammissione CSV | Nessun nuovo invio | Conserva il codice del titolare. |
| PROPOSE della riga, 409, oppure 400, 413 o 422 senza un codice sul contenuto | `SENT_UNCERTAIN` con `ServiceWait` | K ferma, leggi la ricevuta e poi la pratica | Attesa crescente fino alla scadenza del mandato | In attesa di un servizio, la pratica riparte da sola. |
| Stessa attesa, il titolare ha la proposta | `VERIFYING` | K, nessun nuovo invio | Azzerata | Verifico la proposta. |
| Stessa attesa, nessuna ricevuta e pratica invariata | `PREPARED` | K, un nuovo tentativo di ammissione | Attesa crescente | In attesa di un servizio. |
| Stessa attesa, la pratica è avanzata con un'altra proposta | `HELD` | Nessun nuovo invio | Stop | Conflitto con rilettura della bozza. |
| PROPOSE, 403 del titolare, oppure 409 negli altri percorsi | Sospeso, conserva U | K ferma, stessa diagnosi nel replay | Stop | Conflitto con rilettura della bozza o diniego di accesso. |
| `HELD` di una versione precedente per 409 o errore senza nome, senza `ServiceWait` | `SENT_UNCERTAIN` con `ServiceWait` | K, leggi prima la ricevuta | Attesa crescente | Riprende una sola volta, alla lettura successiva. |
| Database di MCP: conflitto, stallo, risorse esaurite, blocco, avvio, arresto o connessione assente | Stato salvato, in attesa | Stessa chiave | Attesa crescente, oltre il limite di 24 ore finché vale il mandato | In attesa di un servizio. |
| Database di MCP: connessione persa durante la registrazione | Stesso tentativo ancora aperto | Prima la ricevuta, poi la stessa chiave | Attesa crescente, nessun invio | In attesa di un servizio. |
| Errore interno senza nome | Stato salvato, in attesa | Stessa chiave, tipo dell'errore nei registri | Attesa crescente fino alla scadenza della pratica | In attesa di un servizio. |
| Apertura CSV, M8 503 per orologio | In attesa | Stesso comando e stessa chiave | Almeno 5 secondi, rispetta T | CSV_OPENING_WAIT. |
| Apertura CSV, ricerca con chiave `batch:`, classi o assess con pin inviati senza risposta | Esito ignoto | K, stesso corpo e contesto | `lookPause`, zero tentativi | Controllo l'esito della richiesta. |
| Altri casi di titolare indisponibile dopo l'invio, risposta interrotta o timeout | Inviato con esito ignoto | K, riconcilia la proposta se già legata al lotto, ripeti assess senza pin, leggi la ricevuta per adopt | T, un tentativo | Controllo l'esito della richiesta. |
| PROPOSE inviata, nessuna risposta entro il tempo di MCP | `SENT_UNCERTAIN` con `Looks` e `ResendAt` | K ferma, rilegge solo la ricevuta. Il primo passo dopo la fine del tentativo la legge subito | Letture dopo 5 secondi, poi una volta e mezza ogni volta, al massimo 15 minuti, senza spendere tentativi. Il nuovo invio aspetta `ResendAt`, sulla scala dei guasti | Controllo l'esito della richiesta. |
| PROPOSE, 400, 413 o 422 con un codice sul contenuto, anche `CSV_REQUEST_SHAPE_REJECTED` nel replay, senza U | Rifiutato prima dell'effetto, codice e scelte conservati | Correzione con nuova chiave, stessa revisione del titolare | Tentativo chiuso | Rileggo la bozza per correggerla. |
| PROPOSE, 422 `SEM_ASSESS_BINDING_STALE` senza U, oppure pratica `STALE` con lo stesso motivo e pin invariato | `REJECTED_BEFORE_EFFECT` o `STALE` con un nuovo giornale dei termini, nello stesso checkpoint | Nuova chiave dalla proposta superata, nuova verifica di tutte le colonne, stesse scelte | La prima ripetizione parte subito, le successive attendono sempre di più fino alla scadenza del mandato | Ricontrollo le colonne con i permessi aggiornati. |
| Pratica `HELD` con `next.action` `POLL` | `HELD` con la causa dichiarata | Rileggi la pratica | Attesa crescente fino alla scadenza del mandato | Che cosa si attende. |
| Pratica `HELD` con `next.action` `BLOCKED` | `HELD` con il motivo del fermo | Nessuna azione automatica, ogni lettura chiede lo stato alla pratica | Nessuna attesa e nessun tentativo | Il motivo e le alternative praticabili. |
| Stesso rifiuto con U, oppure 422 generico | Esito ignoto conservato, sospeso | K bloccata, nessuna correzione automatica | Stop | Esito da verificare. |
| Rotta inattiva o rifiuto definitivo, anche `FAILED` senza corpo | Rifiutato definitivamente, conserva U | Nessun nuovo invio o lettura automatica | Stop | Operazione inattiva o diagnosi del rifiuto. |
| Registro `ADMITTED` o `RUNNING` | Ancora in corso | K, riapri la stessa ammissione | T o intervallo di controllo, zero nuovi invii | Attendo il tentativo in corso. |
| Replay `FAILED` transitorio senza corpo o errore del registro `UNKNOWN` dopo la scadenza | Ripresa della consegna salvata | K, nuova ammissione per assess, per adopt incerto solo ricevuta | Una nuova ammissione entro il budget residuo | Riprendo la stessa richiesta. |
| Risposta riuscita o replay riuscito con corpo | Riuscito dopo validazione | K, verifica identità e prove | Nessun rinnovo della ricevuta | Mostra l'esito verificato. |
| Replay `SUCCEEDED` senza corpo | Riuscito nel registro, prova da recuperare | K, assess ripete la richiesta, adopt legge la ricevuta, PROPOSE riprende la consegna | T e budget residuo | Recupero la ricevuta. |
| Attesa non verificabile o budget esaurito | Sospeso, conserva la consegna | Nessun automatismo | Stop, nessun azzeramento al riavvio | Serve una verifica dell'operatore. |
| Manutenzione, prova correlata `SUCCEEDED`, `FAILED` o `NOT_DISPATCHED` | Riuscito, rifiutato o mai inviato | Nessun nuovo comando | Registra prova e costi | Audit del titolare. |
| Manutenzione, esito ignoto o errore temporaneo di lettura | Esito ignoto | Nessun nuovo comando | Conserva il limite di recupero | Audit `UNKNOWN`. |
| Manutenzione, credenziale o rotta definitivamente rifiutata localmente | Recupero sospeso, comando ancora incerto | Nessun nuovo comando | Stop | Audit `UNRESOLVED` con diagnosi locale. |

Una prova di colonna è superata quando i permessi, il catalogo o le regole cambiano dopo la verifica. La scheda offre anche i significati alternativi, ognuno con la propria prova. Il giornale li verifica tutti, perché la persona può averne scelto uno. Un significato non più confermato esce dalla scheda, che dichiara l’elenco incompleto. `StaleProofs` conta le proposte superate di seguito e riparte da zero con una ricevuta, un nuovo pin o un comando della persona.

Il motivo locale `CREDENTIAL_WAIT` è distinto da un 503 del titolare anche a parità di codice. La verifica della credenziale non produce una ricevuta. Una ricevuta autentica documenta un fatto e non rinnova autorizzazioni. La macchina non concede promozione o consegna del lotto.

Per assess interattivo la variante è determinata dalla bozza. CSV con contesto usa `COMMAND` e `ouf.semantic.discovery.assess` con scope `ouf.semantic.discovery`. XLSX storico conserva `READ`, `ouf.semantic.search` e la trasformazione `identity` anche con v2 attivo.

## Termini CSV e catalogo vivo

`OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED` è disattivata per impostazione predefinita. Abilitarla insieme a `ouf.semantic.row-model.live-catalog` e alla revisione per lotti di Semantic, con CSV v2 e migrazione MCP 033. Il consenso alla pubblicazione resta in THS. Nessun aggiornamento del file d'ambiente è necessario dopo una pubblicazione.

`OUF_ANALYSIS_CSV_LOCAL_LINKS_ENABLED` è disattivata per impostazione predefinita. Si accende quando tutta OntoPiA è pubblicata nel catalogo locale. La visita delle categorie legge già tutti i collegamenti pubblicati, quindi la pipeline non li chiede di nuovo alla copia nazionale. La ricerca nazionale dei significati di ogni colonna resta attiva, perché riconosce anche definizioni con un titolo diverso.

`OUF_ANALYSIS_CSV_ROW_NUMBER_ENABLED` è disattivata per impostazione predefinita e richiede CSV v2. Serve per un elenco in cui la fonte non assegna un codice. Il piano usa `rowNumbers: true` al posto di `key`, anche con più gruppi. Una chiave dimenticata resta un errore. La persona riceve una sola domanda, con la colonna più vicina a un codice. La risposta resta nella bozza, quindi vale anche dopo una correzione del piano o un riavvio. La proposta porta `key: []` in ogni gruppo incluso e ouf numera le righe. Accendere prima la stessa funzione in Onboarding, altrimenti la proposta riceve `RECORD_KEY`. Per tornare indietro si spegne: strumenti e messaggi tornano quelli di prima, e una proposta già confermata prosegue.

Il pin della pratica viene da Onboarding con `row-model/pin`. La versione del pin e la versione della pratica sono indipendenti. La ricerca di pubblicati usa `publicationSetId` del pin. La discovery usa il suo hash esadecimale. Le scelte provvisorie richiedono `published: null` esplicito, definizione per la classe e ricevute FIT per tutti i termini del percorso. Un valore omesso o una pubblicazione estranea non provano che il termine manchi.

| Strumento o fase | Decisione e ripresa |
|---|---|
| `source.analysis.decide` | `SELECT` sceglie un significato. `ABSTAIN` con `reason` breve riformula la ricerca della classe. `PROPOSE` salva il piano completo e la sua chiave, incluse le colonne di identità. |
| `source.analysis.read`, vista `ROW_MODEL` | La stazione `TERMS` restituisce `data.missingTerms`, `data.batches` e `data.batchNumber`. Il conteggio iniziale usa il tetto di 100, poi il limite del titolare e l'eventuale resto della scheda. Seguire `next` anche al riavvio. |
| Adozione e raccolta | Una ricevuta per IRI e una chiave per comando. La versione della bozza può essere zero. Solo la validazione PASS consente ADD. Il contesto è sempre l'analisi. SUBMIT conclude la raccolta. Un esito dubbio richiede la ricevuta del comando o la rilettura del lotto. |
| `ouf.wait` | Il riferimento firmato torna alla stessa vista e allo stesso soggetto. Il link per la scheda aperta viene da Onboarding. Il checkpoint non conserva URL o credenziali. Il rifiuto, la scadenza e le decisioni parziali riaprono le alternative. L'esclusione richiede un motivo visibile. |
| Pubblicazione | Dopo la decisione completa si attende il pin della stessa pratica. Una nuova valutazione controlla i percorsi e le revisioni approvate. Il passaggio alla proposta conserva il tempo iniziale e i tentativi. La conferma della pratica segue la verifica di Onboarding. |

La colonna privata `analysis_table_draft.csv_terms` conserva comando, ricevute, progressione di raccolta, lotto, cursore e orologio. La scrittura confronta revisione, mandato e seriale sotto il vincolo della bozza. Le chiamate al titolare avvengono fuori transazione. Una nuova proposta assorbe il checkpoint nella stessa transazione. Su STALE il piano salvato consente una nuova verifica delle stesse scelte. Le vecchie revisioni prive di piano mantengono la ripartenza storica.

`DecideAttempt` governa riapertura, riconciliazione, pausa e arresto. Le pause ereditano il budget CSV e la scadenza del mandato, compreso il ritardo comunicato dal titolare. `TestCSVLiveRestart` usa titolari simulati e serializzazione JSON tra i passi. Le prove locali non attestano un ciclo integrato con PostgreSQL, Gateway, THS, Semantic e Onboarding.
