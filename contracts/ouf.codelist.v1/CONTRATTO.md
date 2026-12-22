# ouf.codelist.v1

Profilo normativo D-084, D-132, D-155, D-158 e D-161. Origine in
`ouf-source-onboarding`. Semantic, Ingestion, UDP e MCP verificano ogni copia
contro `manifest.json` (SHA-256 dei file UTF-8 con fine riga LF, manifesto
escluso). I vettori fanno parte del contratto. Nessuna attivazione implicita.

## Pubblicazione

Onboarding negozia `extensions: ["ouf.codelist.v1"]` all'apertura, verifica,
CHECK, INSTALL e grant. Un lettore privo del profilo rifiuta la nuova
pubblicazione. I tre schemi estesi includono le forme storiche e, per modello
e bundle, la grammatica csv-key-128. LOCAL_KEY richiede il relativo accordo e
resta indipendente da CONCEPT. Restano invariati VALUE_MAP_V1, le vecchie mappe
VALUE_MAP_V2 (anche LABEL), nativeList e le impronte storiche.

MCP propone struttura e criterio anche senza classificazioni. Onboarding fissa
contesto, pin e generazione. Semantic verifica proprietà, range, schema, ramo,
livello, edizione e osservazioni del CSV congelato o del primo lotto API
riservato. L'enum è solo un indizio. Il mandato preliminare non consente
consegna, attivazione, promozione o avanzamento del cursore. Riuso solo con
identità, immutabilità, continuità del cursore e autorità dimostrate.

Semantic riconcilia la ricevuta con contesto ed evidenza immutabili.
`total = matched + unmatched` per i distinti, più `missing` per le righe.
Gli ambigui sono inclusi negli irrisolti. Un distinto è riconosciuto solo se
tutte le occorrenze pertinenti si risolvono coerentemente. La THS mostra
entrambe le coperture sui presenti (denominatore nullo indeterminato) e decide
per tabella. Solo VERIFIED e VERIFIED_PARTIAL con almeno una corrispondenza
dimostrata e schema univoco sono approvabili. Altrimenti astenersi, ottenere
evidenze o rivedere la proposta tramite next. STALE richiede nuova verifica.

A MCP solo summary con campo già noto, esito e conteggi, anche per pagine,
errori, cache e ripresa. Per i sospesi solo i due conteggi di pending.summary.
Vietati esempi, distribuzioni, digest di codici, originali, cursori, riferimenti
alle evidenze e testo diagnostico. Evidenze e originali richiedono canali
protetti. L'originale unresolved richiede autorizzazione specifica sulla
provenienza anche per proprietà pubbliche.

## Prove e impronte

Valgono il JSON canonico J del contratto 103 e H = SHA-256 di J in esadecimale
minuscolo con prefisso `sha256:`. Verificare oltre agli schemi tutti i legami
di identità, versione, dipendenza e contenuto. Ogni hash copre l'artefatto
indicato. ruleHash copre rule, receiptHash la ricevuta completa, evidenceHash
l'evidenza, indexHash l'indice completo e definitionSha256 la sola definition
senza prefisso nel digest. Mai accettare un riferimento come unica prova.

La foglia VALUE_MAP_V2 dichiara dependsOn e lega valueMapRef a un descrittore
INDEX_REF con identici indice, schema ed insieme di pubblicazione. Vietata la
commistione con entries. codelist contiene regola verificata ed evidenceRef.
La decisione rimane in result.approval, fuori dalla base da approvare. Il
compilatore ricongiunge la prova THS alla regola nel bundle. Ogni cambio
produce una nuova pubblicazione. Solo una delega THS esplicita per quella
regola (`delegateAdditiveUpdates: true`) consente la ripubblicazione automatica
di un'edizione governata e verificata che aggiunge esclusivamente concetti
senza alterare corrispondenze. Ogni altro cambio richiede nuova decisione.

## Risoluzione per occorrenza

Ingestion e UDP verificano autonomamente indice, completezza, numero di
concetti, revisione e impronta prima dell'uso. Se paginato, il manifesto
attesta ordine, conteggi, hash delle pagine e completezza. Nessuna richiesta
per codice. Indice incompleto o alterato impedisce l'installazione.

Applicare a lotti e delta anche per codici mai osservati. Conservare originale
e tipo. Null e assenze seguono il modello dei mancanti. Usare la data ISO
della stessa occorrenza, quella dell'osservazione attestata in UTC o la data
fissata da FIXED_DATE. Verificare separatamente regola e concetti su intervalli
[from, until) con estremi assenti o null aperti.

Normalizzatore 1, identico per indice e input, default PRESERVE per ogni passo.

1. TRIM_ASCII rimuove ai bordi U+0009–000D e U+0020. COLLAPSE_ASCII inoltre
   riduce ogni sequenza interna a U+0020.
2. UPPER_ASCII e LOWER_ASCII convertono solo lettere ASCII.
3. PAD_LEFT completa con zeri fino a width senza troncare. STRIP rimuove gli
   zeri iniziali lasciando almeno una cifra. Entrambi richiedono cifre ASCII.

Selezionare schema, edizione, ramo e livello fissati. NOTATION confronta
notazioni, NOTATION_LEVEL impone anche level. PAIR richiede nella stessa
riga e ripetizione l'etichetta PREF o ALT nella lingua dichiarata. LOCAL_MAP
usa la mappa governata fissata per impronta e concetti locali stabili.
closeMatch non sostituisce il concetto. exactMatch consente la proiezione
solo se approvata. Occorre un risultato unico. In caso di più cause applicabili
prevale il primo motivo nell'enum reason dello schema value. Una collisione
di notazioni distinte precede AMBIGUOUS_CODE. Data mancante o invalida implica
referenceDate null.

| Dichiarazione | UDP |
|---|---|
| resolved con regola pubblicata e IRI dimostrato | Materializzare l'IRI canonico |
| resolved con regola discordante o IRI non dimostrato | Rifiutare la dichiarazione |
| unresolved | Conservare prova e sospeso, omettere il concetto, proseguire il lotto |
| Indice temporaneamente indisponibile | Pausa tecnica circoscritta, nessun falso sospeso |
| Deriva, integrità violata o revoca | Bloccare l'operazione interessata |

Conservare eventuali differenze di versione unresolved per riconciliazione.
Preservare identità, chiavi originali e contributi indipendenti. Sospendere
solo le relazioni dipendenti. codeResolutions è protetto, per IRI di proprietà
e in ordine di occorrenza nell'handoff. Nel profilo entrambi contentHash e
canonicalContentHash valgono H({canonicalPayload, codeResolutions}). L'impronta
del payload include l'intera prova. pendingSummary distingue i sospesi dalle
revisioni. VALUE_COVERAGE conta anche gli irrisolti correttamente classificati.

## Sospesi e recupero

UDP deduplica per tenant, fonte, unità, campo, proprietà, famiglia di regola
e identità protetta del codice. Per occorrenza usa ambito, oggetto, revisione,
proprietà, percorso e osservazione originale. Conservare indici, coppia e data.
Nessun digest enumerabile esposto. Una riconsegna riconcilia l'effetto.

Dopo installazione autorizzata UDP registra la richiesta durevole. Ingestion
rilegge con autorità corrente e rivaluta alla data originale. Chiave stabile
H([occurrenceId, expectedSourceRevision, target.ruleHash]). UDP verifica
autorità, versione, fence, revisione e destinazione, applica atomicamente una
sola volta su generazione derivata o materializzazione versionata. Preservare
storia e cursore. RESOLVED chiude l'occorrenza, STILL_UNRESOLVED aggiorna il
motivo e termina il tentativo. SUPERSEDED, DELETED, REVOKED e STALE_TARGET
impediscono la scrittura. Nessun replay cieco dopo arresto o effetto ambiguo.

Per transitori espliciti seguire policy v3. Persistenza di checkpoint, sessione,
tentativi e scadenza, attese 5/15/60/300/900 s senza lock, jitter fino al 20%,
Retry-After, massimo 128 tentativi o 24 ore incluse le esecuzioni. Al riavvio
riconciliare. Esaurito uno dei due limiti, sospendere i tentativi e mantenere
un unico incidente OPEN senza fermare il servizio o i lotti indipendenti (D-155).
Una sonda positiva di una dipendenza diversa non rinnova il budget, né lo rinnovano
da soli un riavvio, una nuova pubblicazione o un nuovo indice. A budget esaurito
una sonda leggera al massimo ogni ora verifica la stessa dipendenza e la stessa
operazione che hanno causato il guasto. Solo se è positiva il servizio avvia da
solo una nuova sessione finita per lo stesso incidente, senza attendere una
persona (D-155, D-174), conservando storico e tentativi cumulativi. Una persona
autorizzata può anticiparla, con attore, motivo, decisionRef e limiti persistiti.
Limitare ammissione prima della saturazione, preservare
input e attività indipendenti, correlare solo cause equivalenti autorizzate.

## Vettori

Ogni case.json ha una base valida. Applicare separatamente ogni reject per
JSON Pointer (set o remove) e verificare error. Nei dati sintetici snapshot
comprende schemeIri, edition, revisionId e concepts. Gli artefatti esterni sono
ridotti alle proiezioni di prova. basisHash copre {ruleHash, verification,
evidenceRef}, rulesHash copre [rule], bundleHash copre published, handoffsHash
copre [handoff]. Queste riduzioni valgono solo nei vettori. Per le pubblicazioni
complete restano le formule del contratto 103.
