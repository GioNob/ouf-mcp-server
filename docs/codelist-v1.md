# Vocabolari controllati in MCP (D-158)

## Attivazione

Applicare le migrazioni fino alla 036 prima della nuova versione. La 035 ha rimosso gli esempi dalle offerte già migrate. Spegnere la funzione non ricrea quei dati. La 036 conserva il rifiuto aggregato e validato insieme al tentativo fallito. Non recupera il corpo dei vecchi 422 già persi.

Per attivare i vocabolari impostare `OUF_MCP_CODELIST_V1_ENABLED=true`, `OUF_ANALYSIS_ROW_MODEL_ENABLED=true` e `OUF_ANALYSIS_ROW_MODEL_V2_ENABLED=true`. A funzione spenta tornano gli strumenti e le proiezioni di 248, compresi gli esempi ammessi da quel ramo. Le risposte storiche di attesa passano per una selezione strutturale. Le proposte salvate richiedono la configurazione originaria per proseguire.

Con i vocabolari attivi impostare obbligatoriamente `MCP_CODELIST_GATEWAY_ENDPOINT` sul nome HTTPS del Gateway per gli scambi. Le richieste in uscita da MCP nella [matrice](../contracts/ouf.codelist-exchange.v1/routes.json) usano questo indirizzo. La riconciliazione e le altre rotte private restano su `MCP_GATEWAY_PRIVATE_ENDPOINT`. Entrambi usano la stessa configurazione mTLS (`MCP_GATEWAY_PRIVATE_CA_FILE`, `MCP_GATEWAY_PRIVATE_CERT_FILE`, `MCP_GATEWAY_PRIVATE_KEY_FILE`) e le stesse credenziali workload rinnovabili. A funzione spenta MCP ignora il nuovo indirizzo.

Per lettori misti e chiavi locali su pin ridotto impostare anche `OUF_MCP_CSV_READER_PROOFS_V1_ENABLED=true` e abilitare `ouf.onboarding.row-model.csv-reader-proofs-v1` in Onboarding prima di OPEN. La chiave locale conserva il proprio interruttore e la politica di accesso per colonna.

Per leggere anche le date `gg/mm/aaaa` e `gg-mm-aaaa` impostare in più `OUF_MCP_CSV_READER_PROOFS_V2_ENABLED=true` ([contratto](../contracts/ouf.csv-reader-proofs.v2/CONTRATTO.md)). È spento per difetto e vale solo per le aperture nuove: MCP salva la versione scelta prima di chiamare Onboarding e la riusa nella ripresa. Le pratiche già aperte mantengono la propria versione, qualunque sia il valore attuale. Accenderlo in un rilascio successivo a quello che porta il codice, quando Semantic, Gateway e Onboarding accettano già la v2. La data di riferimento delle voci di vocabolario resta solo in formato ISO.

Per conservare il tipo di una colonna di date o di interi con poche celle illeggibili impostare in più `OUF_MCP_CSV_READER_PROOFS_V3_ENABLED=true` ([contratto](../contracts/ouf.csv-reader-proofs.v3/CONTRATTO.md)). È spento per difetto, richiede l'interruttore della v1 e prevale su quello della v2, di cui comprende le date. Le regole sono le stesse: vale solo per le aperture nuove, e spegnerlo non ferma le pratiche già aperte in v3. Decide Onboarding, colonna per colonna, quando le celle illeggibili sono abbastanza poche. MCP riceve e mostra solo i conteggi. Quelle celle restano vuote nel dato e la colonna non può dare la data di riferimento delle voci di vocabolario. Accenderlo in un rilascio successivo a quello che porta il codice, quando Semantic, Gateway e Onboarding accettano già la v3.

## Scambio con Onboarding da qualificare

I test usano gli scambi congelati in `contracts/ouf.codelist-exchange.v1` e le proiezioni del codice Onboarding a `ca11071`. Le varianti con prove dei lettori richiedono la verifica congiunta di Gateway e Onboarding.

1. Con `CSV_PLAN_REQUIRED`, il chatbot usa `source.analysis.decide`, `rowAction=PROPOSE` e `csvPlan.fields[nome].codelist` con un documento `ouf.codelist.proposal.v1`. Il nome deve coincidere con il campo. Le dipendenze identificano le eventuali colonne di descrizione e data. Una classificazione preesistente non è richiesta.
2. MCP lega l'ipotesi alla foglia CONCEPT del comando CSV, con lettore VALUE_MAP_V2 e senza verdetto o riferimento a una mappa finale. L'impronta della base comprende l'ipotesi. La validazione strutturale locale usa una copia temporanea. La classificazione e la verifica delle osservazioni competono ai servizi proprietari.
3. Il riscontro di invio conduce a VERIFYING. CODELIST_PROPOSED ed EVIDENCE_PENDING mantengono l'attesa governata. La lettura ROW_MODEL richiede lo stesso contesto di verifica della pratica, con revision, basisHash e codelistSummaries al posto del modello privato. Ogni campo proposto deve avere un solo riepilogo valido. Una risposta estranea o incoerente è rifiutata.
4. PASS con esiti VERIFIED o VERIFIED_PARTIAL conduce alla revisione THS della tabella. BLOCKED con AMBIGUOUS_SCHEME richiede di chiarire il significato. NO_MATCH e INCOMPATIBLE portano a rivedere il criterio. STALE e NO_EVIDENCE richiedono una nuova verifica. Si segue sempre next. Le decisioni sugli accessi e sulle deleghe rimangono in THS.

## Verifiche e limiti

Con Go 1.27.5 e GOTOOLCHAIN=local eseguire `go build ./...`, `go vet ./...` e `go test ./... -count=1`. I test di integrazione PostgreSQL richiedono un database isolato configurato con MCP_TEST_DATABASE_URL. Le prove sintetiche coprono solo le responsabilità MCP dei vettori. Non qualificano il trasporto reale con Onboarding, la pubblicazione, il recupero dei sospesi, i client o il target E2E.
