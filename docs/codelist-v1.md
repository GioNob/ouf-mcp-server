# Vocabolari controllati in MCP (D-158)

## Attivazione

Applicare la migrazione 035 prima della nuova versione. La migrazione aggiorna le offerte con esempi o riferimenti a pagine di esempi. Mantiene ordine, appartenenza al lotto, revisione, checkpoint e budget. I metadati storici privati restano nella persistenza e vengono filtrati anche quando si riprende una chat. Un vecchio cursore per un esempio non dà accesso al dato.

La proiezione sicura è sempre attiva. Le nuove proposte richiedono `OUF_MCP_CODELIST_V1_ENABLED=true` insieme a `OUF_ANALYSIS_ROW_MODEL_ENABLED=true` e `OUF_ANALYSIS_ROW_MODEL_V2_ENABLED=true`. Il valore predefinito è false. La chiave locale mantiene il proprio accordo e interruttore. Abilitare in prova dopo la verifica di compatibilità con Onboarding. La disattivazione ferma i nuovi invii senza riaprire gli esempi o trasformare i lettori installati. La riconciliazione di un esito incerto usa la richiesta salvata.

## Scambio con Onboarding da qualificare

Il contratto congelato in `contracts/ouf.codelist.v1` proviene da `ouf-source-onboarding` a `344b292`. I test controllano le impronte del manifesto e l'identità delle copie incorporate degli schemi proposal e summary. La busta di trasporto seguente è una scelta locale per i test sintetici. Il contratto comune definisce i due documenti interni.

1. Con `CSV_PLAN_REQUIRED`, il chatbot usa `source.analysis.decide`, `rowAction=PROPOSE` e `csvPlan.fields[nome].codelist` con un documento `ouf.codelist.proposal.v1`. Il nome deve coincidere con il campo. Le dipendenze identificano le eventuali colonne di descrizione e data. Una classificazione preesistente non è richiesta.
2. MCP lega l'ipotesi alla foglia CONCEPT del comando CSV, con lettore VALUE_MAP_V2 e senza verdetto o riferimento a una mappa finale. L'impronta della base comprende l'ipotesi. La validazione strutturale locale usa una copia temporanea. La classificazione e la verifica delle osservazioni competono ai servizi proprietari.
3. Il riscontro di invio conduce a VERIFYING. CODELIST_PROPOSED ed EVIDENCE_PENDING mantengono l'attesa governata. La lettura ROW_MODEL richiede lo stesso contesto di verifica della pratica, con revision, basisHash e codelistSummaries al posto del modello privato. Ogni campo proposto deve avere un solo riepilogo valido. Una risposta estranea o incoerente è rifiutata.
4. PASS con esiti VERIFIED o VERIFIED_PARTIAL conduce alla revisione THS della tabella. BLOCKED con AMBIGUOUS_SCHEME richiede di chiarire il significato. NO_MATCH e INCOMPATIBLE portano a rivedere il criterio. STALE e NO_EVIDENCE richiedono una nuova verifica. Si segue sempre next. Le decisioni sugli accessi e sulle deleghe rimangono in THS.

## Verifiche e limiti

Con Go 1.27.5 e GOTOOLCHAIN=local eseguire `go build ./...`, `go vet ./...` e `go test ./... -count=1`. I test di integrazione PostgreSQL richiedono un database isolato configurato con MCP_TEST_DATABASE_URL. Le prove sintetiche coprono solo le responsabilità MCP dei vettori. Non qualificano il trasporto reale con Onboarding, la pubblicazione, il recupero dei sospesi, i client o il target E2E.
