# D-080 · Ritorno al predecessore MCP

Il check GitHub Actions `predecessor-return` prova il ritorno su un solo PostgreSQL 17 effimero. Per qualificare una coppia di immagini serve una run verde riferita al commit candidato e all'immagine effettivamente in esercizio. Il riepilogo registra i commit, la run e l'ID dell'artefatto, lo SHA-256 dello ZIP, gli ID Docker e le versioni dello schema.

La prova D-080 con l'immagine esatta del predecessore in esercizio, APISIX con la configurazione reale e PostgreSQL popolato si esegue sul sito al rilascio, come previsto da `piano-rilascio-catena.md` §2. Si rinvia al rilascio perché richiede gli artefatti e i dati d'esercizio. In CI resta obbligatorio il check [`predecessor-return`](../.github/workflows/predecessor-return.yml) per verificare il ritorno dopo le migrazioni.

## Identità delle immagini

Il workflow fissa i riferimenti dell'immagine MCP #135 in esercizio, che applica le migrazioni da 001 a 027.

| Riferimento | Valore |
|---|---|
| `PREDECESSOR_COMMIT` | `362ad6a86dd9004768fbdf81b323768221d91f9e` |
| `PREDECESSOR_TESTED_COMMIT` | `2a23bd2f97304d58062fdfa991bc872519557846` |
| `PREDECESSOR_RUN` | `46641408954` |
| `PREDECESSOR_ARTIFACT_ID` | `15486371407` |
| `PREDECESSOR_ZIP_SHA256` | `c64ee60b8bd6c1ef8ab1d0193c9d72d3c94f6f95d48ab736e07350644db201c5` |
| `PREDECESSOR_IMAGE_ID` | `sha256:9786e868c225b48a7f98abdf128e83eac26889aec2842fa773b14924014a2b0f` |

Il passo **Retain qualified MCP image without target activation** di [`ci.yml`](../.github/workflows/ci.yml) salva `GITHUB_SHA` in `source-commit.txt`. Nelle run su `pull_request`, è il commit di merge testato da GitHub Actions. Lo stesso passo scrive `build/acquisition-release/image-id.txt` con `docker image inspect --format '{{.Id}}' ouf-mcp:ci`. Lo stesso ID compare in `image-config.json` nel campo `.[0].Id`. L'ID da impostare è quello dell'immagine Docker attestata per il rilascio.

Il job verifica che la run sia quella riuscita della PR #135 e che lo ZIP appartenga a quella run. Scarica lo ZIP per ID e verifica lo SHA-256 prima di leggere `source-commit.txt` e `image-id.txt`. Carica `image.tar.gz` e verifica l'ID Docker prima di avviare entrambe le istanze del predecessore.

Il workflow parte su push, pull request o avvio manuale. Per cambiare predecessore, aggiornare insieme i sei riferimenti e il numero della PR attestata. Il candidato è costruito con il Dockerfile del commit selezionato, cioè la testa della PR nel caso di `pull_request`.

## Sequenza e condizioni di successo

Il treno V parte dallo schema 027 in esercizio e applica `028_source_api_intent.sql` e `029_source_api_read_recovery.sql`. Il check verifica la storia contigua da 001 a 029 e confronta i checksum delle prime 27 migrazioni prima e dopo l'upgrade. Al ritorno verifica l'intera storia fino a 029. T2 verrà rinumerata dopo il treno V.

| Fase | Operazioni e verifiche |
|---|---|
| Predecessore | Esegue `ouf-mcp migrate` sul database vuoto. Il server deve dare 204 a `/health/ready`. Tramite MCP crea un'analisi con una task e avvia una `semantic.discovery.request`. Una query collega il tentativo riuscito al claim, all'evento di audit, alla prenotazione riconciliata e alla finestra con consumo registrato. |
| Candidato | Dopo lo stop del predecessore, esegue il proprio `ouf-mcp migrate` sullo stesso database. Il migratore verifica i checksum esistenti e applica eventuali nuove migrazioni. Il candidato rilegge l'analisi del predecessore: la risposta deve essere identica oppure il rifiuto stabile `ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED` (non ritentabile) se il manifest delle capability è cambiato. Poi crea una seconda analisi e un comando con chiave distinta. |
| Ritorno | Dopo lo stop del candidato, riparte l'immagine iniziale direttamente in modalità `server`. Superata la readiness, `tools/list` deve esporre gli strumenti attesi e il POST operativo a `/api/internal/v1/mcp/operations/status` deve restituire lo stato MCP atteso. Il predecessore rilegge la propria analisi, identica; quella del candidato deve essere identica oppure rifiutata con lo stesso codice stabile, senza modifiche. Poi ripete entrambi i comandi con le chiavi originali. |
| Nuova scrittura | Il predecessore esegue un terzo comando e lo ripete. Ogni retry deve riferirsi al risultato originale e a un tentativo riuscito. Il contatore indipendente dell'owner deve riportare una sola esecuzione per chiave. Le righe di audit, budget, idempotenza e tentativo delle prime due fasi devono conservare i riferimenti osservati prima dello stop. |

L'owner di prova serve soltanto bundle di autorizzazione, anteprime sintetiche e ricevute di discovery. Prima e dopo il ritorno il job esegue anche una lettura `source.api.read` tramite SDK con il codice del candidato e il ruolo `mcp_app`. Il manifest di test abilita il solo descrittore letto. Il probe verifica su PostgreSQL il tentativo riuscito, la prenotazione riconciliata e la cancellazione del budget della lettura, che richiede `DELETE`. Per avviare lo script direttamente, `SOURCE_API_PROBE` indica il binario Linux prodotto con `CGO_ENABLED=0 go test -c ./internal/kernel`.

Le scritture in PostgreSQL passano dal codice MCP. Dopo la preparazione delle immagini, i container condividono il loopback di un namespace Docker con `--network none`, senza porte pubblicate. I valori di identità sono fixture pubbliche del test. Il database usa ruoli distinti per migrazione e servizio e viene rimosso a fine job.

## Domande aperte

Per qualificare il ritorno sull'immagine di `843d2205` occorrono `MCP_PREDECESSOR_IMAGE_ID`, la disponibilità dell'artefatto e una run verde. Se la readiness al ritorno fallisce, il job si ferma prima delle chiamate MCP, registra entrambe le versioni dello schema e mostra il log di avvio. Un rifiuto dello schema lascia aperta D-080 per quella coppia.

## Analisi e manifest delle capability
Un'analisi è legata al manifest delle capability che l'ha pianificata (impronta del manifest salvata con l'analisi). Una versione con un manifest diverso la rifiuta con `ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED`, non ritentabile, e non la modifica: dopo un aggiornamento o un ritorno al predecessore le analisi in corso pianificate dall'altra versione vanno ripianificate. Il ritorno D-080 verifica che il rifiuto sia questo e solo questo, e che ogni versione rilegga identiche le proprie analisi.
