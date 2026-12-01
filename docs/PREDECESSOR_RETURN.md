# D-080 · Ritorno al predecessore MCP

Il check GitHub Actions `predecessor-return` prova il ritorno su un solo PostgreSQL 17 effimero. Per qualificare una coppia di immagini serve una run verde riferita al commit candidato e all'immagine effettivamente in esercizio. Il riepilogo registra i commit, la run e l'ID dell'artefatto, lo SHA-256 dello ZIP, gli ID Docker e le versioni dello schema.

## Identità delle immagini

La matrice usa i pin della linea main (#123, schema 22) e della T1 della D-091 (#107, schema 17). Per ogni linea i sei pin sono fissati nel workflow e il test locale verifica entrambi gli insiemi.

Il passo **Retain qualified MCP image without target activation** di [`ci.yml`](../.github/workflows/ci.yml) salva `GITHUB_SHA` in `source-commit.txt`. Nelle run su `pull_request`, è il commit di merge testato da GitHub Actions. Lo stesso passo scrive `build/acquisition-release/image-id.txt` con `docker image inspect --format '{{.Id}}' ouf-mcp:ci`. Lo stesso ID compare in `image-config.json` nel campo `.[0].Id`. L'ID da impostare è quello dell'immagine Docker attestata per il rilascio.

Il job verifica i metadati dell'artefatto tramite l'API GitHub con `actions: read`, confrontando `workflow_run.head_sha` con `PREDECESSOR_COMMIT`. Scarica lo ZIP per ID e ne confronta lo SHA-256 prima di estrarre i file. Confronta `source-commit.txt` con `PREDECESSOR_TESTED_COMMIT` e `image-id.txt` con `PREDECESSOR_IMAGE_ID`, carica `image.tar.gz` e controlla l'ID Docker. Entrambe le istanze del predecessore vengono avviate tramite quell'ID.

Il workflow parte su push, pull request o avvio manuale. Per cambiare predecessore, aggiornare insieme le sei variabili con i riferimenti del rilascio attestato. Il candidato è costruito con il Dockerfile del commit selezionato, cioè la testa della PR nel caso di `pull_request`.

## Sequenza e condizioni di successo

Per il treno #135, il check parte dal predecessore #123 con le migrazioni 001–022 e applica il batch 023–027. Al ritorno verifica che versioni e checksum della storia siano intatti. Il treno V (#138) occupa 028?029. L?upgrade D-091 arriva alla versione ordinaria 034 con 030, 031, 033 e 034. La manutenzione 032 usa il comando amministrativo separato. Il job verifica che 032 lasci intatta la storia delle migrazioni. I commenti SQL che citano la numerazione precedente o la vecchia riserva T2 sono storici e fanno parte dei byte coperti dai checksum.

| Fase | Operazioni e verifiche |
|---|---|
| Predecessore | Esegue `ouf-mcp migrate` sul database vuoto. Il server deve dare 204 a `/health/ready`. Tramite MCP crea un'analisi con una task e avvia una `semantic.discovery.request`. Una query collega il tentativo riuscito al claim, all'evento di audit, alla prenotazione riconciliata e alla finestra con consumo registrato. |
| Candidato | Dopo lo stop del predecessore, esegue il proprio `ouf-mcp migrate` sullo stesso database. Il migratore verifica i checksum esistenti e applica eventuali nuove migrazioni. Il candidato rilegge l'analisi del predecessore: la risposta deve essere identica oppure il rifiuto stabile `ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED` (non ritentabile) se il manifest delle capability è cambiato. Poi crea una seconda analisi e un comando con chiave distinta. Per T1 verifica anche la ripresa del checkpoint T2. Dopo il ritorno il candidato riconcilia l?effetto batch con la sua chiave originale. |
| Ritorno | Dopo lo stop del candidato, riparte l'immagine iniziale direttamente in modalità `server`. Superata la readiness, `tools/list` deve esporre gli strumenti attesi e il POST operativo a `/api/internal/v1/mcp/operations/status` deve restituire lo stato MCP atteso. Il predecessore rilegge la propria analisi, identica; quella del candidato deve essere identica oppure rifiutata con lo stesso codice stabile, senza modifiche. Poi ripete entrambi i comandi con le chiavi originali. |
| Nuova scrittura | Il predecessore esegue un terzo comando e lo ripete. Ogni retry deve riferirsi al risultato originale e a un tentativo riuscito. Il contatore indipendente dell'owner deve riportare una sola esecuzione per chiave. Le righe di audit, budget, idempotenza e tentativo delle prime due fasi devono conservare i riferimenti osservati prima dello stop. |

L'owner di prova serve soltanto bundle di autorizzazione, anteprime sintetiche e ricevute di discovery. Le scritture in PostgreSQL passano dai binari MCP. Dopo la preparazione delle immagini, i container condividono il loopback di un namespace Docker con `--network none`, senza porte pubblicate. I valori di identità sono fixture pubbliche del test. Il database usa ruoli distinti per migrazione e servizio e viene rimosso a fine job.

## Domande aperte

Per qualificare il ritorno sull'immagine di `843d2205` occorrono `PREDECESSOR_IMAGE_ID`, la disponibilità dell'artefatto e una run verde. Se la readiness al ritorno fallisce, il job si ferma prima delle chiamate MCP, registra entrambe le versioni dello schema e mostra il log di avvio. Un rifiuto dello schema lascia aperta D-080 per quella coppia.

## Analisi e manifest delle capability

L?impronta del manifest identifica la provenienza del piano. Il candidato ammette i predecessori esatti qualificati e conserva l?ancoraggio di main per i piani CSV ordinari. Il ritorno T1 ammette il rifiuto stabile `ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED` per il piano del candidato. Ciascuna versione deve rileggere i propri piani con gli stessi esiti.
