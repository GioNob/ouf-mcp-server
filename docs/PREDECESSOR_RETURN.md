# D-080 · Ritorno al predecessore MCP

Il check GitHub Actions `predecessor-return` prova il ritorno su un solo PostgreSQL 17 effimero. Per qualificare una coppia di immagini serve una run verde riferita al commit candidato e all'immagine effettivamente in esercizio. Il riepilogo registra i commit, la run e l'ID dell'artefatto, lo SHA-256 dello ZIP, gli ID Docker e le versioni dello schema.

La prova D-080 con l'immagine esatta del predecessore in esercizio, APISIX con la configurazione reale e PostgreSQL popolato si esegue sul sito al rilascio, come previsto da `piano-rilascio-catena.md` §2. Si rinvia al rilascio perché richiede gli artefatti e i dati d'esercizio. In CI resta obbligatorio il check [`predecessor-return`](../.github/workflows/predecessor-return.yml) per verificare il ritorno dopo le migrazioni.

## Identità delle immagini

Il workflow usa un solo predecessore, il treno V MCP #138 in esercizio con schema 029. Il profilo d’installazione dell’esecutore (`ouf-installation-lab@4d0535f`), che applica il pin `ouf-deploy` #243, fissa l’identità in esercizio e la provenienza dell’artefatto CI.

| Riferimento | Valore |
|---|---|
| `PREDECESSOR_COMMIT` | `90bc82cb828e1af6f84c5f15a706f37a429709e7` |
| `PREDECESSOR_TESTED_COMMIT` | `707b2909315fa9f1bce8e176aae6ac0ec5d05c11` |
| `PREDECESSOR_RUN` | `46766848852` |
| `PREDECESSOR_ARTIFACT_ID` | `15549979226` |
| `PREDECESSOR_ZIP_SHA256` | `673ec8e98db3a8555a6de402f80f2e1cc5abefaebbbb6b6ff8ae6d06b5a1e9ad` |
| `PREDECESSOR_IMAGE_ID` | `sha256:016f00ddb01c55d0b41b697f52a451b8498ed0622f77610ea70b28968c90092a` |
| `PREDECESSOR_DEPLOYED_IMAGE_ID` | `sha256:c60777244351ad3c17702e4290a29c90edb068613ed8966059d05a75de030ca3` |

`PREDECESSOR_IMAGE_ID` è l’ID della configurazione Docker registrato in `image-id.txt` dallo store classico del runner, mentre `PREDECESSOR_DEPLOYED_IMAGE_ID` è il digest del manifest OCI usato come `imageId` dal profilo d’esercizio con lo store containerd.

Il passo **Retain qualified MCP image without target activation** di [`ci.yml`](../.github/workflows/ci.yml) salva `GITHUB_SHA` in `source-commit.txt`. Nelle run su `pull_request`, è il commit di merge testato da GitHub Actions. Lo stesso passo scrive `build/acquisition-release/image-id.txt` con `docker image inspect --format '{{.Id}}' ouf-mcp:ci`. L’ID della configurazione compare anche in `image-config.json` nel campo `.[0].Id`.

Il job verifica che la run sia quella riuscita della PR #138 e che lo ZIP appartenga a quella run. Scarica lo ZIP per ID e verifica lo SHA-256 prima di leggere `source-commit.txt` e `image-id.txt`. Prima di `docker load`, verifica che `index.json` in `image.tar.gz` contenga un solo manifest con il digest in esercizio. Dopo il caricamento, verifica l’ID della configurazione Docker prima di avviare entrambe le istanze del predecessore.

Il workflow parte su push, pull request o avvio manuale. Per cambiare predecessore, aggiornare insieme i sette riferimenti e il numero della PR attestata. Il candidato è costruito con il Dockerfile del commit selezionato, cioè la testa della PR nel caso di `pull_request`.

## Sequenza e condizioni di successo

D-091 parte dalla storia contigua 001–029 del treno V, incluse le migrazioni Source API 028–029, e applica 030–034. Le migrazioni 032, 033 e 034 installano rispettivamente il rinnovo singolo, lo storico delle proposte e le ricevute. Il check confronta i checksum fino a 029 dopo l’upgrade e l’intera storia fino a 034 dopo il ritorno.

Il comando separato `migrate-analysis-retention-032` conserva il proprio identificatore amministrativo. Il check parte dalla readiness ordinaria del candidato, verifica i privilegi e controlla che l’installazione della manutenzione lasci intatto il registro delle migrazioni.

| Fase | Operazioni e verifiche |
|---|---|
| Predecessore | Esegue `ouf-mcp migrate` sul database vuoto. Il server deve dare 204 a `/health/ready`. Tramite MCP crea un'analisi con una task e avvia una `semantic.discovery.request`. Una query collega il tentativo riuscito al claim, all'evento di audit, alla prenotazione riconciliata e alla finestra con consumo registrato. |
| Candidato | Dopo lo stop del predecessore, esegue il proprio `ouf-mcp migrate` sullo stesso database. Il migratore verifica i checksum esistenti e applica le nuove migrazioni. Il candidato rilegge l’analisi del predecessore, esegue la task e crea una seconda analisi e un comando con chiave distinta. Registra anche un checkpoint D-091 tra ammissione ed emissione del mandato. |
| Ritorno | Dopo lo stop del candidato, riparte l’immagine iniziale direttamente in modalità `server`. Superata la readiness, `tools/list` espone gli strumenti attesi e il POST operativo a `/api/internal/v1/mcp/operations/status` restituisce lo stato MCP atteso. Il predecessore rilegge sia la propria analisi sia il piano CSV del candidato e deve restituire la stessa vista salvata per ciascuno. Poi ripete entrambi i comandi con le chiavi originali. Il check verifica che il checkpoint D-091 e l’effetto batch restino intatti e che il candidato li riprenda al riavvio. |
| Nuova scrittura | Il predecessore esegue un terzo comando e lo ripete. Ogni retry deve riferirsi al risultato originale e a un tentativo riuscito. Il contatore indipendente dell'owner deve riportare una sola esecuzione per chiave. Le righe di audit, budget, idempotenza e tentativo delle prime due fasi devono conservare i riferimenti osservati prima dello stop. |

L'owner di prova serve soltanto bundle di autorizzazione, anteprime sintetiche e ricevute di discovery. Prima e dopo il ritorno il job esegue anche una lettura `source.api.read` tramite SDK con il codice del candidato e il ruolo `mcp_app`. Il manifest di test abilita il solo descrittore letto. Il probe verifica su PostgreSQL il tentativo riuscito, la prenotazione riconciliata e la cancellazione del budget della lettura, che richiede `DELETE`. Per avviare lo script direttamente, `SOURCE_API_PROBE` indica il binario Linux prodotto con `CGO_ENABLED=0 go test -c ./internal/kernel`.

Le scritture in PostgreSQL passano dal codice MCP. Dopo la preparazione delle immagini, i container condividono il loopback di un namespace Docker con `--network none`, senza porte pubblicate. I valori di identità sono fixture pubbliche del test. Il database usa ruoli distinti per migrazione e servizio e viene rimosso a fine job.

## Domande aperte

Per qualificare il ritorno servono l’artefatto disponibile e una run verde del candidato. Se la readiness al ritorno fallisce, il job si ferma prima delle chiamate MCP, registra entrambe le versioni dello schema e mostra il log di avvio.

## Analisi e manifest delle capability

La compatibilità del candidato include le impronte del treno V per il corrispondente stato di pubblicazione, gli antenati approvati e le impronte T2 storiche. I piani CSV ordinari conservano il checksum di scrittura usato dal treno V.
