# Stazioni MCP su ouf.row-model.v1

Sprint 05, prima fetta D-135. Il [contratto](../contracts/ouf.row-model.v1/CONTRATTO.md) definisce la fotografia di dominio. Il [registro D-065](../internal/analysis/CONFIGURATION.md) descrive l'abilitazione. Il manifest di base e lo stato di pubblicazione delle capability restano quelli del rilascio. Il profilo opzionale viene composto da `manifest.Load` prima del calcolo del checksum. Una modifica del profilo richiede la rigenerazione delle compatibilità con `go generate ./internal/manifest`.

## Avvio firmato da allineare con Gateway e Authorization

Dopo la scelta della collezione, `source.api.read` con `view=UNIT`, `practiceRef` e profilo pronto emette un unico passo verso `source.analysis.plan`. L'avvio schema ha esattamente cinque proprietà.

| Proprietà | Vincolo |
|---|---|
| `mode` | `BATCH_V1` |
| `discoveryKind` | `API_SCHEMA` |
| `discoveryVersion` | intero 1 |
| `unitProfileRef` | `profileId`, `profileVersion`, `unitRef=collection:0`, `schemaHash` nativo con prefisso |
| `commandKey` | UUID v4 della richiesta |

Gateway deve firmare insieme i due discriminatori, i quattro campi del riferimento e il contesto M8 esistente. `assetId` è assente nella richiesta e vuoto nel binding. `profileId` e `schemaHash` esterni del binding derivano dal riferimento, con il digest esterno senza prefisso. Vietati `tableDiscoveryVersion` (riservato ai file), descrizioni e campioni del chiamante. Il percorso API storico senza discriminatori resta distinto. Nessuna conversione automatica di una pratica storica.

Authorization e Gateway devono mantenere i due discriminatori in `startBinding` e nella prova privata `ouf.analysis.batch.mandate.v1` per issue ed expire. Restano obbligatori identità HUMAN, delega, scope, prova Gateway, epoca, mandato attivo, versione e scadenza. Nessun dispatch autonomo per questo percorso. La chiamata interattiva a Onboarding è mediata dal Gateway con il permesso di lettura API. Nessuna istanza, nessun accesso diretto al verticale, nessun run.

## Raccordo privato proposto per la prima fetta

La forma del trasporto owner non è definita da D-135. Nei test il doppio di Onboarding risponde sulla capability di lettura esistente, con `view=ROW_MODEL`, `contract=ouf.row-model.v1`, `analysisId` MCP e `unitProfileRef`. Questa vista è interna e non viene aggiunta agli input pubblici di `source.api.read`. L'owner abilita solo fonti e versioni compatibili. La risposta completa deve rientrare nel budget owner di 1 MiB.

| Risposta owner | Significato |
|---|---|
| `analysisId` | Identificatore MCP esadecimale a 64 caratteri, anche per la ripresa |
| `model` | Fotografia chiusa. Il suo `analysisId` è l'UUID del contratto, vincolato alla pratica MCP alla prima lettura |
| `verifiedCatalog` | Versione, publicationSetId e hash della release verificata da Semantic. MCP confronta il digest configurato e i tre valori del modello |
| `evidenceVerified` | Attestazione dell'owner sulle prove native della fotografia corrente. In assenza di un riscontro positivo MCP si ferma |
| `reviewUrl`, `reviewExpiresAt` | Link THS emesso dall'owner per la revisione e scadenza RFC 3339. L'origine deve corrispondere alla configurazione. Il link non viene salvato nel profilo |
| `verifiedReceiptRef` | Riferimento che Onboarding ha verificato su materiale APPROVAL-01…04. Obbligatorio e uguale alla ricevuta di `ATTESA_LOTTO` |

Questa proposta richiede l'accordo dei titolari prima dell'attivazione. I digest locali controllano il contenuto. Solo i titolari possono verificare il materiale nativo e confermare la proposta. Le prove sintetiche non qualificano le rotte, le firme reali o la custodia THS.

## Conversazione e persistenza

1. Il piano fissa la prima fotografia, il profilo e il catalogo. La ricerca `source.analysis.read` con `view=SEARCH` ammette `term` e cerca nei puntatori, nelle descrizioni e negli IRI delle letture pubblicate già presenti nel piano.
2. `view=COMPARE` affianca destinazioni, percorsi orientati e motivi sulle stesse foglie. `alternative` seleziona l'indice dell'alternativa, con default zero. I dati della fonte, la risposta THS e i commenti rimangono in `data`. Le pagine usano `expectedRevision` e l'offset restituito da MCP. Una pagina non rappresentabile blocca l'avanzamento.
3. `source.analysis.decide` accetta `rowAction=PROPOSE` con `analysisId`, `expectedRevision`, `basisHash`, `commandKey`, `readingHash` e `reason`. La scelta è il piano corrente oppure l'impronta opaca dell'alternativa relativa a quella base. La proposta resta in MCP. `VERIFY` usa gli stessi identificatori con una nuova chiave, senza scelta o testo. Rilegge le prove dell'owner. L'alternativa richiede riesame THS e non può ereditare la verifica del piano originario.
4. `WAIT_FOR_HUMAN` contiene un riferimento firmato per `ouf.wait` e una scadenza limitata dal link e dal mandato. Ogni osservazione ricontrolla i diritti. In un'altra chat dello stesso ambito basta `source.analysis.read` con `analysisId`. La rettifica deve riferirsi alla base precedente e includere le dipendenze di entrambe le versioni. Il nuovo confronto mostra anche la destinazione precedente. `ATTESA_LOTTO` richiede la conferma sulla nuova base, piano e regole invariati rispetto all'ultima verifica, oltre ai quattro obblighi differiti.
5. Le transizioni usano `profile_analysis.profile` in modalità isolata `API_SCHEMA_V1`, la revisione locale come controllo di concorrenza e la revisione owner per i comandi. Ricevuta e stato cambiano nella stessa transazione. Una ripetizione restituisce la ricevuta registrata, con un passo di ripresa se nel frattempo lo stato è cambiato. Una chiave riutilizzata con contenuto diverso produce `IDEMPOTENCY_KEY_REUSE` nell'ambito della capability e dell'identità. Nessuna chiamata owner sotto lock. Nessuna nuova migrazione o coda.

## Matrice PET D-082

| Requisito | Evidenza locale | Da qualificare |
|---|---|---|
| MCP 1.4, separazione HUMAN e THS, D-071 e D-081 | `TestRowModelStations` copre doppia lettura, proposta, revoca, nuova chat, rettifica e conferma superata | Ricevute native, decisione THS e propagazione della proposta fra moduli |
| Matrix 1.7, autorizzazione e mandato per analisi | `TestRowModelAPIStartSwitch`, `TestRowModelStations` e test di costruzione dei passi owner | Firma Gateway, policy Authorization, rinnovo e revoca in esercizio |
| D-085, limiti e ripresa | Test SDK in memoria, 8 campi e 8192 byte inclusa la busta, attesa firmata e replay | PostgreSQL popolato, concorrenza fra repliche, indisponibilità prolungata, due client reali |
| D-135, profilo e impronte | `TestRowModelVectors`, `TestRowModelCanonical` e `valida.py` sui vettori sintetici | E2E e banco cieco. Le prove CSV e grafo usano l'oracolo offline del contratto |

Spegnere il profilo prima del ritorno e isolare le pratiche nuove. Il predecessore sorgente è `771a072dec0ededea86264996b42771a2a6c41be`. Restano invariati gli archivi e il riferimento di scrittura CSV. I test locali non costituiscono una prova di ritorno dell'immagine, di conformità ufficiale o di rilascio.
