# Stazioni MCP su ouf.row-model.v1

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

Per entrambe le scritture si riusa `source_api_intent`. La chiave di trasporto del progetto è l'UUID del modello. La proposta usa la `commandKey` ricevuta. Prima di inviarla MCP salva chiave, impronta e versione attesa con controllo di concorrenza. Dopo una risposta riuscita già registrata, la ripresa recupera il riferimento della pratica o il successo della proposta senza un nuovo invio. Una lettura pubblica per chiave non può restituire gli argomenti privati. Restano i budget persistenti della fonte API e la ripresa su richiesta. Un esito di trasporto ambiguo resta sospeso per riconciliazione. La guida non definisce una ricerca privata delle ricevute per chiave.

## Matrice PET D-082

| Requisito | Evidenza locale | Da qualificare |
|---|---|---|
| MCP 1.4, separazione HUMAN e THS, D-071 e D-081 | `TestRowModelStations` e `TestRowModelGatewayRoutes` coprono POST privati, confronto sede/ente, proposta, revoca, nuova chat, rettifica e conferma superata | Ricevute native, decisione THS e propagazione della proposta fra moduli |
| Matrix 1.7, autorizzazione e mandato per analisi | `TestRowModelAPIStartSwitch`, `TestRowModelStations` e test di costruzione dei passi owner | Firma Gateway, policy Authorization, rinnovo e revoca in esercizio |
| D-085, limiti e ripresa | Test SDK in memoria, 8 campi e 8192 byte inclusa la busta, attesa firmata, interruzione dopo i due comandi e replay | PostgreSQL popolato, concorrenza fra repliche, indisponibilità prolungata, due client reali |
| D-135, profilo e impronte | `TestRowModelVectors`, `TestRowModelCanonical` e `valida.py` sui vettori sintetici | E2E e banco cieco. Le prove CSV e grafo usano l'oracolo offline del contratto |

Spegnere il profilo prima del ritorno e isolare le pratiche nuove. Il predecessore sorgente è `771a072dec0ededea86264996b42771a2a6c41be`. Restano invariati gli archivi e il riferimento di scrittura CSV. I test locali non costituiscono una prova di ritorno dell'immagine, di conformità ufficiale o di rilascio.
