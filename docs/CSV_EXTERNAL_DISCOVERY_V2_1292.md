# Ricerca esterna CSV nel connettore MCP

## Attivazione

La V2 è spenta per impostazione predefinita. Richiede la revisione dei significati,
il worker delegato dei target, un mandato valido, `OUF_ANALYSIS_LIVE_CATALOGS_ENABLED=true`
e `OUF_CSV_EXTERNAL_DISCOVERY_V2_ENABLED=true`. Attivarla solo dopo la qualifica
congiunta di Gateway, Onboarding e Semantic. I checkpoint V1 restano V1.
Spegnere la V2 sospende i suoi checkpoint e non autorizza il passaggio a V1.

Per D-155, anche con V2 spenta la ricerca live ammette 256 candidati esterni distinti e rispetta ogni `pollAfterSeconds` rappresentabile, anche oltre 24 ore.

## Percorso per colonna

1. Dopo la ricerca locale in OntoPiA e nei termini comuni ouf, una colonna
   priva di risultati specifici può avere solo alternative generiche oppure
   un'esclusione provvisoria. Il worker osserva la scheda in revisione e
   interroga `MEANING_METADATA_V2` anche con altre scelte ancora aperte.
   Esclusione HUMAN e riservatezza esplicita impediscono la ricerca.
2. Solo `ALLOWED` con selettori, impronta canonica e lessico verificati
   consente di costruire `MeaningEvidenceV2`. La chiave Semantic deriva da
   operazione, generazione, parole controllate e tipo di artefatto. Il Gateway
   verifica la prova e la rimuove prima della chiamata a Semantic.
   La rilettura `MeaningAuthorityV1` compete a Semantic attraverso il Gateway.
3. `WAIT_CLASSIFICATION`, `WAIT_HUMAN` e `LOCAL_ONLY` non contengono
   identificativi di operazione. La scheda deve leggerli da Onboarding.
   MCP conserva lo stato, ripete la lettura nei primi due casi e termina nel terzo.
4. Dopo l'ammissione il canale delegato `row-model/propose` riceve
   `discoveryUpdate` con sequenza crescente. Gli stati previsti sono
   `QUEUED`, `SEARCHING`, `RETRY_WAIT`, `PARTIAL`, `CANDIDATE_AVAILABLE`,
   `NO_MATCH`, `BLOCKED` e `CANCELLED`. La proposta richiede un assessment
   FIT valido e l'evidenza del provider per la colonna. Solo una ricerca
   completa con `NO_MATCH` registrato può sbloccare il suggerimento di
   un termine nuovo. Un risultato troncato resta incompleto.
5. Le offerte ordinarie e le scelte rimangono invariate. Dopo la decisione
   HUMAN e l'eventuale pubblicazione, il percorso `meaningTargets`
   verifica la revisione pubblicata. Solo con V2 attiva sono ammesse conferme
   già conservate dall'owner in una revisione ancora aperta con conteggi
   coerenti. Con V2 spenta si applica il controllo precedente al task 1292
   (zero conferme, revisione aperta) e la ricerca supplementare sospesa
   non modifica il suggerimento ordinario.

## Ripresa e riconciliazione

Il JSONB privato della pipeline conserva risultato e consegna nella stessa
scrittura, con controllo della revisione e di `LiveSerial`. Il worker prenota
il tentativo prima della chiamata e rilascia la transazione. Prima dell'invio
salva il passaggio da `PREPARED` a `RECONCILE_REQUIRED`. Se si riavvia o
perde la risposta, legge la ricevuta con `RowReconcile`, la stessa chiave e
l'impronta canonica di `["PROPOSE", arguments]`. Solo un `UNKNOWN` del
contratto `ouf.csv.discovery-update.v1` con chiave e impronta corrispondenti
riabilita l'invio incerto. Una ricevuta estranea blocca quella consegna.
Una challenge sostituita a versione crescente rende obsoleto il risultato.
In questo caso anche l’`UNKNOWN` ordinario, dopo la verifica congiunta dei due
giornali in Onboarding, consente di ritirare il comando e riclassificare
la nuova scheda. L’impronta lega chiave, pratica, analisi e lotto.
La scheda scaduta non riceve altri invii.
Il worker riconcilia prima ogni invio incerto. Con la scheda valida rimette
la colonna eleggibile in classificazione, anche da un checkpoint `STALE`.
Non prolunga la challenge. Un salvataggio parziale sulla stessa scheda
richiede la rilettura dell'autorità prima di aggiornare la versione di una
consegna ancora da inviare.

### Compatibilità e ripresa

- Una pagina compatta può occupare 4.096 byte, fino a 16.384 con un solo
  candidato. La denominazione conserva fino a 90 caratteri Unicode.
  Le IRI oltre 2.048 byte UTF-8 vengono scartate e conteggiate separatamente.
- Se la prova di `NO_MATCH` riceve 409 `ASSESS_RECEIPT_EXPIRED`, MCP
  rivaluta tutti i candidati negativi della ricerca prima di ripetere la
  prova. Il conflitto non distingue le singole ricevute. Un 503 resta
  un’attesa con riconciliazione se l’esito dell’invio è incerto.

- L'inventario delle fonti consultate ammette `ONTOPIA_MIRROR` oltre
  ai 16 cataloghi esterni. Il mirror non è un provider adottabile.
  Il limite di 256 candidati consente anche pagine da un solo candidato.
  Restano i controlli sui cursori ripetuti, sulle pagine e sui conteggi.
- `NO_CREDIBLE_CANDIDATE` è compatibile con zero candidati. Esclusioni,
  troncamenti, attese e prove incomplete continuano a impedire la prova di
  assenza. Solo la ricevuta `RECORDED` per `NO_MATCH` abilita il suggerimento.
- Su 409 `ASSESS_RECEIPT_EXPIRED` si rivaluta il candidato. Su 409
  `DISCOVERY_RELEASE_CHANGED`, anche per `NO_MATCH`, si rilegge il pin
  corrente. Si ammette il medesimo pin o un successore valido con gli
  stessi selettori del file. Il nuovo catalogo vale solo per la ricerca
  supplementare. La bozza ordinaria conserva il proprio pin.
- In entrambe le ripartenze (scheda o release), Onboarding decide se
  chiedere di nuovo conferma. Serve un nuovo `ALLOWED` con operazione,
  generazione e prova aggiornate. Se torna la vecchia autorità si ripete
  la lettura, senza inventare chiavi Semantic. Il JSONB conserva la storia
  delle generazioni, le impronte delle consegne, la sequenza, i tentativi
  cumulativi e l'incidente. Il nuovo invio rispetta la scadenza precedente,
  anche se la classificazione può già procedere.
- Il limite di `pollAfterSeconds` deriva dalla rappresentabilità della
  scadenza UTC nel checkpoint RFC 3339. La conversione non passa da una
  durata in nanosecondi. Tra le scadenze valide prevale la più tarda.

Per D-155 le attese temporanee V2 proseguono oltre 128 tentativi e 24 ore.
Si riusa il ritardo progressivo di 5, 15, 60, 300 e 900 secondi con jitter
e si rispetta la scadenza indicata dall'owner. La pipeline condivide le
attese per canale o per singolo provider identificato e conserva il numero
di colonne coinvolte. Lo stato operativo espone `CSV_DISCOVERY_WAIT`.
La correlazione è circoscritta alla bozza. Mancano prove di correlazione
tra pratiche diverse e di ripresa sotto carico reale.

## Prove e dipendenze

- `internal/analysis/testdata/d-external-v2.json` corrisponde alla fixture
  Semantic 1289 `discovery/external-v2.json`. I documenti in
  `d-delivery-v2.json` derivano dalle fixture Onboarding 1291
  `discovery/external-v2.json` e `discovery/offers-v2.json`. Per il task 1309
  la consegna usa il binding di `d-owner-proof-tenant.json` (copia di
  `discovery/owner-proof-tenant.json` di Semantic) e la nuova impronta
  `PROPOSE` anche per `UNKNOWN`. `TestExternalV2Contract` verifica le due
  query con tenant e le rispettive impronte. La rotta della prova
  rimane di competenza di Onboarding, senza chiamate dirette da MCP.
- `TestExternalV2DelegatedDelivery` usa un Gateway simulato e ricarica
  la pipeline tra osservazioni. Prima dell'attivazione occorre qualificare
  la variante di proposta e la riconciliazione delle ricevute nel Gateway,
  inclusa l'assenza esplicita nel registro supplementare.
- Le prove PostgreSQL dedicate sono `TestCSVPostgresLiveDeliveryFence`
  (incluso `TestCSVPostgresLiveDeliveryFence/Reclassification`)
  e `TestCSVLiveIncidentScopeAndRecovery`. Ripetere anche
  `TestCSVPostgresMeaningReviewRestart` e `TestCSVPostgresTargetFence`.
  La compilazione non dimostra l'esecuzione delle query o il comportamento
  concorrente del database.
