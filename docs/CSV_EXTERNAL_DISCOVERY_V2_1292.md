# Ricerca esterna CSV nel connettore MCP

## Attivazione

La V2 è spenta per impostazione predefinita. Richiede la revisione dei significati,
il worker delegato dei target, un mandato valido, `OUF_ANALYSIS_LIVE_CATALOGS_ENABLED=true`
e `OUF_CSV_EXTERNAL_DISCOVERY_V2_ENABLED=true`. Attivarla solo dopo la qualifica
congiunta di Gateway, Onboarding e Semantic. I checkpoint V1 restano V1.
Spegnere la V2 sospende i suoi checkpoint e non autorizza il passaggio a V1.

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
   verifica la revisione pubblicata. Sono ammesse conferme già conservate
   dall'owner in una revisione ancora aperta con conteggi coerenti.

## Ripresa e riconciliazione

Il JSONB privato della pipeline conserva risultato e consegna nella stessa
scrittura, con controllo della revisione e di `LiveSerial`. Il worker prenota
il tentativo prima della chiamata e rilascia la transazione. Prima dell'invio
salva il passaggio da `PREPARED` a `RECONCILE_REQUIRED`. Se si riavvia o
perde la risposta, legge la ricevuta con `RowReconcile`, la stessa chiave e
l'impronta canonica di `["PROPOSE", arguments]`. Solo un `UNKNOWN` del
contratto `ouf.csv.discovery-update.v1` con chiave e impronta corrispondenti
riabilita l'invio incerto. Una ricevuta estranea blocca quella consegna.
Una challenge sostituita rende il risultato obsoleto. Un salvataggio
parziale sulla stessa scheda richiede la rilettura dell'autorità prima
di aggiornare la versione di una consegna ancora da inviare.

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
  `d-delivery-v2.json` provengono dalle fixture Onboarding 1291
  `discovery/external-v2.json` e `discovery/offers-v2.json`.
  `TestExternalV2Contract` ricalcola le impronte sui documenti.
- `TestExternalV2DelegatedDelivery` usa un Gateway simulato e ricarica
  la pipeline tra osservazioni. Prima dell'attivazione occorre qualificare
  la variante di proposta e la riconciliazione delle ricevute nel Gateway,
  inclusa l'assenza esplicita nel registro supplementare.
- Le prove PostgreSQL dedicate sono `TestCSVPostgresLiveDeliveryFence`
  e `TestCSVLiveIncidentScopeAndRecovery`. Ripetere anche
  `TestCSVPostgresMeaningReviewRestart` e `TestCSVPostgresTargetFence`.
  La compilazione non dimostra l'esecuzione delle query o il comportamento
  concorrente del database.
