# Collegamenti fra elenchi nel chatbot

## Segnale da concordare con Onboarding

Il contratto 1268 §3.6 riserva `ReferenceQuestionsV1` alla sessione HUMAN in THS.
La sola pubblicazione del CSV e il numero di collegamenti visibili non provano
che ci sia una domanda. Nella worktree 1273, `RowCsvPractice` non comunica
ancora al chatbot se una verifica è necessaria.

La correzione proposta per il contratto è un booleano facoltativo
`referenceReviewPending` nelle risposte già autorizzate di
`ouf.managed-source.onboarding.read`, sia per la pratica sia per `ROW_MODEL`.
MCP lo riconosce con `OUF_ANALYSIS_REFERENCES_ENABLED=true`. Onboarding
deve restituire `true` solo se la persona può esaminare adesso una domanda
aperta per quella pratica e versione. Deve ricontrollare l’autorità corrente.
Un evento tecnico, una ricerca incompleta, una citazione aperta o una regola
già decisa non bastano. Se manca la prova si omette il campo. Un guasto
temporaneo segue l’attesa del proprietario, senza dichiarare conclusa la ricerca.

| Lettura verificata | Comportamento con il segnale positivo |
|---|---|
| Pratica in revisione | La persona vede una sola volta il link della scheda di conferma corrente. Rimane l’attesa già emessa. |
| Pratica visibile e attiva, anche riletta dopo il caricamento | Il caricamento resta concluso. Il messaggio invita a verificare i collegamenti su `/trusted-human/onboarding/references/?practice={UUID}` all’origine THS configurata. |
| Ricevuta della pubblicazione CSV | Il riepilogo usa la rilettura corrente di `ROW_MODEL` della stessa pratica e versione. Il segnale non entra nel checkpoint. |
| Revoca, selettori diversi o risposta riprodotta | Nessun nuovo invito. |

Il chatbot non legge le domande THS e non decide. Nessun nuovo permesso,
archivio, comando Semantic o tentativo di consegna. L'assenza del segnale
non dimostra che la ricerca sia terminata. Non c'è notifica spontanea fra
due letture della pratica.

## Consultazione e prove di integrazione ancora necessarie

Per una relazione attiva, `semantic.get` verifica l'identità dell'artefatto,
la revisione e la pubblicazione. Entrambi i versi di
`urban.object.related_search` usano `definition.iri`. Il verso `INBOUND`
parte dalla destinazione. Le pagine autorizzate non attestano dubbi privati.
Una continuazione scaduta o revocata non autorizza la pagina successiva.

Nella worktree 1271, `RelatedSearchService.page` emette `nextCursor`
solo quando `partial` è vero. Una pagina con `truncated=true` e
`partial=false` può quindi mancare del cursore richiesto da
`filter_related.lua` del Gateway e da MCP. UDP dovrebbe emettere un
cursore vincolato alla lettura anche in quel caso. Inoltre
`PageCursor.Invalid` indica HTTP 400. La continuazione divenuta obsoleta
richiede HTTP 409 con `REFERENCE_CURSOR_STALE` per dare l'indicazione di
ripartire dalla prima pagina. Verificare entrambi i casi sui moduli integrati.

Le fixture in `internal/analysis/testdata/reference-discovery` provengono
da Onboarding 1273. Le prove verificano le impronte sul JSON canonico e
usano i documenti privati solo per controllarne l'esclusione dalle risposte.
Con un PostgreSQL di prova e `MCP_TEST_DATABASE_URL`, eseguire anche

```sh
go test ./internal/kernel -count=1 -run '^TestCSVStartWithoutEnvironmentAndLostCreate$/^normal$/^PublishedDataPostgres$'
```

La qualificazione fra moduli deve partire senza definizioni precaricate,
provare entrambi gli ordini di pubblicazione e confrontare un elenco
invisibile con uno assente. Restano da verificare la disponibilità degli
esempi dopo la scadenza del file, le chiavi composte, i percorsi attraverso
più oggetti, gli omonimi, gli indirizzi liberi e le autorizzazioni circoscritte
per i dubbi. L'anteprima locale non prova una corrispondenza UDP. Le prove
MCP in memoria non qualificano il recupero dei servizi dopo un'interruzione.
