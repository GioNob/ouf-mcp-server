# Ripresa della revisione degli accessi CSV

Per una pratica con `accessPolicyRef = urn:ouf:csv:access:v1` nel pin congelato, MCP legge prima la pratica. La tabella usa gli stati pubblici di `RowCsvPractice.progress` e `RowCsvExecution.publicState`. Dopo un riavvio si possono saltare osservazioni, anche dalla scheda originaria a una nuova revisione già conclusa.

| Stato osservato | Controlli e ripresa |
|---|---|
| VERIFYING | Ricostruire la selezione dalla proposta originaria senza `plan.change`. Pin corrente, nessuna ricevuta. Attendere. |
| VERIFIED (PASS) | Modello PASS, ricevuta e pin corrente. Attendere la nuova scheda di accesso. |
| BLOCKED con modello BLOCKED | Ricevuta, pin e regole fallite. Consentire la correzione. |
| IN_REVIEW | Modello PASS, ricevuta e pin. Usare soltanto la scheda valida appena letta. |
| IN_REVIEW con scheda scaduta | Stessi controlli. Rinnovare solo se Onboarding la dichiara rinnovabile. EXPIRED riguarda la scheda. |
| CHANGES_REQUESTED | Modello PASS, ricevuta, pin e segnalazioni. Attendere una nuova proposta con risposta. |
| STALE | Nessun modello leggibile. Verificare la base ricostruita e il pin. A pin invariato correggere il piano, con successore valido riaprire la scelta della classe atomicamente. |
| REJECTED | Pin e modello chiusi. Verificare identità, versione, base e riferimento della ricevuta. Fermarsi senza pubblicare. |
| APPROVED, CANDIDATE_FROZEN, RESERVED, PUBLISHED, INSTALLED, AUTHORIZED, OUTCOME_READY, VISIBLE | Anche dopo il salto VERIFYING → APPROVED, confrontare modello PASS, catalogo congelato e ricevuta. Il pin è chiuso. Seguire solo la pubblicazione associata. |
| HELD con `CSV_DUPLICATE` prima dell'approvazione | Una pubblicazione precedente della stessa persona contiene gli stessi dati. Spiegarlo e fermare le riletture automatiche. Una rilettura richiesta in chat non consuma tentativi e riprende da PASS, IN_REVIEW, CHANGES_REQUESTED o REJECTED. |
| HELD dopo approvazione, BLOCKED con modello PASS | Stessi controlli della conferma. Attendere con il budget residuo oppure fermarsi in EXECUTION_BLOCKED. |

Una ricevuta già verificata resta vincolata alla stessa revisione. A ogni nuova selezione si azzera la ricevuta, si conserva il comando originario e si esclude il riuso delle ricevute precedenti. Il test `TestCSVStartWithoutEnvironmentAndLostCreate/access` riparte dai checkpoint serializzati.

## Contenuto già pubblicato

Onboarding lo segnala con `next` BLOCKED e `reasonCode` `CSV_DUPLICATE`. MCP non registra una chiusura definitiva: la pubblicazione precedente può essere ritirata.

| Momento | Comportamento |
|---|---|
| Apertura, anche ripresa | Fermarsi prima di pin, profilo e ricerche. Non salvare la pratica. Lo stesso comando prosegue dopo il ritiro. |
| VERIFYING | La verifica avviata si conclude. |
| PASS o IN_REVIEW | Passare a HELD senza scheda. Le transizioni della tabella precedente valgono soltanto se l'approvazione non è mai stata osservata. |
| HELD dopo l'approvazione | Ammettere solo la pubblicazione in avanti, la chiusura o STALE. |

Dopo ogni uscita da HELD la preparazione della scheda usa un nuovo comando, perché il registro locale può contenere la risposta ricevuta durante l'arresto.

## Vocabolari non riconosciuti

Il 422 `CODELIST_ABSTAIN` descrive una sola colonna. MCP legge poi `vocabularyRefusal` dalla pratica e lo accetta solo per la stessa revisione, la stessa base e colonne con una proposta di vocabolario. Se la lettura non riesce resta valida la colonna del 422. La proposta successiva esclude insieme tutti i vocabolari indicati. Un esito inconcludente non esclude alcun vocabolario.
