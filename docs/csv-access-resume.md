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

## Cambio della versione dei permessi

La versione riguarda i permessi di tutti. Da sola non chiude un'analisi. `Coordinator.SettleEpoch` in [epoch.go](../internal/analysis/epoch.go) è l'unico punto che decide, a ogni lettura, comando o ripresa in background. Vale per i file CSV, i lotti e le API verticali.

| Fatti | Esito |
|---|---|
| Versione invariata | Prosegue. |
| Versione nuova, stessa autorità dell'apertura, permessi necessari ancora concessi | Salva la versione nuova e prosegue sulla stessa analisi. |
| Un permesso necessario manca | Si ferma e nomina il permesso. Nulla viene salvato, quindi la prima lettura dopo il ritorno del permesso riprende. |
| Servizio dei permessi senza risposta, o versione che cambia fra due risposte | Attesa con ripresa. |
| Autorità non registrata, apertura non conclusa, mandato CSV scaduto o chiuso | L'analisi resta chiusa. Si riapre dal file salvato, oppure si segue soltanto la pratica già inviata. |
| Persona, Ente, client o permessi della sessione diversi dall'apertura | Rifiuto. |

I permessi necessari dipendono dalla fase. Durante la ricerca servono anteprima, lettura della pratica, invio della proposta e ricerca dei significati. Con una proposta in verifica, in scheda o in caricamento bastano anteprima e lettura della pratica. Un permesso che la sessione non aveva all'apertura non è richiesto.

`profile.policyEpoch` resta la versione dell'apertura, perché identifica analisi e mandato. `profile.currentEpoch` contiene l'ultima versione accettata. `MoveBatchEpoch` la scrive sotto il blocco dell'analisi solo se quella salvata è ancora quella letta, e nella stessa transazione riapre i soli arresti dovuti ai permessi. Le prove di colonna della versione precedente seguono il rinnovo descritto in [csv-attempts.md](csv-attempts.md). Ogni chiamata a un titolare resta autorizzata al momento.

`source.analysis.plan` su un file con un'analisi CSV ancora aperta della stessa persona riprende quell'analisi.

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
