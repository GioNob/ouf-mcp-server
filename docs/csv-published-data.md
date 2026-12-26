# I tuoi dati pubblicati

Per leggere un CSV già caricato, riparti da `source.analysis.read` con vista
`ROW_MODEL` e segui `next`. Il conteggio delle righe viene dalla ricevuta
UDP di sei campi. MCP tratta `visibleHash` come un valore opaco.

Dopo la verifica della ricevuta, MCP ritrova la pratica della persona,
verifica fonte, pubblicazione e tipo e rilegge la proiezione privata
di Onboarding con i permessi correnti. Accetta lo stato `PASS` della
stessa analisi e pratica, di versione almeno pari a quella verificata.
`publicColumns` indica quante colonne sono pubbliche adesso. Il piano
serve solo a verificare il limite superiore. Senza il numero di Onboarding
la chat omette il conteggio delle colonne.

Per cambiare la visibilità o ritirare il file, la chat indica `visibilityUrl`.
La pagina verifica i permessi e raccoglie la decisione. Se arriva
`closedByOther`, in chat compare il giorno della chiusura, nel fuso di
`OUF_DISPLAY_TIME_ZONE`, senza il nome del collega. I link richiedono l’origine HTTPS configurata e il percorso
`/trusted-human/published-data/?practice=<uuid>` della pratica. Per un
doppione Onboarding può indicare la pratica precedente. MCP usa soltanto
il campo strutturato. Il messaggio contiene il link intero se rientra
nei 400 caratteri. I link restano fuori da registri e checkpoint.

MCP legge solo aggregati. Le pagine delle righe restano nella THS.
Su 404 o 409 di una lettura CSV, MCP ripete una sola volta la richiesta
con gli stessi riferimenti, se il servizio non ha indicato di attendere.
Se il problema persiste rilegge la pratica, perché UDP dà la stessa
risposta quando i dati stanno cambiando e quando non torneranno da soli.

| La pratica dice | 404 | 409 |
|---|---|---|
| Nessuna risposta | attesa | attesa |
| Caricamento ancora in corso | attesa, poi la pratica | attesa, poi la pratica |
| Caricamento sospeso | subito la pratica | subito la pratica |
| Pubblicata, con colonne pubbliche o senza numero | attesa | attesa |
| Pubblicata, nessuna colonna pubblica | fine: `CSV_DATA_RESERVED` | attesa |
| Ritirata, revocata o fermata | fine, con il motivo | fine, con il motivo |
| Non è di questa persona, o la pubblicazione è un’altra | fine | fine |

L’attesa riprende da sola con `ouf.wait`, a intervalli crescenti. Per i primi
tentativi il testo dice che i dati stanno cambiando. Poi dice solo ciò che si
sa: adesso non sono leggibili, il chatbot riprova da solo e la persona può
chiedergli di riprovare. L’attesa termina dopo circa un’ora: i dati sono
salvati e la stessa lettura si può ripetere. Se il caricamento è ancora in
corso, `next` passa a `source.analysis.read`, che segue la pratica.
Quando la pratica li fornisce, il testo riporta il numero di colonne
pubbliche e il link anche durante l’attesa e alla fine.

Dalla risposta di Onboarding MCP legge i campi che conosce e ignora gli
altri. Un campo nuovo non nasconde il numero né il link. Resta chiusa solo
la prova della verifica (`verifiedIn`), che non accetta campi sconosciuti.

Quando Onboarding dichiara `workflowState` `WITHDRAWN`, il codice è
`CSV_WITHDRAWN`. Finché non lo dichiara, vale il testo della revoca. `CSV_DUPLICATE_WITHDRAWN` indica invece un doppione la cui
pubblicazione precedente è stata ritirata.

Il test Go `TestCSVStartWithoutEnvironmentAndLostCreate/normal/next-only`
usa sessioni nuove e confronta le risposte serializzate. Il sottotest
`normal/PublishedDataPostgres` richiede un PostgreSQL isolato con
`MCP_TEST_DATABASE_URL` e controlla che la rilettura rispetti la rimozione
del campo e lasci invariato il checkpoint. Entrambi simulano Onboarding.
