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
`closedByOther`, in chat compare il giorno UTC della chiusura senza il nome
del collega. I link richiedono l’origine HTTPS configurata e il percorso
`/trusted-human/published-data/?practice=<uuid>` della pratica. Per un
doppione Onboarding può indicare la pratica precedente. MCP usa soltanto
il campo strutturato. Il messaggio contiene il link intero se rientra
nei 400 caratteri. I link restano fuori da registri e checkpoint.

MCP legge solo aggregati. Le pagine delle righe restano nella THS.
Su 404 o 409 di una lettura CSV, MCP ripete una sola volta la richiesta
con gli stessi riferimenti, se il servizio non ha indicato di attendere.
Se il problema persiste, segue la normale attesa con ripresa di `ouf.wait`.
La ripresa non ripete il tentativo immediato.

Il test Go `TestCSVStartWithoutEnvironmentAndLostCreate/normal/next-only`
usa sessioni nuove e confronta le risposte serializzate. Il sottotest
`normal/PublishedDataPostgres` richiede un PostgreSQL isolato con
`MCP_TEST_DATABASE_URL` e controlla che la rilettura rispetti la rimozione
del campo e lasci invariato il checkpoint. Entrambi simulano Onboarding.
