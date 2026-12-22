# I tuoi dati pubblicati

Per un CSV, MCP usa il conteggio della ricevuta UDP verificata. Dopo
`READ_VERIFIED` può aggiungere «Puoi vedere i dati qui: …» a
`next.userMessage`. In `ouf.next-step.v1` il campo `human.reviewUrl` riguarda
una decisione umana. Questa risposta resta `DONE` con esito `SUCCEEDED`.

La chat può ripartire da `source.analysis.read` con vista `ROW_MODEL` e
seguire `next` fino a `urban.object.search`. MCP ritrova la pratica della
persona, verifica fonte, pubblicazione e tipo e legge la proiezione privata
di Onboarding con le autorizzazioni correnti. Accetta solo una risposta
`VISIBLE` della stessa analisi e pratica, di versione almeno pari a quella
verificata. Il link deve superare il controllo THS e coincidere con l’origine
HTTPS configurata e il percorso `/trusted-human/published-data/?practice=<uuid>`
della pratica. La pagina THS verifica i permessi di lettura.

Il link non entra negli argomenti, nei checkpoint o nei registri. MCP non
interroga la pagina né l’API delle righe. Se manca il campo, la lettura
fallisce, il link è invalido o il messaggio supererebbe 400 caratteri,
rimane il testo con il solo conteggio. Il link non viene troncato.

Onboarding omette il campo per difetto. Non esiste un interruttore MCP.
La ricevuta UDP e la lettura della pratica sono chiamate distinte. Per
scoprire la presenza del campo senza conservarlo, anche a funzione spenta
MCP effettua una lettura privata dopo la verifica della ricevuta di una
pratica riconosciuta. Questa lettura usa il normale controllo di accesso
e il budget di ammissione. Non sono previsti tentativi aggiuntivi per il link.

Il test Go `TestCSVStartWithoutEnvironmentAndLostCreate/normal/next-only`
usa sessioni nuove e confronta le risposte serializzate. Il sottotest
`normal/PublishedDataPostgres` richiede un PostgreSQL isolato con
`MCP_TEST_DATABASE_URL` e controlla che la rilettura rispetti la rimozione
del campo e lasci invariato il checkpoint. Entrambi simulano Onboarding.
