# ouf.codelist-exchange.v3 · D-185

Onboarding mantiene il pacchetto. Copiare i sette file insieme in UTF-8 senza BOM, LF.
Con Node 22 o successivo eseguire `node verify.mjs` offline e confrontare l'impronta di
`manifest.json` con quella del proprietario. Il manifesto copre i byte degli altri sei file.
`H` opera sul JSON canonico OUF, chiavi ordinate per unità UTF-16, array in ordine,
interi esatti, SHA-256 con prefisso `sha256:`. Vietati nomi duplicati e coercizioni.

## Lettura e differenze dalla v2

`routes.json` mantiene versi, metodi, percorsi, scope, stati di successo, chiavi e attese 202.
Per richiesta, risposta e alternativa 422 usare il frammento `#/$defs/<nome>` di
`exchange.schema.json`. Restano query GET, intestazioni e corpi nulli v1. Ogni corpo
è limitato a 2 MiB UTF-8, anche prima della decodifica. In `vectors.json` ripartire dal caso
valido per ogni `reject` e applicare `set` al JSON Pointer `path`. In `native-vectors.json`
le varianti provano solo la forma, l'assenza di `set` elimina il campo.

* Il catalogo riceve soltanto `{"extensions":["ouf.codelist.v3"]}`. Stesso profilo singolo
  in tutti i punti negoziati e nelle risposte VERIFY. `stage` è locale. HEAD conserva
  `OUF-Ready-Profile: ouf.codelist.v1`. Vietati cambio di profilo e ripiego automatico.
* O conserva la proposta originale, senza vie, con il campo principale per primo.
  Il pin attesta `H({evidenceHash,proposal})` con `evidenceHash = H(evidence)`.
  S confronta contesto, proposta, profilo, conteggio e impronta tra pagine e comando finale.
  Massimo 100.000 osservazioni, 512 per segmento. `pageHash` copre il segmento senza
  `pageHash`. Il pin non espone i dati temporali. Il contesto chiuso v3 ammette
  `sourceCurrent` e `observedDate`, ripetuti dalla ricevuta. `confirmedDateField`
  resta locale a O perché assente dallo schema immutabile. Per FIELD_DATE vale `validity.field`.
* S sceglie le vie. O confronta campo, validità e target con la proposta. Solo lo schema
  può cambiare entro i vocabolari ammessi dal catalogo fissato. Ogni via usa un campo
  proposto con i suoi segnaposto e, per LABEL, la stessa politica. `ignoreEmpty` può
  restringersi. `dependsOn` coincide con gli altri campi usati più il campo data.
* VERIFY restituisce `extensions` e `summary`. VERIFIED e VERIFIED_PARTIAL richiedono
  anche `receipt` e `published`. ABSTAINED richiede un motivo, esclude la regola e
  consente solo una ricevuta INCOMPATIBLE. MCP riceve nelle buste v1 soltanto riepiloghi
  della verifica. Anche UNVERIFIED richiede il motivo. Testi controllati, mai originali,
  esempi, impronte o riferimenti alle prove.
  In `VERIFY_ABSTAIN.history`, `withReceipt` è il corpo alternativo con ricevuta negativa.
  `assessedRule` è interna al test di S e non viaggia nella risposta. La variante con
  lettori usa anche un campo ausiliario e produce una verifica parziale.
* Indice nudo, manifesto a −1 e pagine 0–65535. Verificare `H(page)`, snapshot ricostruito
  e `H(manifest senza indexHash)`. Una pagina oltre 2 MiB degrada solo il vocabolario
  con motivo LIMIT. Artefatti in `{kind,digest,content}` con `digest = H(content)`.
* Il caso CSV lega OPEN, proposta, verifica, riepilogo, indice, artefatti, PREFLIGHT
  (ack con solo `preflightHash`), CHECK dei due lettori e recupero. Le varianti API e
  CSV con lettori hanno pin distinti. `CHECK_I.history` contiene i corpi collegati fuori
  dalla matrice v1. ASSESS O→S porta la base, callback S→O il modello e il manifesto.
  La ricevuta del callback include `next`, la risposta ASSESS solo versione, stato e riferimento.
  Nel modello aggiungere `evidenceRef` a `published`, nel bundle CHECK e INSTALL aggiungere
  `approval`. Tolto il rispettivo campo si valida lo stesso descrittore chiuso. INSTALL O→U
  conserva entrambe le attestazioni. La rilettura INSTALLED U→O lega il candidato e la
  prova UDP. La decisione O→I sul grant ha nove campi, dieci al rinnovo con consenso,
  senza `extensions`. Le fixture non conferiscono autorità.

## Celle e lotto

Ingestion e UDP applicano G14 alle etichette e l’uguaglianza esatta ai codici e ai numeri.
Per ogni colonna contare una volta la tupla di originali (dipendenze omesse equivalenti a null)
in `distinct`, con la frequenza in `rows`. In entrambi i casi
`total = positive + negative + doubt + missing`. Solo FIELD_MISSING alimenta missing.
Negativi e dubbi non producono relazioni. I dubbi restano da decidere e non bloccano
il caricamento. Originali, motivi e alternative rimangono nelle prove riservate.
Nel riepilogo di trasporto route, meaning ed explanation derivano solo dai conteggi.
La ricevuta INCOMPATIBLE corrisponde ad ABSTAINED con motivo.

## Errori e attese D-155

Rete, timeout, 401, 403, 404, 408, 425, 429, tutti i 5xx, 200 troncato o malformato,
IAM, disco o database indisponibili comportano attesa con ripresa automatica senza
scadenza. Attese di 5, 15, 60, 300 e poi 900 secondi anche per 429 senza intestazione. Rispettare Retry-After. Oltre soglia mantenere un solo incidente aperto e
riprovare all'intervallo massimo. Un documento ben formato con impronta errata resta
inutilizzabile, con incidente aperto e rilettura all'intervallo massimo.
400, 409 di deriva, 410 e 422 chiudono la sola versione con motivo visibile.
413 e 415 rifiutano il messaggio come in v1. Una nuova pubblicazione o un nuovo pin
ripartono automaticamente. Nessun blocco manuale della riga. Riconciliare effetti
incerti e ricontrollare le autorizzazioni prima di agire. La prova offline copre
il contratto, non qualifica i cicli di ripresa dei servizi.

## Indirizzo dei dati pubblicati

Dopo la pubblicazione visibile, la lettura riassunta della pratica (`chat`, seconda forma) può contenere `publishedDataUrl`: è l'indirizzo HTTPS della pagina riservata alla persona, con la sola `practice`. È assente prima della pubblicazione.
