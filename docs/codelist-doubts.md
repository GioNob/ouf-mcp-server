# Valori dubbi: avviso e link alla scheda

`OUF_MCP_CODELIST_DOUBTS_ENABLED=true` aggiunge lo strumento `source.values.doubts.read` (capability e scope
`codelist.doubt.count`). Per difetto è spento: catalogo, impronta e istruzioni iniziali restano identici.
Prima accendere UDP e Gateway. `MCP_TABLE_REVIEW_ORIGIN` è l'origine HTTPS della scheda.

| `view` | Quando | Risposta |
|---|---|---|
| `NOTICE` | Una volta, all'inizio della conversazione | L'avviso del giorno. UDP lo dà una sola volta al giorno a ogni persona |
| `SUMMARY` | Su richiesta della persona | Conteggi e titoli delle colonne. Il collegamento a `/trusted-human/codelist-doubts/` è riservato a chi può decidere. |

Per proporre una decisione MCP verifica con la policy corrente sia `codelist.doubt.read` (READ) sia
`codelist.doubt.decide` (COMMAND). Non esegue queste operazioni. Se manca una delle due autorizzazioni
o la verifica non è disponibile, riferisce i conteggi e affida la scelta al responsabile dei vocabolari.
Il solo scope di conteggio non abilita la decisione. La scheda verifica nuovamente i diritti della persona.

La chat non riceve mai valori, contesto o voci proposte. MCP copia solo i campi noti, quindi un campo in più del
proprietario non arriva alla chat. Un avviso non dovuto, negato o non disponibile non interrompe la conversazione.
Una richiesta esplicita riporta invece l'errore. La scelta avviene solo nella scheda, quindi `next` è `DONE`: la chat
non aspetta e non rilegge.

Un permesso può valere per una fonte o per un'etichetta di accesso, che questa lettura non può indicare. MCP controlla
la persona, il ruolo e lo scope. UDP controlla fonte ed etichetta di ogni colonna prima di contarla.
