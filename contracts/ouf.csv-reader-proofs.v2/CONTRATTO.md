# ouf.csv-reader-proofs.v2

Prova dei lettori per le colonne CSV, con le date italiane `gg/mm/aaaa` (`DATE_DMY_V1`) e `gg-mm-aaaa` (`DATE_DMY_DASH_V1`). Affianca `ouf.csv-reader-proofs.v1` e non la sostituisce: le pratiche aperte in v1 restano in v1.

Tutto ciò che questo documento non cita resta come nel `CONTRATTO.md` della v1: canonicalizzazione, impronte, corrispondenza R1, codici di errore, sonde, ripresa. Gli esempi sono sintetici.

## File

| File | Contenuto |
|---|---|
| `01.json` | Caso completo: CSV, sorgente, P (`proofs`), S (`transport`), `fullHash`, `proofHash` |
| `vectors/01-*` | Gli stessi quattro materiali, separati |
| `vectors/date.json` | 28 colonne di prova per le date |
| `proofs.schema.json`, `transport.schema.json` | Schemi chiusi di P (privato) e S (trasporto) |
| `binding.schema.json`, `vectors/02-binding.json` | Corrispondenza R1, con gli stessi campi e casi della v1 |
| `vectors/v1-01.json` | Copia esatta di `01.json` della v1, per il controllo di non regressione |
| `impronte.json` | Impronte attese del caso completo e SHA-256 dei file |

`node verify.mjs` ricalcola tutto dalle celle, senza dipendenze. Se accanto c'è la cartella della v1, ne controlla anche `01.json`. Lo SHA-256 dei byte di `01.json` è `9783d9d239b6918ea0b8a5c2c093ececa5d3c42aabe2f0e700bc491f6cbd2503`.

Copiare la cartella senza ricodificare i file e con fine riga LF (`.gitattributes`: `contracts/ouf.csv-reader-proofs.v2/** text eol=lf`).

## Differenze dalla v1

Ogni colonna ha due chiavi in più, **entrambe obbligatorie**:

```json
"DATE_DMY_V1":      {"validCount": 2, "invalidCount": 0, "ambiguousCount": 0},
"DATE_DMY_DASH_V1": {"validCount": 0, "invalidCount": 2, "ambiguousCount": 0}
```

- In P ciascuna ha anche `min` e `max`, in forma `aaaa-mm-gg`, nulli se `validCount` è 0.
- `INTEGER_V1` e `DATE_ISO_V1` hanno gli stessi campi e lo stesso significato della v1. `DATE_ISO_V1` non ha `ambiguousCount`.
- Una colonna ha quindi 8 campi in P e 9 in S.
- `columnHash = H([P.contract,P.profileHash,C])`, dove C è la colonna di P completa di estremi. `proofHash = H(S)`. Il nome del contratto è quello della v2: le impronte non coincidono mai con quelle della v1.

**Lettori italiani.** Dopo il trim Unicode il valore ha esattamente due cifre, separatore, due cifre, lo stesso separatore, quattro cifre, tutte ASCII. Il giorno deve esistere nel calendario gregoriano e l'anno è fra 0001 e 9999. Non sono date una cifra sola (`3/4/2026`), il punto, l'anno a due cifre, l'ora in coda e gli spazi interni.

L'anno `0000` è sempre non valido nella prova, anche se alcuni lettori di conversione lo accettano con il trattino. La prova è più stretta e i lettori non cambiano.

## Regola di certezza

**Definizione di `ambiguousCount`**, calcolato per ciascuno dei due lettori italiani sui soli valori validi per quel lettore:

1. se almeno uno ha il giorno maggiore di 12, vale 0;
2. altrimenti è il numero di valori con giorno diverso dal mese.

Sono i valori che, letti come mese/giorno, darebbero un'altra data. Si contano le celle, ripetizioni comprese. I valori non validi non sciolgono il dubbio: in `10/22/1999`, `03/04/2026` il conteggio resta 1.

La classe della colonna dipende solo dai conteggi. `n` è `nonNullCount`.

| Classe | Condizione | Effetto |
|---|---|---|
| **Certa** | `n>0` e un lettore di data con `invalidCount=0` e `ambiguousCount` pari a 0 o assente | Lettura come data |
| **Dubbia** | `n>0` e un lettore italiano con `invalidCount=0` e `ambiguousCount>0` | Stessa proposta, da confermare: giorno/mese/anno oppure esclusione |
| **No** | Nessun lettore di data con `invalidCount=0`, oppure `n=0` | Non è una colonna di date |

- Il lettore si applica a tutta la colonna. Per questo un solo giorno oltre 12 chiarisce anche gli altri valori.
- Titolo, fonte e altre colonne non contano.
- Le forme sono disgiunte: ogni valore è valido per un lettore al massimo.
- Il dubbio non è un errore: la prova è valida e va portata fino alla persona.

## Controlli oltre lo schema

Restano quelli della v1. In più, per ogni colonna:

- `validCount + invalidCount = nonNullCount` per tutti e quattro i lettori, e somma dei `validCount` ≤ `nonNullCount`;
- `ambiguousCount` ≤ `validCount`;
- in P, se `ambiguousCount>0`, `min` e `max` hanno il giorno non oltre 12. Con un solo valore valido `min` e `max` coincidono.

## Limiti di dimensione

Byte UTF-8 della forma canonica, senza LF finale. Lo schema non può esprimerli: ogni modulo li verifica.

| Documento | Limite | Caso peggiore (512 colonne × 3906 righe) |
|---|---|---|
| S | 262.144, come la v1 | 250.191 |
| P | 1.048.576 (v1: 524.288) | 534.863 |

Restano i limiti della v1: 512 colonne, 10.000 righe, 2 milioni di celle.

## Convivenza fra v1 e v2

1. La create sceglie la versione con `readerProofsContract`. La versione resta legata alla pratica e non cambia più.
2. Ogni modulo legge il contratto **dal documento della pratica**, mai da una costante o da un interruttore. `typedColumns.contract`, `readerProofs.contract` e la busta della sorgente riportano lo stesso valore.
3. Si rifiutano una prova v2 dichiarata v1 e viceversa, una sola delle due chiavi nuove e un lettore italiano in una pratica v1.
4. Le prove v1 salvate non si convertono e non si ricalcolano.
5. L'interruttore che chiede la v2 riguarda **solo le aperture nuove**. Spento, le pratiche v2 proseguono.
6. Chi apre la pratica salva la versione scelta prima della chiamata e la riusa nei tentativi successivi, con la stessa `commandKey`. Campo assente significa v1.
7. Prima si rilasciano i moduli che accettano entrambe le versioni, nell'ordine Semantic, Gateway, Onboarding, MCP. L'interruttore si accende in un rilascio successivo, così anche la versione a cui si torna conosce la v2.

**Sonde HEAD.** Restano `OUF-Ready-Profile: ouf.csv-reader-proofs.v1` anche per le pratiche v2. Il valore identifica il protocollo della sonda, non la versione della prova. Non esiste un profilo di sonda v2.

## Vettori delle date

Ogni vettore è una colonna a sé, con `ordinal` 0 e il `profileHash` sintetico in testa al file. `cells` è un elenco di celle già estratte dal CSV, non un file: in un CSV vero le righe del tutto vuote non contano. Gli spazi nelle celle e i caratteri non ASCII sono scritti come escape.

| Campo | Significato |
|---|---|
| `class` | `CERTA`, `DUBBIA` o `NO` |
| `completeReader` | Unico lettore senza valori non validi, oppure `null`. Nel vettore 28 è `INTEGER_V1`, quindi la classe è `NO` |
| `dates` | Per ogni cella l'unico lettore che la riconosce come data e il valore convertito, oppure `null` |
| `proofsColumn`, `transportColumn` | Colonna attesa in P e in S, con `columnHash` |

`dates` serve anche a chi converte i valori. Fa eccezione il vettore 25: la prova rifiuta l'anno 0000, mentre un lettore di conversione può accettare `01-01-0000`.
