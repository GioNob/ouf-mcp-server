# ouf.csv-reader-proofs.v3

Prova dei lettori per le colonne CSV che ammette **poche celle illeggibili**. Una colonna di date o di interi conserva il suo tipo, e solo le celle illeggibili restano vuote nel dato tipizzato.

È uguale a `ouf.csv-reader-proofs.v2`, con due aggiunte: `partialRule` e `partial`. Tutto ciò che questo documento non cita resta come nel `CONTRATTO.md` della v2: canonicalizzazione, impronte, lettori, `ambiguousCount`, corrispondenza R1, sonde, ripresa. Le pratiche aperte in v1 e v2 restano nella loro versione. Gli esempi sono sintetici.

## File

| File | Contenuto |
|---|---|
| `01.json` | Caso completo di 104 righe: CSV, sorgente, P (`proofs`), S (`transport`), `fullHash`, `proofHash` |
| `vectors/01-*` | Gli stessi quattro materiali, separati |
| `vectors/partial.json` | 78 colonne di prova e 39 casi da rifiutare |
| `proofs.schema.json`, `transport.schema.json` | Schemi chiusi di P (privato) e S (trasporto) |
| `binding.schema.json`, `vectors/02-binding.json` | Corrispondenza R1, con gli stessi campi e casi della v2 |
| `vectors/v2-01.json` | Copia esatta di `01.json` della v2, per il controllo di non regressione |
| `impronte.json` | Impronte attese del caso completo e SHA-256 dei file |

`node verify.mjs` ricalcola tutto dalle celle, senza dipendenze. Se accanto c'è la cartella della v2, ne controlla anche i file e i 28 vettori di date. Lo SHA-256 dei byte di `01.json` è `65a25475cdb925da82fd0cd822792b364640566bb367a2e33b7eb5e8c9c68c02`.

Copiare la cartella senza ricodificare i file e con fine riga LF (`.gitattributes`: `contracts/ouf.csv-reader-proofs.v3/** text eol=lf`).

## Differenze dalla v2

Alla radice di P e di S, **obbligatorio**:

```json
"partialRule": {"minReadablePerMille": 990, "minValues": 100}
```

Sono interi, fra 900 e 1000 e fra 1 e 10000. La regola è scritta da chi apre la pratica e resta legata a essa. Chi verifica usa quella del documento, mai una propria.

In ogni colonna di P e di S, **obbligatorio**:

```json
"partial": true
```

- La radice ha 7 campi, la colonna 9 in P e 10 in S.
- `partial` è dentro `columnHash = H([P.contract,P.profileHash,C])`. `partialRule` non lo è: entra solo in `fullHash` e `proofHash`.

## Quando `partial` è vero

`n` è `nonNullCount`. `partial` è vero solo se esiste un unico lettore R con `validCount > 0` e valgono tutte:

1. `n ≥ minValues` e R ha `invalidCount > 0`;
2. `validCount × 1000 ≥ n × minReadablePerMille`, in interi e senza arrotondamenti;
3. `ambiguousCount`, `leadingZeroCount` e `overLimitCount` di R sono 0 o assenti;
4. nessuna cella non valida è in un altro formato.

Una cella non valida per R è **in un altro formato** se, dopo il trim Unicode:

| R | Condizione |
|---|---|
| `INTEGER_V1` | contiene almeno una cifra ASCII |
| lettore di data, cella **senza** la forma di R | contiene almeno una cifra ASCII |
| lettore di data, cella **con** la forma di R | l'anno è `0000` e giorno e mese formano una data vera. L'anno 0 è bisestile |

Ogni altra cella non valida è **illeggibile** e resta vuota nel dato tipizzato.

| Cella in una colonna `gg/mm/aaaa` | Esito |
|---|---|
| `n.d.`, `da definire`, `-` | Illeggibile: nessuna cifra |
| `31/02/2026`, `01/13/2026`, `00/00/0000` | Illeggibile: forma di R, data impossibile |
| `01/01/0000`, `29/02/0000` | Altro formato |
| `10/1999`, `ottobre 1999`, `dal 22.10.1999`, `22/10/1999 10:30`, `31-02-2026` | Altro formato: ha cifre e non ha la forma di R |

- La «forma di R» riguarda solo cifre e separatori, non il calendario.
- La cifra si cerca in tutta la cella, anche dopo un a capo.
- Le cifre non ASCII non contano come cifre.

## Lettore applicabile

R si applica alla colonna se `n > 0` e (`invalidCount = 0` **oppure** `partial` è vero e `validCount > 0`). È al massimo uno. In v1 e v2 `partial` non esiste e vale falso.

Le classi `CERTA`, `DUBBIA` e `NO` restano quelle della v2, con «R si applica» al posto di `invalidCount = 0`. Una colonna di date con `partial` vero è sempre certa.

Restano a parte i controlli su zeri iniziali, cifre e intervallo: valgono dopo la scelta del lettore.

## Limiti di dimensione

Byte UTF-8 della forma canonica, senza LF finale. Limiti di colonne, righe e celle invariati.

| Documento | Limite, come la v2 | Massimo |
|---|---|---|
| S | 262.144 | 258.444 |
| P | 1.048.576 | 543.116 |

`verify.mjs` trova il massimo provando ogni combinazione di lunghezze dei numeri. Si raggiunge con 512 colonne × 3906 righe.

## Vettori

Ogni voce di `vectors` è una colonna a sé, con `ordinal` 0 e gli altri campi della radice in testa al file.

| Campo | Significato |
|---|---|
| `partialRule` | Regola del vettore |
| `runs` | Celle come coppie `[cella, ripetizioni]`, nell'ordine. `rowCount` è la somma delle ripetizioni |
| `partial`, `reader`, `class` | Esito atteso, lettore applicabile (o `null`) e classe |
| `proofsColumn`, `transportColumn` | Colonna attesa in P e in S, con `columnHash` |
| `proofHash` | Impronta di S con questa sola colonna |

Le celle sono già estratte dal CSV: in un CSV vero le righe del tutto vuote non contano. Gli spazi ai bordi e i caratteri non ASCII sono scritti come escape.

Ogni voce di `negative` parte da un documento valido e applica `change`, in ordine: `path` porta al campo, `value` lo scrive, senza `value` il campo si toglie.

| Campo | Valori |
|---|---|
| `document` | `transport` e `proofs` di `01.json`, oppure `v2-transport`, cioè `transport` di `vectors/v2-01.json` |
| `rejectedBy` | `SCHEMA`: lo rifiuta lo schema della versione che il documento dichiara. `CELLS`: la forma è valida e lo rifiuta solo chi riconta le celle |
