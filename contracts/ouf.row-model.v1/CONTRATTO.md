# ouf.row-model.v1 · Contratto di conformità

Proposta sprint-05, D-135. Una fotografia per tenant, analisi, unità e revisione. Lo schema 2020-12 definisce la forma chiusa. `valida.py` completa le verifiche tra campi. Un documento valido può riportare un piano respinto.

## Scrittura e lettura

| Materiale | Chi scrive | Chi legge e per quale scopo |
|---|---|---|
| `tenant`, `analysisId`, `revision` | MCP identifica la pratica e conserva stazione e revisione. Onboarding vincola il mapping alla revisione accettata. | Tutti ricontrollano ambito, diritti e versione. |
| `source`, `evidence` | Onboarding profila file o metadati API tramite Gateway. Il titolare di ogni prova ne conserva l’originale. | MCP pagina la proiezione. Semantic valuta il profilo. Ingestion verifica i vincoli. |
| `catalog`, termini e mappe pubblicate | Semantic fissa release, publication set e ricevute. | Onboarding risolve i riferimenti e congela il contenuto. Ingestion verifica e applica. |
| `plan`, `change`, `approval` | Onboarding custodisce e compila. Il funzionario decide in THS. Le approvazioni dei termini restano a Semantic. | Semantic verifica il piano. MCP mostra gli effetti. Ingestion e UDP ricevono proiezioni versionate del bundle. |
| `result.rules` | Ogni `owner` emette le proprie prove. Onboarding riunisce gli esiti. | MCP guida la ripresa. THS mostra limiti e impegni. UDP decide la visibilità dopo i controlli. |

## Dalla fonte al piano

- `source.unitProfileRef` conserva i quattro campi nativi di Onboarding, incluso il suo `schemaHash`. Il nuovo `source.schemaHash` copre anche descrizioni e vincoli. Nei vettori coincidono. CSV usa `table:n`, intestazione ordinata, dialetto e statistiche complete. SCHEMA usa `collection:n`, operazione e tipo risolto, senza istanze o conteggi. Espandere solo riferimenti locali aciclici e rifiutare composizioni o vincoli non rappresentabili.
- `evidence.kind` distingue dichiarazioni della fonte (DECLARED), riscontri sui dati (OBSERVED), attestazioni (ATTESTED) e verifiche future (DEFERRED). `ref` individua il riscontro nel suo ambito. Un differito può documentare solo un obbligo.
- `plan.grain/roots/groups` traducono `Proposta` e `regole_record`. Gruppi disgiunti ed esaustivi. Tutti i filtri `when` devono valere, lista vuota per il residuo. Vietate eccezioni individuali sulla chiave. Componenti ordinate, fino a tre. Chiave vuota per identità gestita nel lotto. Per API usare scalari obbligatori, non nulli e non ripetuti. L’unicità resta da misurare.
- `nodes` traduce `modello`. Concatenare i tratti di 1–3 passi dal padre. INVERSE orienta la proprietà dal nuovo nodo al precedente. `portion` e `field` usano puntatori relativi al record con `~0`, `~1` e segmento `*` sotto array. Nel CSV usare il nome esatto. Senza chiave certa separare le occorrenze. `identityScope` identifica il riuso attestato e `recordGroup` il gruppo destinatario.
- Una voce `leaves` per foglia di `attribuzioni`. INCLUDE richiede FIT, titolare, terminale e lettore. EXCLUDE richiede ABSTAIN motivato e conferma umana prima della pubblicazione. Conservare prove, alternative, dipendenze, `dataAccessLabel` e motivo anche per le esclusioni. Baseline OPEN/ANONYMOUS. Gli altri accessi e i derivati richiedono policy esplicita.

## Esito e invalidazione

`verifica.py` controlla il CSV e il grafo. `verifica_schema.py` può dare VERIFICATO_SU_SCHEMA. Solo dopo conferma THS segue ATTESA_LOTTO, senza avvii. Le regole riportano codice, fase, responsabile, gravità in caso di violazione e prova o controesempio. `fields: []` vale per l’unità. Restano da provare chiavi, coperture, cardinalità e grafo. Ingestion segnala anomalie leggere e conserva gli originali. UDP attende le verifiche vincolanti prima di promuovere la revisione. ACK indipendente.

`prima → rettifica → attesa` mostra la stessa analisi. «Chiedi modifiche» riapre la pratica. `change` collega la base precedente al fatto di `rettifiche.py`. Ricalcolare dipendenze e collisioni prima e dopo. Un ignoto conserva i fatti sostenuti. Rifiutare la vecchia conferma e ottenere quella sulla nuova scheda. Il replay storico usa la revisione congelata.

### Impronte riproducibili

`H(x)` restituisce `sha256:` seguito da 64 cifre esadecimali minuscole dello SHA-256 del JSON canonico UTF-8 senza BOM, spazi esterni o newline finale. Ordinare ricorsivamente le chiavi per unità UTF-16 senza segno. Preservare ordine degli array e Unicode senza normalizzazione. Escapare solo virgolette, barra inversa e controlli U+0000…001F con le forme brevi JSON ove esistono, altrimenti `\u00xx` minuscolo. Rifiutare duplicati di chiave, surrogati isolati e numeri diversi da interi tra ±(2⁵³−1). Decimale minimo, zero scritto `0`.

| Campo | Materiale |
|---|---|
| `source.schemaHash`, `catalog.hash` | H di `{schemaVersion,projection}` e del manifest completo della release (`catalogo.json` nei test). |
| `observed` | SHA-256 con prefisso sui byte del file. Per colonna H del dizionario valore → frequenza, esclusi i nulli. |
| `result.binding` | `profileHash=H(source)`, `planHash=H(plan)`, `basisHash=H(documento senza result)`. |
| `approval` | Stesso `basisHash` e `rulesHash=H(result.rules)`. Verificare anche la ricevuta THS e il materiale nativo APPROVAL-01…04. |
| `valueMaps` | Pin immutabili `IRI@UUID`. `definitionSha256` usa H senza prefisso sulla definizione con codici unici ordinati UTF-16 secondo `ouf.value-maps.v1` r2. |

Ogni divergenza invalida le ricevute e gli impegni dipendenti. Ripetere verifica e assenso. Le impronte verificano il contenuto. L’autorità deriva dalle ricevute dei moduli. Vettore di controllo per `{"z":[1,true,null],"è":"<&>"}` → `sha256:cb1027a6388d9102fac977f5c41bae20c0272c273b3b3c48bfb4c271a69e54fd`.

## Compatibilità e decisioni aperte

Versione sconosciuta o forma incompatibile blocca l’adozione. Nuova major per cambi incompatibili, lettura storica con la versione originaria. Conservare `ouf.next-step.v1` anche in errore e `BATCH_V1` entro 8 elementi e 8192 byte. Da concordare fra moduli la proiezione API completa, la versione dell’avvio firmato API e l’estensione di `AssessmentRules` senza attenuare `VALUE_EVIDENCE_MISSING` sul CSV. Definire un percorso versionato per codici nuovi conservati con revisione THS. Il lettore `VALUE_MAP_V1` vigente segnala errore sui codici assenti. Da estendere la rappresentazione di decimali esatti e trasformazioni composte.

## Prova locale

```powershell
Remove-Item Env:PYTHONPATH -ErrorAction SilentlyContinue
$py = 'C:/dev/ouf/ouf-prototipo-attribuzione/.venv/Scripts/python.exe'
& $py -X utf8 -B valida.py
& $py -X utf8 -B genera.py --check
```

Senza `--check`, `genera.py` rigenera i vettori. In `casi-riferimento` lo schema `#/$defs/referenceCase` avvolge ingresso e decisioni, modello e attese del giro 25 (`f286425`, test 17 e 25). Confrontare errori, obblighi, mappa proiettata e triple ordinate in termini N3 riletti dal Turtle, sostituendo il prefisso tecnico del lotto con `urn:lot:`. Catalogo, identificatori e ricevute THS sono sintetici. `esempi/motivi.json` separa gli errori strutturali da quelli tra campi.
