"""Vettori sintetici per il giro 25. Nessun dato, indice o stato del checkout."""
import sys
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
PROTO = HERE.parents[2] / "ouf-prototipo-attribuzione"
sys.path.insert(0, str(PROTO))

import argparse
from collections import Counter
from copy import deepcopy
import csv
import json
from tempfile import TemporaryDirectory
from uuid import NAMESPACE_URL, uuid5

from valida import CASES, EXAMPLES, H, OBLIGATIONS, binding, digest, require, schema_hash

from rdflib import Graph
from ontopia import Ontopia
from proposta import LetturaGruppo, Proposta
from prototipo import Prototipo
from rettifiche import FattoNuovo
from schema_api import FonteAPI

NS = "https://w3id.org/italia/onto/PrismaFittizio/"
VOC = "https://w3id.org/italia/controlled-vocabulary/prisma-fittizio/"
TTL = f"""@prefix : <{NS}> .
@prefix v: <{VOC}> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
:Modulo a owl:Class . :Punto a owl:Class . :Ente a owl:Class . :Rilievo a owl:Class .
:Tono a owl:Class .
:sigla a owl:DatatypeProperty ; rdfs:domain :Modulo ; rdfs:range xsd:string .
:titolo a owl:DatatypeProperty ; rdfs:domain :Modulo ; rdfs:range xsd:string .
:presso a owl:ObjectProperty ; rdfs:domain :Modulo ; rdfs:range :Punto .
:gestitoDa a owl:ObjectProperty ; rdfs:domain :Modulo ; rdfs:range :Ente .
:codicePunto a owl:DatatypeProperty ; rdfs:domain :Punto ; rdfs:range xsd:string .
:nomePunto a owl:DatatypeProperty ; rdfs:domain :Punto ; rdfs:range xsd:string .
:codiceEnte a owl:DatatypeProperty ; rdfs:domain :Ente ; rdfs:range xsd:string .
:nomeEnte a owl:DatatypeProperty ; rdfs:domain :Ente ; rdfs:range xsd:string .
:riguarda a owl:ObjectProperty ; rdfs:domain :Rilievo ; rdfs:range :Punto .
:ora a owl:DatatypeProperty ; rdfs:domain :Rilievo ; rdfs:range xsd:dateTime .
:tono a owl:ObjectProperty ; rdfs:domain :Modulo ; rdfs:range :Tono .
v:toni a skos:ConceptScheme .
v:blu a skos:Concept, :Tono ; skos:inScheme v:toni ; skos:notation "B" .
v:rosso a skos:Concept, :Tono ; skos:inScheme v:toni ; skos:notation "R" .
"""


def field(name, pred, owner="record", reader="testo", role="proprieta", **options):
    a = dict(colonna=name, ruolo=role, verdetto="FIT", iri=NS+pred,
             motivazione=f"Il tracciato indica {pred} per {owner}.",
             dataAccessLabel="OPEN", motivo_accesso="Scheda tecnica pubblica senza dati personali.")
    if reader:
        a["lettore"] = reader
    return dict(frase=f"Il campo descrive {owner}.", titolare=owner, attribuzione=a | options)


def proposal(fields, nodes=()):
    return dict(grana="Un modulo per record.", classe_record=NS+"Modulo",
                motivo_classe="Inventario di moduli ottici.", modello=list(nodes),
                campi=fields, domande=[])


def step(prop, target, inverse=False):
    return dict(proprieta=NS+prop, classe=NS+target, inverso=inverse)


def node(name, path, portion=""):
    return dict(nome=name, padre="record", evidenza="Relazione descritta nella scheda tecnica.",
                porzione=portion, percorso=path)


def source(**props):
    return dict(tipo="Modulo", versione="1", operazione="GET /moduli", chiave=["/sigla"],
                documento=dict(type="object", required=["sigla"], properties={
                    "sigla": dict(type="string", description="Sigla del modulo.", minLength=1), **props}))


def identity(prefix):
    return field(prefix+"sigla", "sigla", reader=None, role="identita")


def scenarios():
    # test_giro17, delibera e replay. Seconda corsa con range incompatibile.
    csv = "sigla;titolo\nM01;Luce\nM02;Ombra\n"
    for name, reader in [("csv", "testo"), ("csv-errore", "intero")]:
        yield name, dict(csv=csv, proposal=proposal([identity(""), field("titolo", "titolo", reader=reader)]),
                         confirm=name == "csv")
    excluded = field("collaudo", "titolo", reader=None, role="escluso")
    del excluded["attribuzione"]["iri"]
    excluded["attribuzione"].update(verdetto="ABSTAIN", motivazione="Indicatore interno al collaudo.")
    yield "esclusione", dict(csv="sigla;titolo;collaudo\nM01;Luce;X\nM02;Ombra;Y\n", confirm=True,
                            proposal=proposal([identity(""), field("titolo", "titolo"), excluded]))

    # test_giro25, porzione ripetuta e tratto composto, qui con salto inverso.
    for name, fmt in [("array", "date-time"), ("array-errore", "date")]:
        leaf = dict(type="string", format=fmt, description="Istante della lettura con fuso orario.")
        api = source(letture=dict(type="array", minItems=0, maxItems=8,
                                  items=dict(type="object", properties={"ora": leaf})))
        n = node("misura", [step("presso", "Punto"), step("riguarda", "Rilievo", True)], "/letture/*")
        f = field("/letture/*/ora", "ora", "misura", "istante")
        yield name, dict(api=api, proposal=proposal([identity("/"), f], [n]))

    # test_giro25, cambio del referente. Enum chiuso secondo prova_mappa.
    api = source(codice=dict(type="string", description="Codice di riferimento."),
                 nome=dict(type="string", description="Nome di riferimento."),
                 tono=dict(type="string", description="Tono del modulo.", enum=["B", "R"]))
    tone = field("/tono", "tono", reader=None, role="valore_vocabolario",
                 valori={"B": VOC+"blu", "R": VOC+"rosso"}, criterio_confronto="notation",
                 vocabolario=VOC+"toni", codelist=True)

    def reading(kind, prop):
        owner = kind.lower()
        fields = [identity("/"), tone] + [field("/"+k, k+kind, owner) for k in ("codice", "nome")]
        return proposal(fields, [node(owner, [step(prop, kind)])])

    first, second = reading("Punto", "presso"), reading("Ente", "gestitoDa")
    fact = dict(revisione=1, esito="attestato", risposta="Il codice e il nome indicano l’ente gestore.",
                fonte="Verbale sintetico THS", distinzione="Sede o gestore?", campi=["/codice"])
    yield "prima", dict(api=api, proposal=first)
    edit = dict(api=api, proposal=first, correction=second, fact=fact)
    yield "rettifica", edit
    yield "attesa", edit | dict(confirm=True)


def run(folder, data):
    cat = folder / "catalogo"
    cat.mkdir()
    (cat / "prisma.ttl").write_bytes(TTL.encode())
    app = Prototipo(base=folder, indice=Ontopia(cat, folder/"cache"))
    if "api" in data:
        uid = app.carica_schema(FonteAPI.model_validate(data["api"]))["id"]
    else:
        (folder/"moduli.csv").write_bytes(data["csv"].encode())
        uid = app.carica_file("moduli.csv", separatore=";", per_campo=True)["id"]
    expected = dict(triples=[])
    if "correction" in data:
        readings = [LetturaGruppo(fatto="Referente del codice e del nome " + p["modello"][0]["nome"],
                                  ambito="Modulo del record.", ignoto="Durata della relazione.",
                                  modello=p["modello"], campi=p["campi"][2:])
                    for p in (data["proposal"], data["correction"])]
        page = app.confronta_gruppo(uid, NS+"Modulo", readings)
        require(not any(a["problemi"] for a in page["alternative"]), "Letture incompatibili")
        expected["distinguishable"] = page["distinguibili"]
    report = app.proponi_modello(uid, Proposta.model_validate(data["proposal"]))
    if "correction" in data:
        require(report["esito"] == "VERIFICATO_SU_SCHEMA", "Prima proposta non verificata")
        old = app.delibera(uid)
        unchanged = app.stato(uid)
        unknown = data["fact"] | dict(esito="ignoto", risposta="Non lo so.")
        try:
            app.proponi_modello(uid, Proposta.model_validate(data["correction"]),
                                fatto=FattoNuovo.model_validate(unknown))
        except ValueError as exc:
            if "Risposta ignota" not in str(exc) or app.stato(uid) != unchanged:
                raise
            expected["unknownRejected"] = True
        else:
            raise AssertionError("Ignoto usato per rettificare un fatto")
        report = app.proponi_modello(uid, Proposta.model_validate(data["correction"]),
                                     fatto=FattoNuovo.model_validate(data["fact"]))
        expected["review"] = report["riesame"]
        try:
            app.conferma(uid, old["impronta"], list(old["campi"]), "Confermo.")
        except ValueError as exc:
            if "impronta" not in str(exc):
                raise
            expected["staleRejected"] = True
        else:
            raise AssertionError("Accettata conferma obsoleta")
    if data.get("confirm"):
        card = app.delibera(uid)
        rev = app.conferma(uid, card["impronta"], list(card["campi"]), "Confermo la scheda.")["revisione_approvata"]
        if report["esito"] == "BLOCKED":
            expected["initial"] = report["esito"]
            report = app.verifica(uid)
    errors = list(report["motivi"])
    for issue in report.get("decisioni_aperte", []):
        if not issue.get("consultiva"):
            errors.append(f"{issue['colonna']} {issue.get('righe', [])}: {issue['motivo']}")
    expected.update(verification=report["esito"], errors=errors,
                    obligations=report.get("obblighi_lotto", []), identity=report["sourceObjectIdentityPolicy"])
    attrs = app.stato(uid)["attribuzioni"]
    if data.get("confirm"):
        out = app.esporta(uid, rev)
        expected["export"] = out["esito"]
        if "turtle" in out:
            files = [Path(out[k]) for k in ("turtle", "mappa")]
            before = [f.read_bytes() for f in files]
            graph = Graph().parse(data=before[0], format="turtle")
            m = json.loads(before[1])
            attrs = m["attribuzioni"]
            expected["access"] = m["accesso_per_proprieta"]
            prefix = "urn:attribuzione:" + m["sha256"] + ":"
            expected["triples"] = sorted([[term.n3().replace("<"+prefix, "<urn:lot:") for term in row]
                                           for row in graph])
            require(len(graph) == out["triple"], "Conteggio triple")
            again = app.esporta(uid, rev)
            require(again["esito"] == "PASS" and before == [f.read_bytes() for f in files], "Replay CSV")
        else:
            require(out["esito"] == "ATTESA_LOTTO" and "mappa" not in out
                    and out == app.esporta(uid, rev), "Replay schema")
        expected["replay"] = True
    expected["mapping"] = {f: {k: a[k] for k in ("ruolo", "iri", "lettore", "percorso",
                                                 "valori", "verdetto", "dataAccessLabel")}
                           for f, a in attrs.items()}
    return app.stato(uid)["revisione"], expected



def identifier(label):
    return str(uuid5(NAMESPACE_URL, NS+label))


def catalog():
    publication = identifier("set")
    target = VOC+"toni@"+publication
    definition = dict(targetVocabulary=target, entries=[
        dict(code="B", concept=VOC+"blu"), dict(code="R", concept=VOC+"rosso")])
    pin = dict(valueMapRef=VOC+"mappa@"+publication, revisionId=identifier("map-revision"),
               targetVocabulary=target, definition=definition, definitionSha256=H(definition)[7:])
    return dict(version="prisma-1", publicationSetId=publication, turtle=TTL, valueMaps=[pin])


def project(node):
    # Sottoinsieme risolto utilizzato dai vettori, senza default empirici.
    x = dict(type=node["type"], nullable=node.get("nullable", False), description=node.get("description", ""))
    if x["type"] == "object":
        x.update(required=node.get("required", []),
                 properties={k: project(v) for k, v in node["properties"].items()})
    elif x["type"] == "array":
        x.update(minItems=node["minItems"], maxItems=node["maxItems"], items=project(node["items"]))
    else:
        x.update({k: node[k] for k in ("enum", "format") if k in node})
        if "minLength" in node:
            x["constraints"] = dict(minLength=node["minLength"])
    return x


def profile(data, label):
    src = dict(sourceId="prisma-"+label, schemaVersion="prisma-projection-1")
    if "api" in data:
        api = data["api"]
        unit = "collection:0"
        src.update(mode="SCHEMA", projection=dict(operation=api["operazione"], typeName=api["tipo"],
                   version=api["versione"], key=api["chiave"], document=project(api["documento"])))
    else:
        unit = "table:0"
        header, *rows = csv.reader(data["csv"].splitlines(), delimiter=";")
        columns, stats = {}, {}
        for f, values in zip(header, zip(*rows), strict=True):
            freq = Counter(v for v in values if v)
            stats[f] = dict(nullCount=values.count(""), distinctCount=len(freq), frequenciesHash=H(freq))
            columns[f] = dict(type="string", description=f, nullable="" in values)
        src.update(mode="CSV", projection=dict(encoding="UTF-8", delimiter=";", quote='"', header=header,
                                               columns=columns),
                   observed=dict(fileHash=digest(data["csv"].encode()), rowCount=len(rows), columns=stats))
    src["schemaHash"] = schema_hash(src)
    src["unitProfileRef"] = dict(profileId=identifier("profile-"+label), profileVersion=1,
                                 unitRef=unit, schemaHash=src["schemaHash"])
    return src


def make_plan(data, exp, previous, manifest, proof):
    proposed = data.get("correction", data["proposal"])
    group = dict(id="all", action="INCLUDE", when=[], key=exp["identity"]["campi"], scope="LOT",
                 classIri=proposed["classe_record"], reason=proposed["motivo_classe"])
    plan = dict(grain=proposed["grana"], roots=dict(record=proposed["classe_record"],
                dataset="http://www.w3.org/ns/dcat#Dataset"), groups=[group], nodes=[], leaves=[], valueMaps=[])
    if "fact" in data:
        f, review = data["fact"], exp["review"]
        plan["change"] = dict(event="CHANGES_REQUESTED", channel="THS", previousRevision=f["revisione"],
                              previousBasisHash=binding(previous)["basisHash"], kind="ATTESTED",
                              answer=f["risposta"], source=f["fonte"], question=f["distinzione"],
                              fields=f["campi"], recheck=review["campi_da_riverificare"],
                              newCollisions=review["nuove_collisioni"])
    candidates = list(proposed["modello"])
    if "/codice" in exp["mapping"]:
        other = "Punto" if "fact" in data else "Ente"
        candidates.append(node(other.lower(), [step("presso" if other == "Punto" else "gestitoDa", other)]))
    for n in candidates:
        path = [dict(propertyIri=p["proprieta"], classIri=p["classe"], key=[], optionalKey=False,
                     direction="INVERSE" if p["inverso"] else "FORWARD") for p in n["percorso"]]
        plan["nodes"].append(dict(id=n["nome"], parent=n["padre"], portion=n["porzione"], path=path,
                                  reason=n["evidenza"], evidenceRefs=[proof]))
    for item in proposed["campi"]:
        dec = item["attribuzione"]
        f = dec["colonna"]
        a = exp["mapping"][f]
        if a["ruolo"] == "escluso":
            plan["leaves"].append(dict(field=f, verdict=a["verdetto"], action="EXCLUDE",
                                      reason=dec["motivazione"], dataAccessLabel=a["dataAccessLabel"],
                                      accessReason=dec["motivo_accesso"], dependsOn=[], alternatives=[],
                                      evidenceRefs=[proof]))
            continue
        role = {"identita": "IDENTITY", "proprieta": "PROPERTY", "valore_vocabolario": "CONCEPT"}[a["ruolo"]]
        reader = {"testo": "IDENTITY", "intero": "INTEGER_V1", "istante": "DATETIME_ISO_OFFSET_V1",
                  None: "VALUE_MAP_V1" if role == "CONCEPT" else "IDENTITY"}[a["lettore"]]
        target = dict(node=item["titolare"], propertyIri=a["iri"], role=role, direction="FORWARD")
        leaf = dict(field=f, verdict=a["verdetto"], action="INCLUDE", target=target, reader=reader,
                    reason=dec["motivazione"], dataAccessLabel=a["dataAccessLabel"],
                    accessReason=dec["motivo_accesso"], dependsOn=[], alternatives=[], evidenceRefs=[proof])
        if f in ("/codice", "/nome"):
            if f == "/nome":
                leaf["dependsOn"].append("/codice")
            leaf["alternatives"].append(dict(
                target=target | dict(node=other.lower(), propertyIri=NS+f[1:]+other),
                fact="Il campo descrive " + ("il punto." if other == "Punto" else "l’ente."), scope="Modulo del record.",
                unknown="Durata della relazione.", reason="La descrizione non distingue sede e gestore."))
            if "fact" in data:
                leaf["evidenceRefs"].append("verbale")
                leaf["reason"] = data["fact"]["risposta"]
        if role == "CONCEPT":
            plan["valueMaps"] = manifest["valueMaps"]
            leaf["valueMapRef"] = plan["valueMaps"][0]["valueMapRef"]
        plan["leaves"].append(leaf)
    return plan


def model(name, data, revision, exp, previous, manifest):
    label = "gestione" if name in ("prima", "rettifica", "attesa") else name
    src = profile(data, label)
    api = "api" in data
    proof = "schema" if api else "file"
    evidence = [dict(id=proof, kind="DECLARED" if api else "OBSERVED", ref=src["unitProfileRef"]["unitRef"],
                     detail="Tipo dichiarato e descrizioni." if api else "Profilo completo del file sintetico.")]
    if api:
        evidence.append(dict(id="lotto", kind="DEFERRED", ref="lot:next", detail="Prima lettura autorizzata."))
    if "fact" in data:
        evidence.append(dict(id="verbale", kind="ATTESTED", ref=data["fact"]["fonte"], detail=data["fact"]["risposta"]))
    plan = make_plan(data, exp, previous, manifest, proof)
    m = dict(contract="ouf.row-model.v1", tenant="laboratorio-prisma", analysisId=identifier(label),
             revision=revision, source=src, evidence=evidence, plan=plan,
             catalog=dict(version=manifest["version"], publicationSetId=manifest["publicationSetId"], hash=H(manifest)))
    status = exp.get("export", exp["verification"])
    rules = []
    if exp["errors"]:
        for error in exp["errors"]:
            rules.append(dict(code="READER_FORMAT" if api else "TARGET_VALUES_INVALID", status="FAIL",
                              severity="ERROR", owner="SEMANTIC", phase="FIELDS",
                              fields=["/letture/*/ora" if api else "titolo"], counterexample=error))
    else:
        evidence.append(dict(id="verifica", kind="DECLARED" if api else "OBSERVED",
                             ref="prototype:f286425/"+name, detail=exp["verification"]))
        rules.append(dict(code="SCHEMA_MAPPING" if api else "CSV_MAPPING", status="PASS", severity="INFO",
                          owner="SEMANTIC", phase="FIELDS", fields=list(exp["mapping"]), proof=["verifica", proof]))
    for o in exp["obligations"]:
        fields = []
        if "nodo" in o:
            code, owner, phase = "KEEP_OCCURRENCES", "UDP", "GRAPH"
            fields = [l["field"] for l in plan["leaves"] if l["target"]["node"] == o["nodo"]]
        else:
            code, owner, phase = OBLIGATIONS[o["controllo"]]
        rules.append(dict(code=code, status="DEFERRED", severity="ERROR", owner=owner, phase=phase,
                          fields=fields, proof=["lotto"], obligation=o["controllo"]))
    receipt = binding(m)
    m["result"] = dict(status=status, binding=receipt, rules=rules)
    if "export" in exp:
        m["result"]["approval"] = dict(channel="THS", receiptRef="synthetic:"+name,
                                       basisHash=receipt["basisHash"], rulesHash=H(rules))
    return m


def invalid(valid):
    reasons = {}

    def reject(name, base, reason, **test):
        doc = deepcopy(valid[base])
        filename = "no-"+name+".json"
        reasons[filename] = dict(reason=reason, **test)
        docs[EXAMPLES / filename] = doc
        return doc

    docs = {}
    bad = reject("accesso", "csv", "Etichetta estranea al contratto Onboarding.",
                 path="$.plan.leaves[0].dataAccessLabel", keyword="enum")
    bad["plan"]["leaves"][0]["dataAccessLabel"] = "PUBLIC"
    bad = reject("esclusione", "array", "Una foglia esclusa conserva la destinazione.",
                 path="$.plan.leaves[1]", keyword="not")
    leaf = bad["plan"]["leaves"][1]
    leaf.update(verdict="ABSTAIN", action="EXCLUDE", reason="Istante fuori perimetro.")
    del leaf["reader"]
    bad = reject("osservazione", "array", "In modalità schema manca il lotto da osservare.",
                 path="$.evidence[0]", keyword="not")
    bad["evidence"][0]["kind"] = "OBSERVED"
    bad = reject("attesa", "attesa", "Attesa priva di obblighi differiti.",
                 path="$.result.rules", keyword="contains")
    bad["result"]["rules"] = bad["result"]["rules"][:1]
    bad = reject("schema", "prima", "Descrizione mutata senza aggiornare l’impronta.", code="SCHEMA_HASH")
    bad["source"]["projection"]["document"]["properties"]["nome"]["description"] = "Nome del gestore."
    bad = reject("catalogo", "prima", "La release non corrisponde al catalogo verificato.", code="CATALOG_HASH")
    bad["catalog"]["version"] = "prisma-2"
    bad = reject("ciclo", "array", "Il nodo è padre di sé stesso.", code="NODE_CYCLE")
    bad["plan"]["nodes"][0]["parent"] = "misura"
    bad["result"]["binding"] = binding(bad)
    bad = reject("conferma", "attesa", "Ricevuta relativa alla scheda precedente.", code="STALE_APPROVAL")
    bad["result"]["approval"]["basisHash"] = binding(valid["prima"])["basisHash"]
    bad = reject("piano", "rettifica", "Accesso modificato dopo la verifica.", code="STALE_BINDING")
    bad["plan"]["leaves"][0]["dataAccessLabel"] = "RESTRICTED"
    docs[EXAMPLES / "motivi.json"] = reasons
    return docs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Confronta senza aggiornare i vettori.")
    args = parser.parse_args()
    manifest = catalog()
    docs = {HERE / "catalogo.json": manifest}
    valid = {}
    for name, data in scenarios():
        with TemporaryDirectory(dir=HERE) as folder:
            revision, expected = run(Path(folder), deepcopy(data))
        m = model(name, data, revision, expected, valid.get("prima"), manifest)
        docs[CASES / (name+".json")] = dict(input=data, model=m, expected=expected)
        if not name.endswith("-errore"):
            valid[name] = m
            docs[EXAMPLES / (name+".json")] = m
        print(name, m["result"]["status"], len(expected["triples"]), "triple")
    docs.update(invalid(valid))
    for path, obj in docs.items():
        content = (json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True)+"\n").encode()
        if args.check:
            require(path.read_text("utf8") == content.decode(), f"Divergenza in {path.name}")
        else:
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(content)
    print(len(docs), "file verificati" if args.check else "file generati")


if __name__ == "__main__":
    main()
