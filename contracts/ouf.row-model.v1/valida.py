"""Validazione offline del contratto, delle impronte e dei vettori di riferimento."""
import csv
import hashlib
import json
import sys
from pathlib import Path

from jsonschema import Draft202012Validator

HERE = Path(__file__).resolve().parent
CASES = HERE / "casi-riferimento"
EXAMPLES = HERE / "esempi"
SCHEMA = HERE / "ouf.row-model.v1.schema.json"
OUTCOMES = {
    "csv": ("PASS", "PASS"), "csv-errore": ("BLOCKED", None),
    "esclusione": ("PASS", "PASS"), "array-errore": ("DA_RIVEDERE", None),
    "array": ("VERIFICATO_SU_SCHEMA", None), "prima": ("VERIFICATO_SU_SCHEMA", None),
    "rettifica": ("VERIFICATO_SU_SCHEMA", None), "attesa": ("VERIFICATO_SU_SCHEMA", "ATTESA_LOTTO"),
}
OBLIGATIONS = {
    "Unicità e completezza effettive delle chiavi": ("KEY_COMPLETENESS_UNIQUENESS", "INGESTION", "LOT"),
    "Frequenze, sentinelle e copertura dei valori": ("VALUE_COVERAGE", "INGESTION", "LOT"),
    "Cardinalità e condizioni sulle istanze": ("INSTANCE_CARDINALITY", "INGESTION", "LOT"),
    "Referenti, identità e triple nel grafo del lotto": ("GRAPH_RECONCILIATION", "UDP", "GRAPH"),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def utf16(s):
    return s.encode("utf-16-be")


def members(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "JSON_DUPLICATE_KEY")
    return result


def ordered(x):
    if isinstance(x, dict):
        return {k: ordered(x[k]) for k in sorted(x, key=utf16)}
    if isinstance(x, list):
        return [ordered(i) for i in x]
    if type(x) in (float, int):
        require(type(x) is int and abs(x) < 2**53, "JSON_UNSAFE_NUMBER")
    return x


def canonical(x):
    return json.dumps(ordered(x), ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def read(path):
    data = json.loads(path.read_text("utf8"), object_pairs_hook=members)
    canonical(data)
    return data


def digest(b):
    return "sha256:" + hashlib.sha256(b).hexdigest()


def H(x):
    return digest(canonical(x))


def binding(model):
    return dict(planHash=H(model["plan"]), profileHash=H(model["source"]),
                basisHash=H({k: v for k, v in model.items() if k != "result"}))


def schema_hash(src):
    return H({k: src[k] for k in ("schemaVersion", "projection")})


def index(rows, key):
    result = {v[key]: v for v in rows}
    require(len(result) == len(rows), "DUPLICATE_" + key)
    return result


def columns(src):
    projection = src["projection"]
    if src["mode"] == "CSV":
        cols = projection["columns"]
        obs = src["observed"]
        require(set(projection["header"]) == cols.keys() == obs["columns"].keys(), "CSV_HEADER")
        require(projection["delimiter"] != projection["quote"], "CSV_DIALECT")
        for f, stats in obs["columns"].items():
            remaining = obs["rowCount"] - stats["nullCount"]
            require(0 <= stats["distinctCount"] <= remaining and
                    bool(remaining) == bool(stats["distinctCount"]), "CSV_COUNTS")
        return cols, set(cols), {"": ()}, {k: () for k in cols}

    cols, mandatory, portions, contexts = {}, set(), {}, {}

    def walk(node, pointer, required, arrays):
        required = required and not node["nullable"]
        portions[pointer] = arrays
        if node["type"] == "object":
            require(set(node["required"]) <= node["properties"].keys(), "UNKNOWN_REQUIRED")
            for key, child in node["properties"].items():
                token = key.replace("~", "~0").replace("/", "~1")
                walk(child, pointer+"/"+token, required and key in node["required"], arrays)
        elif node["type"] == "array":
            require(node.get("maxItems", node["minItems"]) >= node["minItems"], "ARRAY_BOUNDS")
            walk(node["items"], pointer+"/*", False, (*arrays, pointer))
        else:
            cols[pointer] = node
            contexts[pointer] = arrays
            if required:
                mandatory.add(pointer)
            for x in node.get("enum", []):
                typ = {"string": str, "integer": int, "number": int, "boolean": bool}[node["type"]]
                require(type(x) is typ or (x is None and node["nullable"]), "ENUM_TYPE")

    walk(projection["document"], "", True, ())
    require(set(projection["key"]) <= mandatory, "API_KEY")
    return cols, mandatory, portions, contexts


def maps(plan, manifest):
    pinned = index(plan["valueMaps"], "valueMapRef")
    used = {l["valueMapRef"] for l in plan["leaves"] if "valueMapRef" in l}
    require(used == pinned.keys(), "MAP_REFERENCE")
    total = 0
    for m in pinned.values():
        d = m["definition"]
        codes = [e["code"] for e in d["entries"]]
        require(codes == sorted(set(codes), key=utf16) and all(c.strip() == c for c in codes), "MAP_CODES")
        require(d["targetVocabulary"] == m["targetVocabulary"], "MAP_VOCABULARY")
        require(H(d)[7:] == m["definitionSha256"], "MAP_DIGEST")
        size = len(canonical(d))
        require(size <= 786432, "MAP_SIZE")
        total += size
        require(m in manifest["valueMaps"], "MAP_PIN")
    require(total <= 1048576, "MAP_BUNDLE")
    return pinned


def check_model(m, manifest):
    src, plan, result = m["source"], m["plan"], m["result"]
    catalog = m["catalog"]
    require(schema_hash(src) == src["schemaHash"], "SCHEMA_HASH")
    require(catalog == dict(version=manifest["version"], publicationSetId=manifest["publicationSetId"],
                            hash=H(manifest)), "CATALOG_HASH")
    require(result["binding"] == binding(m), "STALE_BINDING")
    if "approval" in result:
        require(result["approval"]["basisHash"] == result["binding"]["basisHash"], "STALE_APPROVAL")
        require(result["approval"]["rulesHash"] == H(result["rules"]), "STALE_RULES")
    cols, mandatory, portions, contexts = columns(src)
    leaves = index(plan["leaves"], "field")
    require(cols.keys() == leaves.keys(), "LEAF_COVERAGE")
    groups = index(plan["groups"], "id")
    nodes = index(plan["nodes"], "id")
    roots = plan["roots"].keys()
    require(not roots & nodes.keys(), "ROOT_SHADOW")
    evidence = index(m["evidence"], "id")
    pinned = maps(plan, manifest)
    included = {f for f, l in leaves.items() if l["action"] == "INCLUDE"}
    require(any(g["action"] == "INCLUDE" for g in groups.values()), "NO_RECORD_GROUP")
    discriminants = {f for g in groups.values() for f in g.get("key", [])}
    require(sum(not g["when"] for g in groups.values()) <= 1, "DUPLICATE_DEFAULT")
    for g in groups.values():
        key = g.get("key", [])
        require(set(key) <= mandatory & included, "RECORD_KEY")
        if g["action"] == "INCLUDE" and src["projection"].get("key"):
            require(key == src["projection"]["key"], "DECLARED_KEY_ORDER")
        for condition in g["when"]:
            require(condition["field"] in cols and condition["field"] not in discriminants, "GROUP_CONDITION")

    def proofs(row):
        refs = row["evidenceRefs"]
        require(set(refs) <= evidence.keys(), "EVIDENCE_REF")
        require(all(evidence[i]["kind"] != "DEFERRED" for i in refs), "PENDING_EVIDENCE")

    for name, n in nodes.items():
        proofs(n)
        seen = set()
        parent = name
        while parent not in roots:
            require(parent in nodes, "UNKNOWN_PARENT")
            require(parent not in seen, "NODE_CYCLE")
            seen.add(parent)
            parent = nodes[parent]["parent"]
        portion = n["portion"]
        require(portion in portions, "NODE_PORTION")
        if n["parent"] in nodes:
            ancestor = nodes[n["parent"]]["portion"]
            require(ancestor == portion or portion.startswith(ancestor+"/"), "NODE_SCOPE")
        for step in n["path"]:
            require(set(step["key"]) <= included, "NODE_KEY")
            require(all(set(contexts[f]) <= set(portions[portion]) for f in step["key"]), "KEY_SCOPE")
            if "recordGroup" in step:
                target = groups.get(step["recordGroup"], {})
                require(target.get("action") == "INCLUDE" and
                        len(target["key"]) == len(step["key"]), "RECORD_GROUP_REF")

    for f, leaf in leaves.items():
        proofs(leaf)
        deps = set(leaf["dependsOn"])
        require(deps <= cols.keys() and f not in deps, "DEPENDENCY_REF")
        require(all(set(contexts[k]) <= set(contexts[f]) for k in deps), "ARRAY_DEPENDENCY")
        for choice in [leaf, *leaf["alternatives"]]:
            if "target" in choice:
                owner = choice["target"]["node"]
                require(owner in nodes or owner in roots, "UNKNOWN_TARGET")
                if owner in nodes:
                    require(set(portions[nodes[owner]["portion"]]) <= set(contexts[f]), "TARGET_SCOPE")
        if "valueMapRef" in leaf:
            entries = pinned[leaf["valueMapRef"]]["definition"]["entries"]
            require({x for x in cols[f].get("enum", []) if x is not None}
                    <= {e["code"] for e in entries}, "ENUM_COVERAGE")

    if "change" in plan:
        change = plan["change"]
        require(change["previousRevision"] < m["revision"] and
                set(change["fields"]) <= set(change["recheck"]) <= cols.keys(), "REVIEW_SCOPE")
        require(all(set(pair) <= cols.keys() for pair in change["newCollisions"]), "COLLISION_REF")
    pending = set()
    for r in result["rules"]:
        require(set(r["fields"]) <= cols.keys(), "RULE_FIELD")
        require(set(r.get("proof", [])) <= evidence.keys(), "RULE_PROOF")
        deferred = r["status"] == "DEFERRED"
        for k in r.get("proof", []):
            require((evidence[k]["kind"] == "DEFERRED") == deferred, "PROOF_KIND")
        if deferred:
            pending.add((r["code"], r["owner"], r["phase"]))
    if src["mode"] == "SCHEMA":
        require(set(OBLIGATIONS.values()) <= pending, "LOT_OBLIGATIONS")


def check_change(m, prior):
    plan = m["plan"]
    change = plan["change"]
    require(change["previousRevision"] == prior["revision"] and
            change["previousBasisHash"] == binding(prior)["basisHash"] and
            all(m[k] == prior[k] for k in ("tenant", "analysisId", "source", "catalog")), "PREVIOUS_BASIS")
    affected = set(change["fields"])
    before, after = [index(p["leaves"], "field") for p in (prior["plan"], plan)]
    while True:
        original = affected.copy()
        for fields in (before, after):
            for f, leaf in fields.items():
                group = {f, *leaf["dependsOn"]}
                if affected & group:
                    affected.update(group)
        if original == affected:
            break
    require(affected <= set(change["recheck"]), "RECHECK_DEPENDENCIES")
    if change["kind"] == "UNKNOWN":
        require(prior["plan"]["nodes"] == plan["nodes"] and before == after, "UNKNOWN_CHANGE")


def check_csv(case):
    """Oracolo indipendente per i soli vettori CSV piani con chiave testuale."""
    m, data, exp = case["model"], case["input"], case["expected"]
    src, plan = m["source"], m["plan"]
    obs = src["observed"]
    require(digest(data["csv"].encode()) == obs["fileHash"], "CSV_HASH")
    table = csv.DictReader(data["csv"].splitlines(), delimiter=src["projection"]["delimiter"])
    rows = list(table)
    require(table.fieldnames == src["projection"]["header"] and len(rows) == obs["rowCount"], "CSV_PROFILE")
    for f, stats in obs["columns"].items():
        values = [row[f] for row in rows if row[f]]
        counts = {v: values.count(v) for v in set(values)}
        require(stats == dict(nullCount=len(rows)-len(values), distinctCount=len(counts),
                              frequenciesHash=H(counts)), "CSV_FREQUENCIES")
    if "export" not in exp:
        return
    triples = []
    key, = plan["groups"][0]["key"]
    for row in rows:
        subject = "<urn:lot:tabella:" + row[key] + ">"
        triples.append([subject, "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>",
                        "<" + plan["roots"]["record"] + ">"])
        for leaf in plan["leaves"]:
            if leaf["action"] == "INCLUDE":
                pred = "<" + leaf["target"]["propertyIri"] + ">"
                obj = json.dumps(row[leaf["field"]]) + "^^<http://www.w3.org/2001/XMLSchema#string>"
                triples.append([subject, pred, obj])
    require(sorted(triples) == exp["triples"], "CSV_TRIPLES")


def check_case(case, name):
    m, data, exp = case["model"], case["input"], case["expected"]
    result, plan = m["result"], m["plan"]
    require((exp["verification"], exp.get("export")) == OUTCOMES[name], "CASE_OUTCOME")
    require((exp.get("initial") == "BLOCKED") == (name == "esclusione"), "CASE_INITIAL")
    require(exp.get("export", exp["verification"]) == result["status"], "EXPECTED_STATUS")
    require(exp["errors"] == [r["counterexample"] for r in result["rules"] if r["status"] == "FAIL"],
            "EXPECTED_ERRORS")
    require([o["controllo"] for o in exp["obligations"]] ==
            [r["obligation"] for r in result["rules"] if r["status"] == "DEFERRED"], "EXPECTED_OBLIGATIONS")
    fields = index(plan["leaves"], "field")
    proposal = data.get("correction", data["proposal"])
    decisions = index([x["attribuzione"] for x in proposal["campi"]], "colonna")
    require(fields.keys() == exp["mapping"].keys() == decisions.keys(), "EXPECTED_FIELDS")
    nodes = index(plan["nodes"], "id")
    for f, a in exp["mapping"].items():
        leaf = fields[f]
        require(all(a[k] == decisions[f].get(k) for k in ("iri", "ruolo", "verdetto", "lettore", "dataAccessLabel")),
                "INPUT_DECISION")
        require(a["iri"] == leaf.get("target", {}).get("propertyIri") and a["verdetto"] == leaf["verdict"] and
                a["dataAccessLabel"] == leaf["dataAccessLabel"], "EXPECTED_MAPPING")
        path = []
        owner = leaf.get("target", {}).get("node")
        while owner in nodes:
            path = nodes[owner]["path"] + path
            owner = nodes[owner]["parent"]
        require([(p["propertyIri"], p["classIri"], p["direction"] == "INVERSE") for p in path] ==
                [(p["proprieta"], p["classe"], p["inverso"]) for p in a["percorso"]], "EXPECTED_PATH")
        if "valueMapRef" in leaf:
            entries = index(plan["valueMaps"], "valueMapRef")[leaf["valueMapRef"]]["definition"]["entries"]
            require(a["valori"] == {e["code"]: e["concept"] for e in entries}, "EXPECTED_MAP")
    require(bool(exp["triples"]) == (exp.get("export") == "PASS"), "EXPECTED_GRAPH")
    require(("export" in exp) == ("approval" in result) == exp.get("replay", False)
            == data.get("confirm", False), "EXPECTED_APPROVAL")
    if "api" in data:
        require(m["source"]["mode"] == "SCHEMA" and not exp["triples"], "SCHEMA_INSTANCES")
        projection = m["source"]["projection"]
        api = data["api"]
        require((projection["key"], projection["operation"], projection["typeName"], projection["version"]) ==
                (api["chiave"], api["operazione"], api["tipo"], api["versione"]), "API_SOURCE")

        def verify_tree(raw, node):
            expanded = {"description": "", "nullable": False, **raw}
            if raw["type"] == "object":
                expanded.setdefault("required", [])
                for k, child in raw["properties"].items():
                    verify_tree(child, node["properties"][k])
                require(node["properties"].keys() == raw["properties"].keys(), "API_PROPERTIES")
                expanded["properties"] = node["properties"]
            elif raw["type"] == "array":
                verify_tree(raw["items"], node["items"])
                expanded["items"] = node["items"]
            elif "minLength" in raw:
                expanded["constraints"] = dict(minLength=expanded.pop("minLength"))
            require(expanded == node, "API_PROJECTION")

        verify_tree(api["documento"], projection["document"])
    else:
        check_csv(case)
    if "fact" in data:
        require(exp["staleRejected"] and exp["unknownRejected"] and exp["distinguishable"]
                and exp["review"]["campi_da_riverificare"] == plan["change"]["recheck"],
                "EXPECTED_REVIEW")


def main():
    require(H({"z": [1, True, None], "è": "<&>"}) ==
            "sha256:cb1027a6388d9102fac977f5c41bae20c0272c273b3b3c48bfb4c271a69e54fd", "CANONICAL_VECTOR")
    schema = read(SCHEMA)
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    case_validator = validator.evolve(schema=schema["$defs"]["referenceCase"])
    manifest = read(HERE / "catalogo.json")
    cases = {}
    for path in sorted(CASES.glob("*.json")):
        case = read(path)
        case_validator.validate(case)
        m = case["model"]
        check_model(m, manifest)
        check_case(case, path.stem)
        cases[path.stem] = m
        print("OK", path.name, m["result"]["status"])
    require(cases.keys() == OUTCOMES.keys(), "CASE_INVENTORY")
    require(cases["rettifica"]["plan"] == cases["attesa"]["plan"], "APPROVAL_PLAN_DRIFT")
    for m in cases.values():
        if "change" in m["plan"]:
            check_change(m, cases["prima"])
    for name in ("csv", "esclusione", "array", "prima", "rettifica", "attesa"):
        m = read(EXAMPLES / (name+".json"))
        validator.validate(m)
        check_model(m, manifest)
        require(m == cases[name], "EXAMPLE_DRIFT")
        print("OK", name, "valido")
    negative = read(EXAMPLES / "motivi.json")
    require(len(negative) >= 4 and negative.keys() == {p.name for p in EXAMPLES.glob("no-*.json")},
            "NEGATIVE_INVENTORY")
    for name, why in negative.items():
        doc = read(EXAMPLES / name)
        errors = list(validator.iter_errors(doc))
        if "path" in why:
            require(any(e.json_path == why["path"] and e.validator == why["keyword"] for e in errors),
                    f"{name}: errore atteso assente, ottenuti {[(e.json_path, e.validator) for e in errors]}")
        else:
            require(not errors, name+" errore strutturale inatteso")
            try:
                check_model(doc, manifest)
            except ValueError as exc:
                require(str(exc) == why["code"], name+" "+str(exc))
            else:
                raise ValueError(name+" accettato")
        print("OK", name, "rifiutato", why["reason"])
    print(f"{len(cases)} casi, 6 esempi validi, {len(negative)} invalidi come previsto.")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        sys.exit(f"ERRORE {error}")
