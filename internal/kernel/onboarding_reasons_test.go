package kernel

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Keep the chat matrix runnable also in a standalone checkout.
var expectedReasons = map[string]string{
	"ACCESS_POLICY_REQUIRED":                 "Manca la regola di accesso.",
	"CHANGE_NOT_REQUESTED":                   "La modifica non era richiesta.",
	"CODELIST_ABSTAIN":                       "La verifica non conferma l’elenco.",
	"CODELIST_CODES":                         "I codici non corrispondono all’elenco.",
	"CODELIST_COVERAGE":                      "L’elenco non copre i valori richiesti.",
	"CODELIST_DECISION_REQUIRED":             "Manca una decisione sull’elenco.",
	"CODELIST_PERIOD":                        "Il periodo non è valido per l’elenco.",
	"CODELIST_PIN":                           "La versione dell’elenco non è confermata.",
	"CODELIST_REVERIFY_REQUIRED":             "L’elenco richiede una nuova verifica.",
	"CSV_ACCESS_LABEL_UNSUPPORTED":           "Il livello di accesso non è previsto.",
	"CSV_ALL_ROWS_QUARANTINED":               "Tutte le righe sono in quarantena.",
	"CSV_BASE_CHANGED":                       "La versione di partenza è cambiata.",
	"CSV_CONCEPT_REQUIRES_MAP_OR_LIST":       "Per interpretare i codici serve una mappa o un elenco.",
	"CSV_CONFLICT":                           "Le modifiche sono in conflitto.",
	"CSV_CONSTRUCTOR":                        "La regola per costruire il valore non è valida.",
	"CSV_CONSTRUCTOR_INPUTS":                 "Le colonne non sono adatte alla trasformazione.",
	"CSV_FILE_CHANGED":                       "Il file è stato sostituito.",
	"CSV_IDENTITY_READER_FORBIDDEN":          "La colonna identifica le righe.",
	"CSV_KEY_CHANGE":                         "La chiave è cambiata.",
	"CSV_LOCAL_KEY_INVALID":                  "La chiave locale non è valida.",
	"CSV_LOCAL_KEY_USAGE":                    "La chiave locale ha un uso non consentito.",
	"CSV_NATIVE_PROPERTY":                    "La proprietà manca o si ripete.",
	"CSV_NATIVE_READER":                      "La lettura non è adatta alla proprietà.",
	"CSV_POINT_REQUIRES_LAT_LON":             "Per il punto servono latitudine e longitudine.",
	"CSV_READER_BINDING_MISMATCH":            "La lettura non corrisponde alla colonna verificata.",
	"CSV_READER_LEADING_ZERO":                "Il numero perderebbe gli zeri iniziali.",
	"CSV_READER_LIMIT":                       "I dati superano i limiti di lettura.",
	"CSV_READER_PROOF_INVALID":               "Le prove di lettura hanno formato o conteggi errati.",
	"CSV_READER_PROOF_MISMATCH":              "Le prove di lettura non corrispondono alla pratica.",
	"CSV_RECORD_PROPERTY_REQUIRED":           "Manca una proprietà della riga.",
	"CSV_RENAME":                             "La rinomina non è valida.",
	"CSV_REQUEST_SHAPE_REJECTED":             "Il formato della richiesta è stato rifiutato.",
	"CSV_ROW_NUMBER_MIXED":                   "Solo alcuni gruppi hanno una chiave.",
	"CSV_ROW_NUMBER_USAGE":                   "La numerazione è incompatibile con chiavi locali o rimandi ad altre righe.",
	"CSV_SERVICE_WAIT":                       "Un servizio necessario al caricamento non è disponibile.",
	"CSV_TYPED_NOT_NEGOTIATED":               "La lettura richiesta non è abilitata.",
	"CSV_VOCABULARY_UNVERIFIED":              "Il vocabolario non è verificato.",
	"DECIMAL_CONSTRAINT":                     "Il numero decimale non rispetta i vincoli.",
	"DUPLICATE_DEFAULT":                      "Più gruppi sono predefiniti.",
	"EXCLUDED_CONDITION":                     "La condizione usa una colonna esclusa.",
	"EXCLUDED_DEPENDENCY":                    "Serve una colonna esclusa.",
	"GROUP_CONDITION":                        "La condizione del gruppo non è valida.",
	"GROUP_MISSING":                          "Alcune righe non hanno un gruppo.",
	"GROUP_OVERLAP":                          "Una riga può ricadere in più gruppi.",
	"GROUP_REASON":                           "La motivazione del gruppo non è valida.",
	"IDEMPOTENCY_KEY_REUSE":                  "Il riferimento è già usato per una richiesta diversa.",
	"IDENTICAL_ROWS":                         "Ci sono righe identiche.",
	"INPUT_DEPENDENCY":                       "Manca una dipendenza tra colonne.",
	"INVALID_TOKEN":                          "La credenziale di accesso non è valida.",
	"JOIN_TYPE":                              "I tipi dei dati da collegare non sono compatibili.",
	"KEY_INCOMPLETE":                         "La chiave è incompleta.",
	"KEY_SCOPE":                              "La chiave usa colonne esterne al gruppo.",
	"KEY_UNIQUENESS_OR_MINIMALITY":           "La chiave non distingue le righe o contiene colonne superflue.",
	"LEAF_COVERAGE":                          "Il piano non corrisponde alle colonne del file.",
	"LIST_DEPENDENCY":                        "L’elenco dipende da colonne non valide.",
	"LIST_TARGET":                            "La destinazione dell’elenco non è valida.",
	"LIST_TYPE":                              "Il tipo dei valori non è adatto all’elenco.",
	"NODE_CYCLE":                             "I collegamenti formano un ciclo.",
	"NODE_KEY":                               "La chiave dell’oggetto collegato non è valida.",
	"NODE_PORTION":                           "La parte dei dati scelta per l’oggetto non è valida.",
	"NODE_SCOPE":                             "L’oggetto è fuori dal contesto previsto.",
	"NO_RECORD_GROUP":                        "Nessun gruppo produce righe da pubblicare.",
	"ONB_BAD_REQUEST":                        "La richiesta non è valida.",
	"ONB_COMMAND_KEY_CONFLICT":               "Lo stesso comando ha contenuti diversi.",
	"ONB_CONFIGURATION_WAIT":                 "La configurazione del servizio richiede una verifica dell’amministratore.",
	"ONB_DEPENDENCY_FAILURE":                 "Un servizio da cui dipende la pratica non risponde.",
	"ONB_DISTINCT_VALUES_CURSOR_INVALID":     "La pagina dei valori non è più valida.",
	"ONB_FILE_ASSET_NOT_FOUND":               "Il file non è disponibile.",
	"ONB_FILE_FIELD_DECISION_INVALID":        "La scelta per una colonna non è valida.",
	"ONB_FILE_LIMIT_EXCEEDED":                "Il file supera il limite consentito.",
	"ONB_FILE_MEDIA_TYPE_MISMATCH":           "Il contenuto non corrisponde al formato dichiarato.",
	"ONB_FILE_MEDIA_TYPE_UNSUPPORTED":        "Il formato del file non è supportato.",
	"ONB_FILE_OWNER_SCOPE_UNPROVEN":          "Non posso verificare chi può usare il file.",
	"ONB_FILE_PROFILE_NOT_FOUND":             "Il profilo del file non è disponibile.",
	"ONB_GOVERNED_IDENTITY_INVALID":          "La regola per identificare gli oggetti non è valida.",
	"ONB_HEADER_NOT_CONFIRMED":               "L’intestazione non è confermata.",
	"ONB_MANAGED_EXECUTION_PROPOSAL_INVALID": "La proposta di esecuzione non è valida.",
	"ONB_MANAGED_FILE_RECEIPT_INVALID":       "La ricevuta del file non è valida.",
	"ONB_PERSISTENCE_FAILURE":                "Non posso confermare il salvataggio della pratica.",
	"ONB_PROFILE_PAGE_FORMAT_UNSUPPORTED":    "Il formato non consente questa anteprima.",
	"ONB_PROFILE_PAGE_INVALID":               "La pagina dell’anteprima non è valida.",
	"ONB_PROFILE_UNIT_NOT_FOUND":             "La tabella non è nel profilo.",
	"ONB_READ_OPTIONS_UNSUPPORTED":           "Le opzioni di lettura non sono supportate.",
	"ONB_REQUEST_FAILED":                     "Il servizio non ha indicato il motivo.",
	"ONB_REVIEW_ARGUMENTS_INVALID":           "La richiesta di revisione è incompleta o non valida.",
	"ONB_REVIEW_INTERNAL_ERROR":              "Il servizio ha avuto un problema durante la revisione.",
	"ONB_UNIT_ALREADY_BOUND":                 "La tabella è già associata a una pratica.",
	"ONB_UNIT_ASSET_ALREADY_BOUND":           "Il file è già associato a una pratica.",
	"ONB_UNIT_FORMAT_UNSUPPORTED":            "Il formato della tabella non è supportato.",
	"ONB_UNIT_PROFILE_CHANGED":               "Il profilo della tabella è cambiato.",
	"ONB_UNIT_PROFILE_OUTDATED":              "Il profilo della tabella è superato.",
	"ONB_UNIT_REJECTED":                      "La tabella è stata rifiutata.",
	"ONB_UNIT_SCHEMA_CHANGED":                "La struttura della tabella è cambiata.",
	"ONB_UNIT_SELECTION_CHANGED":             "La selezione delle tabelle è cambiata.",
	"PAIR_FIELD":                             "L’abbinamento fra codice e descrizione non è valido.",
	"PREVIOUS_BASIS":                         "La proposta non corrisponde alla versione precedente.",
	"RECHECK_COLLISIONS":                     "I conflitti tra valori sono da ricontrollare.",
	"RECHECK_DEPENDENCIES":                   "I legami tra colonne sono da ricontrollare.",
	"RECORD_GROUP_REF":                       "Il rimando a un gruppo di righe non è valido.",
	"RECORD_KEY":                             "La chiave della riga non è valida.",
	"ROOT_SHADOW":                            "Un nome nasconde quello di un oggetto principale.",
	"ROW_ARGUMENTS":                          "I dati della richiesta sulle righe non sono validi.",
	"ROW_AUTHORITY_REQUIRED":                 "Manca l’autorizzazione per operare sulle righe.",
	"ROW_DATASET":                            "Il tipo dell’insieme di dati non è valido.",
	"ROW_DENIED":                             "L’accesso alle righe è stato negato.",
	"ROW_EXECUTION_PINS":                     "Le impostazioni di esecuzione non corrispondono al piano.",
	"ROW_ID":                                 "Un identificativo della pratica non è valido.",
	"ROW_INVALID":                            "Il modello delle righe non è valido.",
	"ROW_LEAF":                               "La definizione di una colonna non è valida.",
	"ROW_PENDING_BASIS":                      "La proposta non corrisponde a quella in attesa.",
	"ROW_PIN_PENDING":                        "La versione dei dati necessaria per la pratica non è ancora pronta.",
	"ROW_REFUSED":                            "La proposta sulle righe è stata rifiutata.",
	"ROW_SIZE":                               "La proposta sulle righe è troppo grande.",
	"ROW_STALE":                              "I dati sulle righe non sono più aggiornati.",
	"ROW_STALE_VERSION":                      "La versione della pratica è superata.",
	"SEM_ASSESS_BINDING_STALE":               "La verifica del significato è superata.",
	"SEM_TERM_NOT_IN_RELEASE":                "Il termine manca nella versione scelta del vocabolario.",
	"SERVICE_CREDENTIAL_REJECTED":            "La credenziale del servizio è stata rifiutata.",
	"TRANSFORM_TYPE":                         "Il tipo di dato non è compatibile con la trasformazione.",
	"UDP_STORE_FULL":                         "Lo spazio per i dati pubblicati è esaurito.",
	"UNKNOWN_CHANGE":                         "La modifica non è riconosciuta.",
	"UNKNOWN_PARENT":                         "L’oggetto superiore non è definito.",
	"VALUE_EVIDENCE_MISSING":                 "Mancano le verifiche sui valori.",
}

var onboardingCodes = slices.Sorted(maps.Keys(expectedReasons))

func TestOnboardingCodeSources(t *testing.T) {
	root := os.Getenv("OUF_WORKTREES")
	if root == "" {
		root = "../../.."
		if _, err := os.Stat(filepath.Join(root, "wt-924")); os.IsNotExist(err) {
			t.Skip("set OUF_WORKTREES to compare the owner and Gateway sources")
		}
	}
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	extract := func(text, pattern string) []string {
		var codes []string
		for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatch(text, -1) {
			codes = append(codes, m[1])
		}
		return codes
	}
	check := func(name string, codes []string) {
		slices.Sort(codes)
		if !slices.Equal(codes, onboardingCodes) {
			t.Errorf("%s public codes changed: %v", name, codes)
		}
	}
	lua := read("wt-924/tools/lua/csv_chat_errors.lua")
	block, _, _ := strings.Cut(lua, "}")
	check("Gateway", extract(block, `([A-Z][A-Z_0-9]+)\s*=\s*true`))
	const java = "wt-1015/src/main/java/it/comune/trieste/ouf/onboarding/application/"
	_, block, _ = strings.Cut(read(java+"CodelistChatProjection.java"), "switch(code)")
	block, _, _ = strings.Cut(block, "});")
	codes := extract(block, `"([A-Z][A-Z_0-9]+)"`)
	proofs := read(java + "RowCsvReaderProofs.java")
	_, members, _ := strings.Cut(proofs, "ERRORS=Set.of(")
	members, _, _ = strings.Cut(members, ")")
	for _, name := range strings.Split(members, ",") {
		codes = append(codes, extract(proofs, `\b`+regexp.QuoteMeta(strings.TrimSpace(name))+`\s*=\s*"([A-Z][A-Z_0-9]+)"`)...)
	}
	check("Onboarding", codes)
}

func TestOnboardingChatMatrix(t *testing.T) {
	enableCodelist255(t)
	var reply orchestration.GatewayResponse
	svc := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, FingerprintKey: make([]byte, 32)}
	svc.Gateway = deadlineGateway(func(context.Context, orchestration.GatewayRequest, time.Duration) orchestration.GatewayResponse {
		return reply
	})
	session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, "ouf.managed-source.onboarding.read")
	defer session.Close()
	contract := nextContract(t)
	const future = "CSV_NEW_PUBLIC_REASON"
	for _, code := range append(slices.Clone(onboardingCodes), future) {
		t.Run(code, func(t *testing.T) {
			status := 422
			switch code {
			case "CSV_SERVICE_WAIT", "ONB_CONFIGURATION_WAIT", "ROW_PIN_PENDING", "ONB_DEPENDENCY_FAILURE", "ONB_PERSISTENCE_FAILURE":
				status = 503
			case "ONB_REVIEW_INTERNAL_ERROR":
				status = 500
			case "ROW_DENIED", "ROW_AUTHORITY_REQUIRED", "ACCESS_POLICY_REQUIRED":
				status = 403
			case "ROW_STALE_VERSION", "ONB_COMMAND_KEY_CONFLICT", "IDEMPOTENCY_KEY_REUSE":
				status = 409
			case "INVALID_TOKEN", "SERVICE_CREDENTIAL_REJECTED":
				status = 401
			}
			raw, _ := json.Marshal(nextstep.Object{"code": code, "detail": "PRIVATE_CELL", "next": nextstep.Object{"action": "BLOCKED", "userMessage": "PRIVATE_CELL"}, "reason": "PRIVATE_CELL", "rows": []string{"PRIVATE_CELL"}})
			var problem orchestration.Problem
			if err := json.Unmarshal(raw, &problem); err != nil {
				t.Fatal(err)
			}
			problem.Status = status
			reply = orchestration.GatewayResponse{Body: raw, Status: status, Problem: &problem}
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: nextstep.Object{"sourceId": "s-1", "onboardingVersionId": uuid.NewString()}})
			if err != nil {
				t.Fatal(err)
			}
			n := checkNext(t, contract, result)
			message, _ := n["userMessage"].(string)
			wire, _ := json.Marshal(result)
			text := ownerObject(&mcp.CallToolResult{Content: result.Content})
			shown, _ := text["next"].(nextstep.Object)
			if strings.Contains(string(wire), "PRIVATE_CELL") || shown["userMessage"] != message {
				t.Fatal("unsafe or divergent chat")
			}
			if code != future && !strings.HasPrefix(message, expectedReasons[code]) {
				t.Error("wrong reason", message)
			}
			wantAction, suffix := "BLOCKED", " Non riparto da solo."
			if status == 503 || status == 500 {
				wantAction, suffix = "POLL", " Ricontrollo da solo."
				if args, ok := n["arguments"].(nextstep.Object); !ok || args["waitRef"] == nil || n["tool"] != "ouf.wait" {
					t.Fatal("missing automatic wait")
				}
			}
			explanation, known := nextstep.OnboardingReason(code)
			if known != (code != future) || n["action"] != wantAction || !strings.HasPrefix(message, explanation+suffix) {
				t.Errorf("%s: %s", n["action"], message)
			}
			if code == future && (!strings.Contains(message, code) || !strings.Contains(message, "non conosco")) {
				t.Error("wrong explanation", message)
			}
			t.Log(message)
		})
	}
}
