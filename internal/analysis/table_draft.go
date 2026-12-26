package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const (
	TableCatalogSetting = "OUF_ANALYSIS_TABLE_CATALOG_HASH"
	TableRowClasses     = "semantic.discovery.row-classes"
	TableAssess         = "semantic.discovery.assess"
	TableReviewRequired = "TABLE_REVIEW_REQUIRED"
	TableBatchDisabled  = "SEM_REVIEW_BATCH_DISABLED"
)

var tableReference = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:._~/#%@+\-]*$`)
var tableCommandKey = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:._~\-]{0,127}$`)

func ValidTableReference(s string) bool  { return len(s) <= 2048 && tableReference.MatchString(s) }
func ValidTableCommandKey(s string) bool { return tableCommandKey.MatchString(s) }

func TableCatalogHash() string { return os.Getenv(TableCatalogSetting) }

func TableReviewOrigin() string {
	origin, err := url.Parse(os.Getenv("MCP_TABLE_REVIEW_ORIGIN"))
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		(origin.Path != "" && origin.Path != "/") || origin.RawQuery != "" || origin.Fragment != "" || origin.ForceQuery {
		return ""
	}
	origin.Path = ""
	return origin.String()
}

// AtReviewOrigin tells whether a link is a page of the site at origin. The same
// site may be written in two ways: capital letters in the name, or the port 443
// that https implies. Any other difference is another site.
func AtReviewOrigin(origin, link string) bool {
	site := func(address string) string {
		u, err := url.Parse(address)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
			return ""
		}
		port := u.Port()
		if port == "" {
			port = "443"
		}
		// Only A-Z: outside ASCII a small letter may turn another name into ours.
		host := strings.Map(func(r rune) rune {
			if r >= 'A' && r <= 'Z' {
				return r + 'a' - 'A'
			}
			return r
		}, u.Hostname())
		return net.JoinHostPort(host, port)
	}
	own := site(origin)
	return own != "" && own == site(link)
}

type TableKeyEvidence struct {
	Scope    string `json:"scope"`
	Rows     int64  `json:"rows"`
	Distinct int64  `json:"distinct"`
	Nulls    *int64 `json:"nulls"`
}

func (k TableKeyEvidence) FullUnique() bool {
	return k.Scope == "FULL_PROFILE" && k.Rows > 0 && k.Rows == k.Distinct && k.Nulls != nil && *k.Nulls == 0
}

var ErrTableMappingUnsupported = errors.New("TABLE_MAPPING_UNSUPPORTED")

type TableClassCandidate struct {
	Published   json.RawMessage   `json:"published,omitempty"`
	ClassRef    string            `json:"classRef"`
	Publication *PublishedMatch   `json:"publicationRef,omitempty"`
	Definition  json.RawMessage   `json:"definition,omitempty"`
	Evidence    []json.RawMessage `json:"evidence,omitempty"`
	Gaps        []json.RawMessage `json:"gaps,omitempty"`
}

type TableRowClass struct {
	SearchStage    int                       `json:"searchStage,omitempty"`
	ClassRetry     *CSVMeaningRetry          `json:"classRetry,omitempty"`
	Probed         map[string]bool           `json:"probed,omitempty"`
	Pipeline       *CSVPipeline              `json:"pipeline,omitempty"`
	MeaningRetry   *CSVMeaningRetry          `json:"meaningRetry,omitempty"`
	MeaningCache   map[string]CSVMeaningText `json:"meaningCache,omitempty"`
	RangesChecked  bool                      `json:"rangesChecked,omitempty"`
	TriedClasses   []string                  `json:"triedClasses,omitempty"`
	Candidates     []TableClassCandidate     `json:"candidates"`
	RecommendedRef string                    `json:"recommendedRef,omitempty"`
	ClassRef       string                    `json:"classRef,omitempty"`
	State          string                    `json:"state,omitempty"`
	Reason         string                    `json:"reason,omitempty"`
	Refusal        *OwnerRefusal             `json:"refusal,omitempty"`
	// The words of the person in the last CSV search, and whether they are
	// exactly the name of an offered class.
	Hint      string `json:"hint,omitempty"`
	HintExact bool   `json:"hintExact,omitempty"`
}

type TableClassChoice struct {
	Action   string `json:"action"`
	ClassRef string `json:"classRef,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type TableTarget struct {
	Ordinal    int            `json:"ordinal"`
	SubjectRef string         `json:"subjectRef,omitempty"`
	Path       []string       `json:"path,omitempty"`
	Transform  TableTransform `json:"transform,omitzero"`
	TargetRef  string         `json:"targetRef,omitempty"`
}

type TableTransform struct {
	ID      string          `json:"id"`
	Version int             `json:"version"`
	Args    json.RawMessage `json:"args"`
}

type TableAssessment struct {
	Published   json.RawMessage   `json:"published,omitempty"`
	Terms       []CSVTerm         `json:"terms,omitempty"`
	Group       *TableGroup       `json:"group,omitempty"`
	Codelist    *TableCodelist    `json:"codelist,omitempty"`
	Verdict     string            `json:"verdict"`
	AssessRef   string            `json:"assessRef,omitempty"`
	BindingHash string            `json:"bindingHash,omitempty"`
	ExpiresAt   time.Time         `json:"expiresAt,omitzero"`
	Evidence    []json.RawMessage `json:"evidence,omitempty"`
	Gaps        []json.RawMessage `json:"gaps,omitempty"`
	ReasonCodes []string          `json:"reasonCodes,omitempty"`
}

type TableCandidate struct {
	TermRef    string         `json:"termRef"`
	SubjectRef string         `json:"subjectRef"`
	Path       []string       `json:"path"`
	Transform  TableTransform `json:"transform,omitzero"`
	TableAssessment
	Origin            TableCandidateRef      `json:"origin,omitzero"`
	AssessmentBinding TableAssessmentBinding `json:"assessmentBinding,omitzero"`
}

type TableGroup struct {
	Ref         string             `json:"groupRef"`
	Kind        string             `json:"kind"`
	Members     []TableGroupMember `json:"members"`
	SubjectRef  string             `json:"subjectRef"`
	Path        []string           `json:"path"`
	Transform   TableTransform     `json:"transform"`
	Publication *PublishedMatch    `json:"publicationRef,omitempty"`
	Evidence    []json.RawMessage  `json:"evidence,omitempty"`
}

type TableGroupMember struct {
	Ordinal int    `json:"ordinal"`
	Role    string `json:"role"`
	Reader  string `json:"reader,omitempty"`
}

type TableCodelist struct {
	Automatic bool `json:"automatic,omitempty"`
	// Only populated on a copy for the chat response.
	OmittedSchemes  int              `json:"omittedSchemes,omitempty"`
	Notice          string           `json:"notice,omitempty"`
	Schemes         []CodelistScheme `json:"schemes,omitempty"`
	Truncated       bool             `json:"truncated,omitempty"`
	Proposal        json.RawMessage  `json:"proposal,omitempty"`
	Property        *PublishedMatch  `json:"propertyPublication,omitempty"`
	Vocabulary      *PublishedMatch  `json:"vocabularyPublication,omitempty"`
	ValueMap        *PublishedMatch  `json:"valueMapPublication,omitempty"`
	CodelistRef     string           `json:"codelistRef"`
	ValueMapRef     string           `json:"valueMapRef"`
	Matched         *int             `json:"matched"`
	Unmatched       *int             `json:"unmatched"`
	Ambiguous       *int             `json:"ambiguous"`
	UnmatchedPolicy string           `json:"unmatchedPolicy"`
}

func (g TableGroup) Valid(anchor int, subject string) bool {
	if !ValidTableReference(g.Ref) || (g.Kind != "GEOMETRY" && g.Kind != "ADDRESS" && g.Kind != "CONTACT") ||
		g.SubjectRef != subject || len(g.Members) < 2 || len(g.Members) > BatchMaxItems ||
		len(g.Path) < 1 || len(g.Path) > 8 || len(g.Evidence) == 0 || !ValidTableReference(g.Transform.ID) || g.Transform.Version < 1 {
		return false
	}
	seen, roles := map[int]bool{}, map[string]bool{}
	for _, member := range g.Members {
		if member.Ordinal < 0 || member.Ordinal >= 1024 || seen[member.Ordinal] || roles[member.Role] ||
			!ValidTableReference(member.Role) {
			return false
		}
		seen[member.Ordinal], roles[member.Role] = true, true
	}
	return seen[anchor]
}

func (c TableCodelist) Valid() bool {
	return len(c.Proposal) == 0 && ValidTableReference(c.CodelistRef) && ValidTableReference(c.ValueMapRef) &&
		c.Matched != nil && c.Unmatched != nil && c.Ambiguous != nil && *c.Matched >= 0 && *c.Unmatched >= 0 &&
		*c.Ambiguous >= 0 && *c.Ambiguous <= *c.Unmatched && (c.UnmatchedPolicy == "KEEP_RAW" || c.UnmatchedPolicy == "BLOCK")
}

func (g TableGroup) Executable() bool {
	if g.Publication == nil || len(g.Path) != 1 || g.Path[0] != g.Publication.SemanticID || g.Transform.Version != 1 {
		return false
	}
	switch g.Transform.ID {
	case "POINT_FROM_LAT_LON_V1":
		if g.Kind != "GEOMETRY" || len(g.Members) != 2 || (len(g.Transform.Args) != 0 && string(g.Transform.Args) != "{}") {
			return false
		}
		for _, member := range g.Members {
			if member.Role != "lat" && member.Role != "lon" {
				return false
			}
			switch member.Reader {
			case "DECIMAL_DOT_V1", "DECIMAL_COMMA_V1", "INTEGER_V1":
			default:
				return false
			}
		}
	case "TEXT_JOIN_V1":
		var params struct{ Separator string }
		if g.Kind == "GEOMETRY" || json.Unmarshal(g.Transform.Args, &params) != nil || params.Separator == "" || len([]rune(params.Separator)) > 8 {
			return false
		}
		var only map[string]json.RawMessage
		if json.Unmarshal(g.Transform.Args, &only) != nil || len(only) != 1 || only["separator"] == nil {
			return false
		}
		for _, member := range g.Members {
			if member.Reader != "IDENTITY" && member.Reader != "TEXT_NFC_TRIM_V1" {
				return false
			}
		}
	default:
		return false
	}
	return true
}

func (c TableCodelist) Executable() bool {
	if !c.Valid() || *c.Unmatched != 0 || *c.Ambiguous != 0 || c.Property == nil || c.Vocabulary == nil || c.ValueMap == nil {
		return false
	}
	return c.CodelistRef == c.Vocabulary.SemanticID &&
		(c.ValueMapRef == c.ValueMap.SemanticID || c.ValueMapRef == c.ValueMap.SemanticID+"@"+c.ValueMap.PublicationSetID)
}

type TableDisposition struct {
	MeaningOptions  []CSVMeaningOption `json:"meaningOptions,omitempty"`
	Kind            string             `json:"kind"`
	Publication     *PublishedMatch    `json:"publicationRef,omitempty"`
	Preferred       *TableCandidate    `json:"preferred,omitempty"`
	Alternatives    []TableCandidate   `json:"alternatives,omitempty"`
	ReasonCode      string             `json:"reasonCode,omitempty"`
	Reason          string             `json:"reason,omitempty"`
	Proposal        json.RawMessage    `json:"proposal,omitempty"`
	GroupRef        string             `json:"groupRef,omitempty"`
	Role            string             `json:"role,omitempty"`
	Group           *TableGroup        `json:"group,omitempty"`
	KeyEvidence     *TableKeyEvidence  `json:"keyEvidence,omitempty"`
	KeyPosition     *int               `json:"keyPosition,omitempty"`
	KeyRef          string             `json:"keyRef,omitempty"`
	CodelistRef     string             `json:"codelistRef,omitempty"`
	Matched         *int               `json:"matched,omitempty"`
	Unmatched       *int               `json:"unmatched,omitempty"`
	Ambiguous       *int               `json:"ambiguous,omitempty"`
	UnmatchedPolicy string             `json:"unmatchedPolicy,omitempty"`
	ValueMapRef     string             `json:"valueMapRef,omitempty"`
	TargetOrdinals  []int              `json:"targetOrdinals,omitempty"`
}

type TableItem struct {
	AccessLabel       string            `json:"-"`
	RejectedMeanings  []string          `json:"-"`
	OriginalIntent    string            `json:"-"`
	Sources           []TableWorkOption `json:"-"`
	SearchedIntents   []string          `json:"searchedIntents,omitempty"`
	Ordinal           int               `json:"ordinal"`
	Name              string            `json:"name"`
	DataType          string            `json:"dataType"`
	Reading           string            `json:"reading,omitempty"`
	Examples          []json.RawMessage `json:"examples"`
	RemainingAttempts int               `json:"remainingAttempts"`
	Disposition       TableDisposition  `json:"disposition"`
	EvidenceRefs      []string          `json:"evidenceRefs"`
	Truncated         bool              `json:"truncated,omitempty"`
}

type TableDraft struct {
	CSVPropertyRefused bool `json:"-"`
	// ConfirmedKey names the columns that the person confirmed as the key. It
	// outlives the command that carried the answer.
	ConfirmedKey []string `json:"-"`
	// Pending meanings outside Items, read under the same revision fence.
	CSVRepeated             []CSVColumnRef    `json:"-"`
	OtherMeanings           []TableItem       `json:"-"`
	ReviewScope             *CSVReviewScope   `json:"-"`
	Terms                   *CSVTerms         `json:"-"`
	CatalogCheck            *CSVCatalogCheck  `json:"-"`
	CSVPrevious             CSVSearchSummary  `json:"-"`
	CSVPlan                 *CSVReading       `json:"-"`
	CSVReviewColumns        []CSVColumnRef    `json:"-"`
	OtherWordsColumns       []CSVColumnRef    `json:"-"`
	RefusedColumns          []CSVColumnRef    `json:"-"`
	ProposalKey             string            `json:"proposalKey,omitempty"`
	CSVState                string            `json:"-"`
	AnalysisID              string            `json:"analysisId"`
	ReviewID                string            `json:"tableReviewId"`
	Revision                int64             `json:"revision"`
	Phase                   string            `json:"phase"`
	ProfileRef              *UnitProfileRef   `json:"profileRef"`
	CatalogHash             string            `json:"catalogHash"`
	RowClass                TableRowClass     `json:"rowClass"`
	Counts                  TableCounts       `json:"counts"`
	ReviewOrigin            string            `json:"-"`
	SemanticCount           int               `json:"-"`
	SemanticPrepared        bool              `json:"-"`
	SemanticBatchID         string            `json:"-"`
	PreviousSemanticBatchID string            `json:"previousSemanticBatchId,omitempty"`
	PriorSemanticBatchIDs   []string          `json:"-"`
	StaleAssessment         *TableAssessInput `json:"-"`
	SemanticReviewRequired  bool              `json:"semanticReviewRequired"`
	AllowedActions          []string          `json:"allowedActions"`
	MappingHash             string            `json:"mappingHash,omitempty"`
	Items                   []TableItem       `json:"items"`
	NextCursor              string            `json:"nextCursor,omitempty"`
	Truncated               bool              `json:"truncated,omitempty"`
	Reason                  string            `json:"-"`
	Due, Created            time.Time         `json:"-"`
	LeaseUntil              time.Time         `json:"-"`
	AdoptionPending         bool              `json:"-"`
	Start                   BatchStart        `json:"-"`
}

type TableCounts struct {
	Total   int `json:"total"`
	Pending int `json:"pending"`
}

type TableChange struct {
	Ordinal        *int            `json:"ordinal,omitempty"`
	Action         string          `json:"action"`
	ClassRef       string          `json:"classRef,omitempty"`
	AssessRef      string          `json:"assessRef,omitempty"`
	Reason         string          `json:"reason,omitempty"`
	TargetOrdinals []int           `json:"targetOrdinals,omitempty"`
	Intent         string          `json:"intent,omitempty"`
	Proposal       json.RawMessage `json:"proposal,omitempty"`
}

type TableCommand struct {
	Key                  string                     `json:"commandKey"`
	Revision             int64                      `json:"expectedRevision"`
	MappingHash          string                     `json:"mappingHash,omitempty"`
	Changes              []TableChange              `json:"changes,omitempty"`
	Choice               *TableClassChoice          `json:"rowClassChoice,omitempty"`
	ResumeVerified       bool                       `json:"-"`
	ResubmitBatchID      string                     `json:"-"`
	VerifiedPublications []TableVerifiedPublication `json:"-"`
	Action               string                     `json:"-"`
}

type TableReceipt struct {
	Repeated                []CSVColumnRef       `json:"repeated,omitempty"`
	AnalysisID              string               `json:"analysisId"`
	ReviewID                string               `json:"tableReviewId"`
	Revision                int64                `json:"revision"`
	Phase                   string               `json:"phase"`
	Outcomes                []TableChangeOutcome `json:"outcomes,omitempty"`
	PreviousSemanticBatchID string               `json:"previousSemanticBatchId,omitempty"`
}

type TableChangeOutcome struct {
	HistoryInDraft  bool     `json:"historyInDraft,omitempty"`
	SearchedIntents []string `json:"searchedIntents,omitempty"`
	Ordinal         int      `json:"ordinal"`
	Status          string   `json:"status"`
	ReasonCode      string   `json:"reasonCode,omitempty"`
}

type TableStore interface {
	ReadTableDraft(context.Context, Scope, string, string, string, int, int, int64) (TableDraft, error)
	ApplyTableCommand(context.Context, Scope, string, string, string, TableCommand, time.Time) (TableReceipt, error)
}

type TableReviewContextStore interface {
	IsTableReviewContext(context.Context, string) (bool, error)
}

type TableWork struct {
	BeforePlan                   bool
	Start                        BatchStart
	Scope                        Scope
	Fence                        string
	Revision                     int64
	Phase, CatalogHash, ClassRef string
	Lease                        time.Time
	Columns                      []TableWorkItem
}

type TableWorkItem struct {
	CSVTextOnly bool
	Ordinal     int
	Name        string
	Metadata    BatchPreviewColumn
	State       TableWorkState
}

type TableWorkState struct {
	SearchDomain string `json:"searchDomain,omitempty"`
	// Keep the initial discovery reference when a renewal uses the published revision.
	MeaningOrigin    *TableCandidateRef `json:"meaningOrigin,omitempty"`
	RejectedMeanings []string           `json:"rejectedMeanings,omitempty"`
	ClassLookup      string             `json:"classLookup,omitempty"`
	// Of the row only: TableDraft.ConfirmedKey, kept by a later class search.
	ConfirmedKey        []string          `json:"confirmedKey,omitempty"`
	SearchCatalog       string            `json:"searchCatalog,omitempty"`
	UnverifiableTerms   []string          `json:"unverifiableTerms,omitempty"`
	SearchedIntents     []string          `json:"searchedIntents,omitempty"`
	PublishedSearch     bool              `json:"publishedSearch,omitempty"`
	ReplyLooks          int               `json:"replyLooks,omitempty"`
	ReplyDigest         string            `json:"replyDigest,omitempty"`
	AssessmentRevision  int64             `json:"assessmentRevision,omitempty"`
	AssessmentDigest    string            `json:"assessmentDigest,omitempty"`
	AssessmentPending   bool              `json:"assessmentPending,omitempty"`
	Stage               string            `json:"stage"`
	Attempts            int               `json:"attempts"`
	Started             time.Time         `json:"started,omitzero"`
	RequestID           string            `json:"requestId,omitempty"`
	RequestHash         string            `json:"requestHash,omitempty"`
	DiscoveryBinding    string            `json:"discoveryBinding,omitempty"`
	CompletedCount      *int              `json:"completedCount,omitempty"`
	OwnerEnd            time.Time         `json:"ownerEnd,omitzero"`
	Reformulations      int               `json:"reformulations"`
	Intent              string            `json:"intent,omitempty"`
	Sources             []TableWorkOption `json:"sources,omitempty"`
	Options             []TableWorkOption `json:"options,omitempty"`
	Assessments         []TableCandidate  `json:"assessments,omitempty"`
	ConsecutiveFailures int               `json:"consecutiveFailures,omitempty"`
}

type TableWorkOption struct {
	RangeIRI      string          `json:"rangeIri,omitempty"`
	Meaning       *CSVMeaningText `json:"meaning,omitempty"`
	MeaningIRI    string          `json:"meaningIri,omitempty"`
	MeaningCode   string          `json:"meaningCode,omitempty"`
	MeaningReason string          `json:"meaningReason,omitempty"`
	TermRef       string          `json:"termRef"`
	RequestID     string          `json:"requestId,omitempty"`
	CandidateID   string          `json:"candidateId,omitempty"`
	Publication   *PublishedMatch `json:"publication,omitempty"`
	Target        *TableTarget    `json:"retainedTarget,omitempty"`
}

type TableWorkResult struct {
	Ordinal      int
	State        TableWorkState
	Due          time.Time
	Disposition  TableDisposition
	RowClass     *TableRowClass
	CatalogHash  string
	BlockCode    string
	CheckCatalog bool
	Refusal      *OwnerRefusal
}

type TableWorkerStore interface {
	ClaimTableWork(context.Context, string, time.Time, int) (TableWork, error)
	BeginTableDispatch(context.Context, TableWork, string, time.Time) error
	FinishTableWork(context.Context, TableWork, []TableWorkResult, time.Time) error
	TableProfileSummary(context.Context, TableWork) ([]TableWorkItem, error)
}

func (c Coordinator) AuthorizeTableReview(ctx context.Context, i orchestration.Identity, action string) error {
	cap, ok := Find(c.Manifest, "source.analysis.table-review."+action)
	if !ok || cap.PublicationState != "ACTIVE" {
		return ErrUnavailable
	}
	if c.Service.Auth == nil {
		return ErrUnavailable
	}
	return c.authorize(ctx, i, cap)
}

func VerifyTableMandate(ctx context.Context, start BatchStart) error {
	gateway, _ := ctx.Value(batchMandateContextKey{}).(BatchMandateGateway)
	return verifyTableMandate(ctx, gateway, start, time.Now)
}

func verifyTableMandate(ctx context.Context, gateway BatchMandateGateway, start BatchStart, clock func() time.Time) error {
	m := start.Mandate
	expiry := m.BoundView().ExpiresAtMs
	if gateway == nil || m.State != "ACTIVE" || clock().UnixMilli() >= expiry {
		return orchestration.ErrUnauthorized
	}
	view, err := gateway.Read(ctx, m.Key())
	if err != nil {
		return err
	}
	if view.TableDiscoveryVersion != m.tableVersion() || view.Ref != m.Ref || view.Generation != m.Generation || view.AnalysisID != start.ID || view.ExpiresAtMs != expiry {
		return ErrEpochChanged
	}
	if view.State == "REVOKED" || view.State == "EXPIRED" {
		return batchMandateStateError(view.State)
	}
	if view.State != "ACTIVE" || view.Version != m.Version || clock().UnixMilli() >= expiry {
		return orchestration.ErrUnauthorized
	}
	return nil
}

func TableErrorCode(err error) string {
	if errors.Is(err, ErrTableAssessmentExpired) || errors.Is(err, ErrTableAssessBindingStale) ||
		errors.Is(err, ErrTableAdoptionReceiptRequired) || errors.Is(err, ErrTableMappingUnsupported) {
		return err.Error()
	}
	var denied *BatchMandateError
	if errors.As(err, &denied) && batchGapCode.MatchString(denied.Error()) {
		return denied.Error()
	}
	return SafeError(err)
}
