package manifest

import (
	"slices"
	"strings"
	"testing"
)

func TestReferenceSearchManifest(t *testing.T) {
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range m.Capabilities {
		if c.ToolName != "urban.object.related_search" {
			continue
		}
		text := strings.Join(c.UseWhen, " ")
		for _, term := range []string{"OUTBOUND", "INBOUND", "definition.iri", "semantic_id", "THS"} {
			if !strings.Contains(text, term) {
				t.Error("missing guidance", term)
			}
		}
		return
	}
	t.Fatal("missing related search")
}

const servicePredecessorActive = "a5daebe093a64669ccd8213a5222f0e7488c2278b6b0614ac29e2db449b3a1e6"

func TestHeaderWaitKeepsMatchingAnalysisHistory(t *testing.T) {
	for current, previous := range beforeHeader {
		if withHeader[previous] != current || AnalysisPredecessor(previous) == "" ||
			AnalysisCSVWriteManifest(current) != AnalysisCSVWriteManifest(previous) {
			t.Fatal("changed write fence or ambiguous variant", current)
		}
		old := AnalysisManifests(previous)
		seen := AnalysisManifests(current)
		for _, ancestor := range old {
			if !slices.Contains(seen, ancestor) {
				t.Fatal("lost prior practice", current, ancestor)
			}
		}
		for _, sum := range seen {
			if prior := beforeHeader[sum]; prior != "" && !slices.Contains(old, prior) {
				t.Fatal("unrelated variant", current, sum)
			}
		}
	}
}

func TestProposalPageKeepsMatchingAnalysisHistory(t *testing.T) {
	// Three API states, two key modes, two term modes, three codelist
	// profiles and three batch publication states.
	if len(beforeProposalPage) != 3*2*2*3*3 {
		t.Fatal("unexpected proposal page variants", len(beforeProposalPage))
	}
	for current, previous := range beforeProposalPage {
		old := AnalysisManifests(previous)
		if withProposalPage[previous] != current || len(old) < 2 ||
			AnalysisCSVWriteManifest(current) != AnalysisCSVWriteManifest(previous) {
			t.Fatal("changed write fence or ambiguous variant", current)
		}
		seen := AnalysisManifests(current)
		for _, ancestor := range seen {
			if prior := beforeProposalPage[ancestor]; prior != "" && !slices.Contains(old, prior) {
				t.Fatal("unrelated variant", current, ancestor)
			}
		}
		for _, ancestor := range old {
			if !slices.Contains(seen, ancestor) {
				t.Fatal("lost prior practice", current, ancestor)
			}
		}
	}
}

func TestCSVLocalManifest(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	load := func(setting string) string {
		t.Setenv(CSVLocalKeySetting, setting)
		snapshot, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, err := snapshot.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	const historical = "0be58047812bd36528314d0adea0f4d1d5884ac62b052a867b30684807f95499" // voce 110: practice proposal list
	for _, setting := range []string{"", "false", "true", "false"} {
		sum := load(setting)
		if setting == "true" {
			if sum == historical || !slices.Contains(AnalysisManifests(sum), historical) || AnalysisCSVWriteManifest(sum) != AnalysisCSVWriteManifest(historical) {
				t.Fatal(sum)
			}
		} else if beforeDetails[beforeBoundary[beforeExchange[beforeReferences[beforeProposalPage[sum]]]]] != "1302b96a0c9ccf968024097128e7c89be016395a8bcaf6699f7ecf2bf8803ff8" || !slices.Contains(AnalysisManifests(sum), "ec833dcf53db70b6b98f7839b9813542462a24aece20ccd7a72a15ef01f77e92") || !slices.Contains(AnalysisManifests(sum), historical) {
			t.Fatal("disabled", sum)
		}
	}
}

func TestCSVMeaningPreviousPractice(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	t.Setenv(CSVMissingTermsSetting, "true")
	for local, prior := range map[string]string{"false": "4f7ab4c5170c28c1e2b5d53def999a7717bf24a9c8601d2c737e9ce05a6af3ea", "true": "0ea36a7adaeecf965740e84a3af2f0f7af4de57477fd6cea05e6e2c2c79fe3eb"} {
		t.Setenv(CSVLocalKeySetting, local)
		m, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, err := m.Checksum()
		if err != nil || !slices.Contains(AnalysisManifests(sum), prior) {
			t.Fatal(sum, err)
		}
	}
}

func TestAnalysisPredecessorResumesPlansOfTheManifestInService(t *testing.T) {
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(m.Capabilities, func(c Capability) bool { return c.CapabilityID == "ouf.semantic.search.batch" })
	if i < 0 || m.Capabilities[i].PublicationState != "ACTIVE" {
		t.Fatal("missing active published batch baseline")
	}
	for _, tc := range []struct{ state, service, csvAnchor, onboarding string }{
		{"ACTIVE", "7fb977dc7761545a0377bae5758a222f797a09a621116e64a262e88af9e55780", servicePredecessorActive, "08862439ab1b90c615bbaa8bad44e9bf4ebcdfbbdd650a8c6cc5abc60a75c984"},
		{"INACTIVE", "19e472ca950cc2715fd66abc5f05455c0afa4014d88453a6e3c8d5fd192740a2", "c7fb1fb1603afce39efab853676e831870792d78fea4f7507a28aa17177ea8e6", "3af54401e8228fec468659aee03591e45183c1e3d54f7ab52d973b94f442fb0e"},
		{"REMOVED", "c57655b10075c4833d89acea63003f967c313e38b4193bca760b43fabbda25e8", "30e36b213832149b121d7e490e8b412e18cd6abb3626ef7ce9dd361596e01618", "8b12709d6a4bcac49a53c5bb53cb8f9b668529d48a9ae61bd8da35d1bc295c45"},
	} {
		if tc.state == "REMOVED" {
			m.Capabilities = slices.Delete(m.Capabilities, i, i+1)
		} else {
			m.Capabilities[i].PublicationState = tc.state
		}
		sum, err := m.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		if got := AnalysisPredecessor(sum); got != tc.service || AnalysisPredecessor(got) != tc.csvAnchor || AnalysisCSVWriteManifest(sum) != tc.csvAnchor {
			t.Fatalf("%s: manifest %s selects predecessor %q, want %q", tc.state, sum, got, tc.service)
		}
		if !slices.Contains(AnalysisManifests(sum), tc.onboarding) || AnalysisPredecessor(tc.onboarding) != "" {
			t.Fatalf("%s: manifest %s must resume 1.18.0 plans without chaining", tc.state, sum)
		}
	}
}
