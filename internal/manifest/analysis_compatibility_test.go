package manifest

import (
	"slices"
	"testing"
)

const servicePredecessorActive = "a5daebe093a64669ccd8213a5222f0e7488c2278b6b0614ac29e2db449b3a1e6"

func TestAnalysisPredecessorResumesPlansOfTheManifestInService(t *testing.T) {
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(m.Capabilities, func(c Capability) bool { return c.CapabilityID == "ouf.semantic.search.batch" })
	if i < 0 || m.Capabilities[i].PublicationState != "ACTIVE" {
		t.Fatal("missing active published batch baseline")
	}
	for _, tc := range []struct{ state, trainV, f2, csvAnchor, onboarding string }{
		{"ACTIVE", "a921e8f8d33eefa0dc9a370f3282729fce2e8b98383c240fb9b108fca2aee895", "7fb977dc7761545a0377bae5758a222f797a09a621116e64a262e88af9e55780", servicePredecessorActive, "08862439ab1b90c615bbaa8bad44e9bf4ebcdfbbdd650a8c6cc5abc60a75c984"},
		{"INACTIVE", "e3c15a19bd43021d814389e0de0237f0c4f6aaf3f969144739f02e113359b12f", "19e472ca950cc2715fd66abc5f05455c0afa4014d88453a6e3c8d5fd192740a2", "c7fb1fb1603afce39efab853676e831870792d78fea4f7507a28aa17177ea8e6", "3af54401e8228fec468659aee03591e45183c1e3d54f7ab52d973b94f442fb0e"},
		{"REMOVED", "1e8282cd25f55e5d0f0eba517b533c6d95c46bd3bf969f8ee410cf47b8c202f4", "c57655b10075c4833d89acea63003f967c313e38b4193bca760b43fabbda25e8", "30e36b213832149b121d7e490e8b412e18cd6abb3626ef7ce9dd361596e01618", "8b12709d6a4bcac49a53c5bb53cb8f9b668529d48a9ae61bd8da35d1bc295c45"},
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
		lineage := AnalysisManifests(sum)
		t2 := AnalysisPredecessor(sum)
		if t2 == "" || AnalysisPredecessor(t2) != tc.trainV || AnalysisPredecessor(tc.trainV) != tc.f2 ||
			AnalysisCSVWriteManifest(t2) != tc.csvAnchor || AnalysisCSVWriteManifest(sum) != tc.csvAnchor ||
			!slices.Equal(lineage[1:], AnalysisManifests(t2)) {
			t.Fatalf("%s: manifest %s has unexpected lineage or CSV anchor: %v", tc.state, sum, lineage)
		}
		if !slices.Contains(AnalysisManifests(sum), tc.onboarding) || AnalysisPredecessor(tc.onboarding) != "" {
			t.Fatalf("%s: manifest %s must resume 1.18.0 plans without chaining", tc.state, sum)
		}
	}
}
