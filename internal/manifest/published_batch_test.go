package manifest

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestPublishedBatchGatewaySnapshot(t *testing.T) { // MCP-50T-01
	raw, err := os.ReadFile("testdata/semantic-search-batch-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if input, err := os.ReadFile("../../.codex-input/semantic-search-batch-v1.json"); err == nil {
		if !bytes.Equal(raw, input) {
			t.Fatal("task-51m snapshot drift")
		}
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var want Capability
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range m.Capabilities {
		if c.CapabilityID != want.CapabilityID {
			continue
		}
		var ceiling, expected struct{ HardMaxResultBytes int64 }
		if json.Unmarshal(c.BaseCostEnvelope, &ceiling) != nil || json.Unmarshal(want.BaseCostEnvelope, &expected) != nil || ceiling != expected || c.MCPClass != "MCP_INTERNAL" {
			t.Fatal("internal batch envelope drift")
		}
		var a, b any
		if json.Unmarshal(c.InputSchema, &a) != nil || json.Unmarshal(want.InputSchema, &b) != nil || !reflect.DeepEqual(a, b) ||
			c.Owner != want.Owner || c.RequiredAuthorization != want.RequiredAuthorization || c.ToolEligible ||
			c.GatewayBindingRef != want.GatewayBindingRef || c.OperationClass != want.OperationClass || !reflect.DeepEqual(c.AllowedActors, want.AllowedActors) {
			t.Fatal("batch dispatch contract differs from Gateway")
		}
		return
	}
	t.Fatal("missing published batch")
}

func TestAnalysisManifestCompatibilityIsPinnedPerPublicationState(t *testing.T) {
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if m.PredecessorVersion != "1.21.0-extraction-unit-batch-v1" {
		t.Fatal("invalid extraction-unit manifest predecessor", m.PredecessorVersion)
	}
	for i, c := range m.Capabilities {
		if c.ToolName != "semantic.search.batch" {
			continue
		}
		for _, tc := range []struct{ state, checksum, beforeHeader, dt7BeforeAsset, dt7FullAssess, dt7, dt2, fileBatch, previous, current, f2, mandate, batch, service, discovery, history, onboarding, predecessor string }{
			{"ACTIVE", "14e72c078326daef545dbd5f6205018dc98e55d1144e2cb60275320a6407466e", "9af47f685a469558256946d4d758e8a07946d7cccc573c8ffdca9f003d8c52f7", "7ff1f5435088eb4d85971c924add415d2c5256173af53416cff30025ecfda7fa", "5821ac5fcd183ed1bfcbca9a8cb2a5ed0d17eff4242609ed5c93a9af0e417766", "913328456f37100fe456d663fc9b255c69fe3b439c82926a284b26028f6521a7", "5b641b39e283f92b721ce9880128ee5eae7e4dc82110d2e77cff2c8c6d98ebcb", "b905737b778a57d63ab4fd590e299223be560e8e7176703fe1071bb7f4a8e717", "a921e8f8d33eefa0dc9a370f3282729fce2e8b98383c240fb9b108fca2aee895", "a63b9b76e4df9324c7a00e292406d0ceed76a2b92a56da683e51d9180d43cea6", "7fb977dc7761545a0377bae5758a222f797a09a621116e64a262e88af9e55780", "03c63fd829636f176eef2b796a9812db9cdcd1e27157a930cecf29e92422e435", "e7e6f5813ddaa6093f7ca632c8747b5721cf666ceae70ee08870fba02a944cd8", servicePredecessorActive,
				"3be35916aed3ecbd914764ccc0650a17d718c49f810e2c4818ac6cf2428c981a", "7172623aaf380a14a7833b0ca57e814534afe6a427674f34955f2be606066b19", "08862439ab1b90c615bbaa8bad44e9bf4ebcdfbbdd650a8c6cc5abc60a75c984", "0c624454825ebc571690961be309c38d27d78e96ab64e7903ea99c359c4f8daa"},
			{"INACTIVE", "ba9f6ad9dd077fc1e6c68640b1f785f2587cecc84da871b93076543d46c64927", "988f8721c09f5b04ae5b4da4bf26abeb172e13ef95462c2a010fecb5761c8ef5", "d520becc0d861ecd433de4a69629087950a94a74d876b1289da3369f8e9a1dee", "fbde04867d3c9c1f506d91944f8b8d58dac2c8cc3d1924dbfacbb9de98c6cc60", "c144051a7a88ccd097c5972956bbfd28d8a1206e6803be62421834b42b000cdc", "0881084efe13bb26e80296eddc47c300408744fba226a10589b3299453d3eceb", "8073c16b0552945526e56532a333e26c70ca2179f8cb963030e9cd5801cd1ec3", "e3c15a19bd43021d814389e0de0237f0c4f6aaf3f969144739f02e113359b12f", "75ebc69d25ed8792006f7dc9d50b9a26cabfd24150e8af1880540f25594ac960", "19e472ca950cc2715fd66abc5f05455c0afa4014d88453a6e3c8d5fd192740a2", "3f05576e964f3b0701205957e3fd0afaf912ac56737fb96f2e1b9b5c0755b249", "69068a4131dbbbf64547992769c0dc7459150644da5b159a3dc71b425b711acb", "c7fb1fb1603afce39efab853676e831870792d78fea4f7507a28aa17177ea8e6",
				"1df860e9f539a0ca13b21c700cca7b30c9fd2bd2019808d4a6cd9bbe332f6de5", "6148bea615ac223c448c17930a181ca8ea7b93a124d55bcbcc4331712ee4a8cb", "3af54401e8228fec468659aee03591e45183c1e3d54f7ab52d973b94f442fb0e", "42cdc29936d851ef039488b4ba3488be3aadcb4e03b45906e4de9ae22b424e2f"},
			{"ABSENT", "bd5d47f991adedb54a46d89bd84e413ae67143000994bbdf98d434fa7ddd26dd", "c1643905e44baee68dc7ff7965bcfc87726098d3735ee830bc2c314e19361385", "8cf795af10745e2258703df54c45491bed025fa46390a5d4a1a45e7f44a31cd2", "c63a1b1be88479d62b2a0aa61d5dc1aa4277d9e96bb7150c69669ed64e1f742c", "a3b12b8814f16c8c98b709c3505e357e0a52005d003ee31626a72604c4b064f0", "076fcdaffd20866ac6037f331d9d19f15b5229001d2fab25d69ae58ffc355f86", "d3424bd60282a91a01931e20603c1c908622bc8b640c8631a24e9534982df90d", "1e8282cd25f55e5d0f0eba517b533c6d95c46bd3bf969f8ee410cf47b8c202f4", "624a87cb7c37d65dac42f3b86702fc7e76db2a7b170355c2326c67bd34b46848", "c57655b10075c4833d89acea63003f967c313e38b4193bca760b43fabbda25e8", "0238f978c6184b9703417c567bfc3fb722ffa8eeafa7b1a81c164d39f33e2cdb", "af7ac12ca605d6668a9ec81e83bd693be7d03ee4c4e2c974e23c3426596f44b9", "30e36b213832149b121d7e490e8b412e18cd6abb3626ef7ce9dd361596e01618",
				"3e41958b9fabcfbc02d640d82de5fb4211db56931ab6cb36fb31ac9f2ae0ad1b", "5350664e3cca34f63afe279ff1d3a1e4a0ed25025886b5e428bd651bed35474e", "8b12709d6a4bcac49a53c5bb53cb8f9b668529d48a9ae61bd8da35d1bc295c45", "e7ee7a2c2ed3030133a96f20a7c416bd158c38cc9775cb1b59503842c2f008ab"},
		} {
			if tc.state == "ABSENT" {
				m.Capabilities = append(m.Capabilities[:i], m.Capabilities[i+1:]...)
			} else {
				m.Capabilities[i].PublicationState = tc.state
			}
			sum, err := m.Checksum()
			prior := map[string]string{
				"ACTIVE":   "488cfc72b2d54df1ca540ebb9884042be5961cceeb1890939e739983559dd23c",
				"INACTIVE": "9dec05adf4f6ae3ff896ba5df07244c91e12e98a94f164f4bdcf96249b0b6fca",
				"ABSENT":   "5e66f522975b589be2fa17770ee5747084dea2fdacdd5fc68303fae09afa2099",
			}[tc.state]
			previous := beforeReferences[sum]
			want := []string{sum, tc.f2, previous, beforeExchange[previous], prior, tc.checksum, tc.beforeHeader, tc.dt7BeforeAsset, tc.dt7FullAssess, tc.dt7, tc.dt2, tc.fileBatch, tc.previous, tc.current, tc.service, tc.mandate, tc.batch, tc.discovery, tc.history, tc.onboarding, tc.predecessor, "01d00a53be5614115924b4775e0d098938ebae2e8e713ef8dd5b4c772e520c24"}
			if err != nil || beforeBoundary[beforeExchange[previous]] != prior || beforeDetails[prior] != tc.checksum || AnalysisPredecessor(sum) != tc.f2 || AnalysisCSVWriteManifest(sum) != tc.service || !reflect.DeepEqual(AnalysisManifests(sum), want) {
				t.Fatal(tc.state, sum, err)
			}
		}
		if got := AnalysisManifests("unknown"); !reflect.DeepEqual(got, []string{"unknown"}) {
			t.Fatal(got)
		}
		return
	}
	t.Fatal("batch descriptor missing")
}
