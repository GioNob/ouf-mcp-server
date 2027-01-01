//go:build ignore

// Run with go generate from the integration worktree with the predecessor in Git.
package main

import (
	"encoding/json"
	"fmt"
	"go/format"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func checksum(m *manifest.Snapshot) string {
	sum, err := m.Checksum()
	if err != nil {
		panic(err)
	}
	return sum
}

func historical(predecessor, version string) *manifest.Snapshot {
	raw, err := exec.Command("git", "show", predecessor+":internal/manifest/capabilities.json").Output()
	if err != nil {
		panic(err)
	}
	var old manifest.Snapshot
	if err := json.Unmarshal(raw, &old); err != nil {
		panic(err)
	}
	if old.Version != version {
		panic("unexpected historical manifest: " + old.Version)
	}
	return &old
}

// Pair each feature and publication variant with the identical snapshot
// immediately before CSV header waits. Historical snapshots stay untouched.
var headerPairs, detailPairs, boundaryPairs, exchangePairs, referencePairs, proposalPagePairs [][2]string

var priorReferences = historical("1bda4ec8c33994ba8146198fa778f4f5e9cae371", "1.23.0-source-api-schema-change-v1")
var priorExchange = historical("39920cb2677995a0136fbac43607fa657eca737c", "1.23.0-source-api-schema-change-v1")
var priorBoundary = historical("4a45a2f2f54ee3da4742c0b36a6761bda7b4f47d", "1.23.0-source-api-schema-change-v1")

// Only these two optional fields changed, in both native proposal schemas.
func withoutDetails(m *manifest.Snapshot) {
	// Preserve the original order of schema members in the signed payload.
	fields := regexp.MustCompile(`"(?:unit|notation)"\s*:\s*\{(?:[^{}]|\{(?:[^{}]|\{[^{}]*\})*\})*\}\s*,`)
	for i, c := range m.Capabilities {
		if c.ToolName == "semantic.propose" || c.ToolName == "source.analysis.decide" {
			m.Capabilities[i].InputSchema = fields.ReplaceAll(c.InputSchema, nil)
		}
	}
}
func headerChecksums(m *manifest.Snapshot) [3]string {
	// Only the CSV practice-list form gained an optional page offset.
	// Restore its previous schema before computing any older lineage.
	var pagedSums [3]string
	for i, c := range m.Capabilities {
		if c.ToolName != "semantic.proposal.read" {
			continue
		}
		var schema map[string]any
		if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
			panic(err)
		}
		properties := schema["properties"].(map[string]any)
		if _, ok := properties["proposalOffset"]; !ok {
			break
		}
		paged := *m
		paged.Capabilities = slices.Clone(m.Capabilities)
		pagedSums = batchChecksums(&paged)
		delete(properties, "proposalOffset")
		for _, form := range schema["oneOf"].([]any) {
			fields, _ := form.(map[string]any)["properties"].(map[string]any)
			delete(fields, "proposalOffset")
		}
		raw, err := json.Marshal(schema)
		if err != nil {
			panic(err)
		}
		m.Capabilities[i].InputSchema = raw
		break
	}
	references := *m
	references.Capabilities = slices.Clone(m.Capabilities)
	guidance := batchChecksums(&references)
	for i, c := range m.Capabilities {
		if c.CapabilityID == "urban.object.related_search" {
			m.Capabilities[i].UseWhen = priorReferences.Capabilities[i].UseWhen
		}
	}
	currentBoundary := *m
	currentBoundary.Capabilities = slices.Clone(m.Capabilities)
	exchange := batchChecksums(&currentBoundary)
	currentBoundary = *m
	currentBoundary.Capabilities = slices.Clone(m.Capabilities)
	for i, c := range currentBoundary.Capabilities {
		old := priorExchange.Capabilities[i]
		if old.CapabilityID != c.CapabilityID {
			panic("unexpected exchange capability order")
		}
		currentBoundary.Capabilities[i].BaseCostEnvelope = old.BaseCostEnvelope
		if c.CapabilityID == "urban.object.related_search" {
			currentBoundary.Capabilities[i].InputSchema = old.InputSchema
		}
	}
	boundary := batchChecksums(&currentBoundary)
	for i, c := range m.Capabilities {
		old := priorBoundary.Capabilities[i]
		if old.CapabilityID != c.CapabilityID {
			panic("unexpected capability order")
		}
		m.Capabilities[i].BaseCostEnvelope = old.BaseCostEnvelope
		if c.CapabilityID == "urban.object.related_search" {
			m.Capabilities[i].InputSchema = old.InputSchema
		}
	}
	for _, policy := range []string{"urban.object.related_search", "ouf.ingestion.acquisition.read"} {
		m.NextPolicies[policy] = priorBoundary.NextPolicies[policy]
	}
	extended := *m
	extended.Capabilities = slices.Clone(m.Capabilities)
	details := batchChecksums(&extended)
	withoutDetails(m)
	before := *m
	before.Capabilities = slices.Clone(m.Capabilities)
	before.NextPolicies = maps.Clone(m.NextPolicies)
	for _, name := range []string{"profile", "preview"} {
		p := before.NextPolicies[name]
		if p.Rules[0].Reason != "CSV_HEADER_CONFIRMATION_REQUIRED" {
			panic("missing header wait")
		}
		p.Rules = p.Rules[1:]
		before.NextPolicies[name] = p
	}
	old, current := batchChecksums(&before), batchChecksums(m)
	for i, sum := range current {
		if pagedSums[i] != "" {
			proposalPagePairs = append(proposalPagePairs, [2]string{pagedSums[i], guidance[i]})
		}
		referencePairs = append(referencePairs, [2]string{guidance[i], exchange[i]})
		headerPairs = append(headerPairs, [2]string{sum, old[i]})
		exchangePairs = append(exchangePairs, [2]string{exchange[i], boundary[i]})
		boundaryPairs = append(boundaryPairs, [2]string{boundary[i], details[i]})
		detailPairs = append(detailPairs, [2]string{details[i], sum})
	}
	return old
}

func batchChecksums(m *manifest.Snapshot) [3]string {
	for i, c := range m.Capabilities {
		if c.CapabilityID != "ouf.semantic.search.batch" {
			continue
		}
		if c.PublicationState != "ACTIVE" {
			panic("unexpected published batch baseline")
		}
		active := checksum(m)
		m.Capabilities[i].PublicationState = "INACTIVE"
		inactive := checksum(m)
		m.Capabilities = append(m.Capabilities[:i], m.Capabilities[i+1:]...)
		return [3]string{active, inactive, checksum(m)}
	}
	panic("missing published batch")
}

func main() {
	os.Unsetenv(manifest.CodelistV3Setting)
	os.Unsetenv(manifest.CodelistV2Setting)
	os.Unsetenv(manifest.RowModelSetting)
	os.Unsetenv(manifest.CodelistSetting)
	os.Unsetenv(manifest.CSVMissingTermsSetting)
	m, err := manifest.Load()
	if err != nil {
		panic(err)
	}
	if m.Version != "1.23.0-source-api-schema-change-v1" || m.PredecessorVersion != "1.21.0-extraction-unit-batch-v1" {
		panic("unexpected analysis baseline")
	}
	current := headerChecksums(m)
	staged, err := manifest.Load()
	if err != nil {
		panic(err)
	}
	activateSourceAPI(staged, false)
	conversation := headerChecksums(staged)
	active, err := manifest.Load()
	if err != nil {
		panic(err)
	}
	activateSourceAPI(active, true)
	released := headerChecksums(active)
	previousBatch := func(commit string, activation int) [3]string {
		prior := historical(commit, m.Version)
		if activation > 0 {
			activateSourceAPI(prior, activation == 2)
		}
		return batchChecksums(prior)
	}
	if current != previousBatch("7bc39d1bfc1ff104a60dbbcbf5bb795b6ba77ccb", 0) {
		panic("unexpected change outside the CSV header rules")
	}
	const beforeCompactAsset = "085611c93fe0a81dd4a33dcb8a32bb549647fab1"
	dt7BeforeAsset, dt7BeforeAssetConversation, dt7BeforeAssetReleased := previousBatch(beforeCompactAsset, 0), previousBatch(beforeCompactAsset, 1), previousBatch(beforeCompactAsset, 2)
	const beforeTableDraftReview = "cc791bf1e240552abd95d17f2f0f9ebf803d0822"
	dt7, dt7Conversation, dt7Released := previousBatch(beforeTableDraftReview, 0), previousBatch(beforeTableDraftReview, 1), previousBatch(beforeTableDraftReview, 2)
	const beforeCompactTableAssess = "828c8fbfe71506100b7bc580f079cf3d381d0fdf"
	dt7FullAssess, dt7FullAssessConversation, dt7FullAssessReleased := previousBatch(beforeCompactTableAssess, 0), previousBatch(beforeCompactTableAssess, 1), previousBatch(beforeCompactTableAssess, 2)
	const beforeTableDraft = "4478e5b79a835d9e6dc21dc4d0805e0805725029"
	dt2, dt2Conversation, dt2Released := previousBatch(beforeTableDraft, 0), previousBatch(beforeTableDraft, 1), previousBatch(beforeTableDraft, 2)
	const beforeFileBatch = "e916e52917192b1bfb3c96d29cef9444ebdf7998"
	prior, priorConversation, priorReleased := previousBatch(beforeFileBatch, 0), previousBatch(beforeFileBatch, 1), previousBatch(beforeFileBatch, 2)
	const beforeReview = "0a4a6324309b2d98921c22fe5c4391fbfd6431d4"
	fileBatch, fileBatchConversation, fileBatchReleased := previousBatch(beforeReview, 0), previousBatch(beforeReview, 1), previousBatch(beforeReview, 2)
	// The source predecessor differs from the deployed CSV write anchor.
	extractionUnit := batchChecksums(historical("362ad6a86dd9004768fbdf81b323768221d91f9e", m.PredecessorVersion))
	geoPackage := batchChecksums(historical("b67df23ff8d1c242af9f002b1fafc3ccad2d0425", "1.22.0-geopackage-v1"))
	batchMandate := batchChecksums(historical("d3c08695f387e77b70e88f81b9bd017632dba331", "1.20.0-analysis-batch-v1"))
	batchDecide := batchChecksums(historical("85a61d53efcd05780479fa009cae9078d51952c5", "1.20.0-analysis-batch-v1"))
	discovery := batchChecksums(historical("753d99fddaf635234d1752fe2ec89922a1cb6f37", "1.19.1-next-discovery-v1"))
	service := batchChecksums(historical("de648f1300b39f3339413f88f55ad4854b4f4d52", "1.19.0-next-discovery-v1"))
	history := batchChecksums(historical("2a25eb48566d06ae2952e2feb9fc619592fc7570", "1.18.2-history-limit-v1"))
	onboarding := batchChecksums(historical("cefa37c8bff1d489d6186feaac2a8a461fa2f582", "1.18.0-onboarding-next-v1"))
	previous := batchChecksums(historical("4b395686ab1dccb80e37e63d26a8228b472d05ac", "1.17.0-published-batch-v1"))
	legacy := checksum(historical("ea4033ef04579e5bbd59b897133bffa09bc0a803", "1.16.0-analysis-summary-v2"))
	source := fmt.Sprintf(`// Code generated by go generate. DO NOT EDIT.
// Manifest: %s.

package manifest

//go:generate go run generate_analysis_compatibility.go

// AnalysisPredecessor returns the matching checksum of the manifest in service.
func AnalysisPredecessor(current string) string {
	if versions := AnalysisManifests(current); len(versions) > 1 {
		return versions[1]
	}
	return ""
}

// AnalysisManifests lists only approved ancestors for the same batch publication state.
func AnalysisManifests(current string) []string {
	if prior:=beforeProposalPage[current];prior!="" {
		old:=AnalysisManifests(prior)
		out:=[]string{current,old[1],prior}
		for _,ancestor:=range old[2:]{
			if upgraded:=withProposalPage[ancestor];upgraded!=""{out=append(out,upgraded)}
			out=append(out,ancestor)
		}
		return out
	}
	if prior:=beforeReferences[current];prior!="" {
		old:=AnalysisManifests(prior)
		out:=[]string{current,old[1],prior}
		for _,ancestor:=range old[2:]{
			if upgraded:=withReferences[ancestor];upgraded!=""{out=append(out,upgraded)}
			out=append(out,ancestor)
		}
		return out
	}
	if prior:=beforeExchange[current];prior!="" {
		old:=AnalysisManifests(prior)
		out:=[]string{current,old[1],prior}
		for _,ancestor:=range old[2:]{
			if upgraded:=withExchange[ancestor];upgraded!=""{out=append(out,upgraded)}
			out=append(out,ancestor)
		}
		return out
	}
	if prior:=beforeBoundary[current];prior!="" {
		old:=AnalysisManifests(prior)
		out:=[]string{current,old[1],prior}
		for _,ancestor:=range old[2:]{
			if upgraded:=withBoundary[ancestor];upgraded!=""{out=append(out,upgraded)}
			out=append(out,ancestor)
		}
		return out
	}
	if prior:=beforeDetails[current];prior!="" {
  old:=AnalysisManifests(prior)
  out:=[]string{current,old[1],prior}
  for _,ancestor:=range old[2:]{
   if upgraded:=withDetails[ancestor];upgraded!=""{out=append(out,upgraded)}
   out=append(out,ancestor)
  }
  return out
 }
 if prior := beforeHeader[current]; prior != "" {
		// Keep the deployed write fence in slot one. Only the exact prior
		// variant and the matching upgrades of its ancestors are readable.
		old := AnalysisManifests(prior)
		out := []string{current, old[1], prior}
		for _, ancestor := range old[2:] {
			if upgraded := withHeader[ancestor]; upgraded != "" {
				out = append(out, upgraded)
			}
			out = append(out, ancestor)
		}
		return out
	}
	switch current {
`, m.Version)
	add := func(sum string, ancestors []string) {
		source += fmt.Sprintf("\tcase %q:\n\t\treturn []string{current", sum)
		for _, ancestor := range ancestors {
			source += fmt.Sprintf(", %q", ancestor)
		}
		source += "}\n"
	}
	// Preserve the previously shipped v2 readers as ancestors, in each
	// publication state. They must never claim a dynamic CSV batch.
	oldCSV := [3][3]string{
		{"77b870ae2c4ed3974d2bc394f04ce0b0305898bce67c1c23ae5094e4d7945488", "1ec4ed5aab32d7c6cc9a1560b9556871fd213c3973c4c23e3897e81ef85d9fa5", "b5b61a69c345c2ce79187314106082d438ac4a495068a348d28ff2000285c4ef"},
		{"a179395faf2c3936177338860d6e18cc9a76c19e8294d6176eeb593a5636dcad", "579603bbc6cfb399097e25912d1c6149068d735e7367bea6e5311e60bcd9d686", "62fdaaca9016f0924cd9510aafc799a299565d19af80f4a24b56492d3b9a92c1"},
		{"ce6aabd1ff4841e4fac4d4e475fa51298ae4755de7460ddf7fad22671e80902a", "7480aac31332c183715dd727b5032786ae2b44ee4b138580a839eb57e7a0fafa", "3dcd60483ed747eb95ec2bca1ee57d995669eac053559aa54aa4b16b93215bb9"},
	}
	// Last CSV manifests whose chat schema required a dataset IRI.
	beforeDataset := [3][3]string{
		{"bf1ffd05143f1b12cfc0c3a4eb502a01aaed2f7571ab0786eacb63e6f481d132", "68f3ae9135726a2ce28b153790683289980956e14cba4126a53de3e075d63b9e", "bd9002b474e55faaa5f13d54cae1c733e75a5436ad4d7f985768463ea2f3762c"},
		{"3465267852c48b1727de335802c9891dc62ebd7b04e0d8bb9d4f86eb0a9d1793", "a0a911462bc7d131973142fecbd336ff9d7d89802a6360ee07de39b4e28231a8", "528d36f8a719085efe3bc908e6588891a5b280d906b82dfa647d7eb7ef3c6521"},
		{"51620ffef1fabf698e456600d2e9f9ad23a77d8f92efa7c5069d2d386dcffc3f", "4cac121933cab41ac1e148eac24ff3ace0794bce834aa23e7b41a9c8c8f94e61", "dcfbe69d9ff7e6db4fc78f2210e14221fe2b411a17a42beda8ca2c220e553f76"},
	}
	// Local-key readers before the compact confirmation command.
	beforeLocalConfirmation := [3][3]string{
		{"463462e6a07749931780ea4f762d03930ada8219754bbafd07702989858fb3b6", "13718ef98e1ebd188a765368eb8eca7caa1be75786ccc9f95990b2da3a50989e", "b32119ef5459c37c48479c12f1d505590b5877d11e016d8572b5627ece6f15b1"},
		{"fdcf46c40fe4e7270bdc04262da4eb1f72c5b34cb92533fe53ea7e33556a6f72", "f919cfc2735b7f9d6a4dea87af52755e39a5c323f65e3ea4aeaec5331bf4a7db", "5ca3001cb612be80a9b8ad62e550a6daa0c43510440a687f363c2ab2a6e8ce39"},
		{"e2ce87791281d363f64d5639d9da7208aa6ead0556b4d5dff0c1b1e672ce59a0", "80107ac00fc014251aaccab614c5140e0bac0a16afe3c480e6ef98e8d38aae65", "9975ed6547be652f20849da4e1ee14e724352a35751818778a79874a24f5d70c"},
	}
	// CSV readers before the practice proposal list (voce 110, 115).
	beforePracticeProposals := [3][3]string{
		{"381dcf2d61cd4bc41e8cbf92478b6784731d56fe128636a9197e199d791eb8c7", "73b380cce610a50d1dce48dd05d1d1ee0c0129fd8cb05782ca2cdeb55bbc2656", "ef0e79cef080a4edd3beaa11edb903ad492f9ed430bf343e35ee6cb77d17fca8"},
		{"22c073a65ede1b96c88959cf2ccd6738de60e0daef4cb208ae0d8b9dcfcea62f", "996aa82efb0d6e27d6baecec021cd7b8b9e69d32be0ceef578464a1ff28129f4", "cb6caff7abc9c373f23bfceceae414c6140cc168b9174805a63944010c63e572"},
		{"c756e198248c659dbce3a2043c21587e5366c79ff9960a90e9fcc6d57ae42d3a", "640dc9ab716faed321a76cac7516f886fc6a04de730d6e779c10980e395c6383", "107dcf6cac670dc6f94e33444f9fc8a7019187ee325b25b67fac0d5e58459a6b"},
	}
	beforePracticeProposalsLocal := [3][3]string{
		{"abe588ff1607cfda8fdb5d81963466a7959aa119037fdfd94f788afe2d40c568", "95c84d60daa79c5c03b8a30f0080b48825a1c51f35032b63d3156723b7a2204a", "0dca9983f6f1242a047fb37a06baa6afd70e018983dca2c976b66ee39e139dc9"},
		{"21accb85e4fe1149ba93dbab57e5d380fb8995e1c888557d9bb2d14944c8f475", "ebba22879171cfe2694c5db013173d59a29681d4b3a21a07a5f43ff76c8308ca", "b338718abc0cfe0db47488d6427734f95df62254688b4ec674e9eda2354471ec"},
		{"282c51f84ee937575b65c951cb71b93c8cb593defdd334c3a7c6d564f1474a97", "4db1a2b601e7b1d05d4b019bbd5a53b97678833cc63035a4c388b0e5752fe0de", "38b01402583b4181c61b95c8be73dc74f9237aa02534564bd82a9d1a2a5a3d36"},
	}
	// The previous missing-terms snapshots only lacked the REOPEN variant.
	beforeReopen := [6][3]string{
		{"dc981bac90f53ea18201314630aeaa6b804040f5d77c65099281837bdeb78762", "04ed813d1ab9df84828264579334fa8a532dd5fb433188dba3ad34109e24bb6a", "1b590c8ae3cd105f4dcc920a0bf30d7e7d97243af3e0fcba9707c788287879c7"},
		{"567c815f53e8520aad6f42a5afb5aea6055c8c4d1efa120aa437bf661a7f4b8d", "1b0261755c34ec6eeba2987a8bf5fcc8b785347edc231a8e47eeac4efa7543e2", "962f870d7e0abe957a4fca04ea8a0b323d2fb036539ab3827991feb5c2f13116"},
		{"6a31d5e700561cde92c4e2e929962e3de120ee0363143807447a66627a41b1c6", "ffa4e7221828c6982b76fc446d45ec1946bb820296d1c8a8f9b59cb41b0fd546", "dcdc7a48c3ea81bf75d9f328ca9d0d3768c734cda8436cd0454452ae05199a1c"},
		{"810d47bba81420d6dbe0661d19399912dec166db2313ed06a4e597a4a4abc098", "d64f518463fe3a1f749343dc0fca6a6612d0896ebf3fb734d97d19ee73a058eb", "42ce36991c3ea4a1650f1903de7ddf762632b656cac5a327887d5b57f76c7392"},
		{"d370e7d1f7fe52df00f691a2418f3d95f6a3e28a2afc634d4a408832a15468f1", "0ee28c0165bae0d73d09cf6da346aa27697ff10176eb990a83351d03837fda16", "116ac0f2b55367c1da1f58d5d3b2c728c6e485c01a87105fd6d8550993d27335"},
		{"58e334950681c9edb4065afd1a7865c1220c746353d2994cdbc78e6f4e73080f", "0935bf05f27489e78d4c9cce353a30c8ae45ef4a33624fd5f011d5296f70fe13", "a76648661328fbfbb5e3d0f7ed1185c45f8a907abc96f3a801c81ca39051e8ef"},
	}
	// Codelist + missing terms at 833236d, before D-179 REOPEN.
	// Same activation, local key and batch order as beforeReopen.
	codelistBeforeReopen := [6][3]string{
		{"86fa028f11fc69434487ed0ac0dfe8d7505bd1f341b475af656d430c93580be6", "1676d6cd2e9bb67623387f65acd7d665a8cb0670883d8e46f96bbb4755ea531c", "97cc9507262edde508ee860272a823a15ccd5bf45ff60aa92ff279e689f8fc6b"},
		{"59ced1af7b76da44e6c821ee4137c5cb4a8d8f68943e0c9efa02fdfaa913dda1", "2142e53bfc8c0367e12042a7463e91d7e7e1f4c19f22e2939a8b8b42a0e615a7", "3cf7798481df10fdb28d32950e398b69fe58735638f98132e1b188be2e05b10d"},
		{"0bc735a18acfcca21a43885422cff0e84be207e7759ae9329be712ec311a3c89", "2780872594fc25ca3d56b1d6a8920481d438c56fa0beff0f3b61ca11a3971889", "b06c11bd3548ae1b093a0d213457398c5a0a103e357d73d18fea2208a4757071"},
		{"26b720a152459be469cff6a7c2338b232562c947928a5fd94fe72805e428cbc0", "2bd79048d1840c48533978b5401a9e7a756ce0fed8f459f13d144493583fbeb4", "4a3af70947a46b694b838f8aedb8eefecf40f3529bdf011cf0fd8860c771f937"},
		{"e2e6b8d1bc1617037bd9c7c9c61d163ec5ba57a7903ca6541865ed6208641803", "99f535852c2ea2ccca6f9a12a6e961fdcdf225d90f679d038be976da95bf798f", "cd5af1296e6fa1d93dde77720a3358eebdd15d80b843b1195836837bc349cb6c"},
		{"fd1932893ea73dedfe351205201bf8fee202ae0ba83ff20813be091d84b6c45b", "68251accec229f9ba40c42a2c4b72add7d40544ee2ff0eb472e6b91eabed29bf", "980760bc98e95a42b7b472ef3450a81f941f744b8a9dc5da333ff690ccaea673"},
	}
	// Snapshots at 368caed, in activation/local-key/missing-terms order.
	beforeMeaning := [][3]string{
		{"0be58047812bd36528314d0adea0f4d1d5884ac62b052a867b30684807f95499", "0d9f58d5a71d4c05bc6fcbb79fcbe401c7157f9eb4a3487f21a5f5b659d7751d", "f120e0f3b132b2b6b148b8c17eea64eb309cbb6a762747e54878d4d21270112b"},
		{"4f7ab4c5170c28c1e2b5d53def999a7717bf24a9c8601d2c737e9ce05a6af3ea", "70b879210e01a39b5d502ba916f73264af4f661d064b9d6eead0e8c2c96c2b0d", "0ac8063932fc0b70a3ac0361269d2255f28c94dcee8e599003c6af8140a5fc4b"},
		{"ba47bc5fe90bfcb067998fe9d52ca28d0a70b492c236130764b80de767bc72dc", "0271875d128bbd10879abd1db1b6c63b7c430a43d1e25ab10775003dcb631bb6", "7338f2e481d56f6f6677a2fbf5a2fd94829aba26744b80fb27c172ae222ff574"},
		{"0ea36a7adaeecf965740e84a3af2f0f7af4de57477fd6cea05e6e2c2c79fe3eb", "2066080418c09eea8355732c74151d55af04316d6a368de2808b252366b4225f", "81a1278f2d2a8640ee66f92a5d3524cdfad918804440c016abe6296a3e7ca65c"},
		{"53fcd4ff68d92c3bfee1220794ec6197e899872d0c397607028b0890f1c469ec", "224fe8574d5f393880ffa129aae387164b669ab7f96a9b8c4d514e0c21ce45a2", "df60c652fcf94c6199c68b031b431f58c56c7bfcbb96aa0aaf9292ca0d479482"},
		{"05efbc4878e717bffaa9b6679f0aa513406c26d5a8a22b4b0e72e33ece03ff39", "5eeded358fda220f8387a3c204a99bbbdced6cb2b58d6b315e7ca70f6d89f8fb", "246d445a5eaa46a2cdcb5a844dc746f92653998e5f78baa31d3ea3baa0827565"},
		{"5d55d7fe081c7b1600e09964389a9801ccd32f2a4c2484df28510ca4123f07d5", "68dd56045991dfa34879de6d39990a60642fab1efecfc12eb626eb13c7d36d7a", "e7d1f3e359bc09829ec46bd0c2d7570e705055bf207648f888abed1981c552d1"},
		{"bb0c4f9b308becb54095b902f26d420ec2e2f86212402457028d47824a80e9ff", "7273041a14de8527e6609d59196e9fc1f6518ced987ca1b56dcf5adcab3e25e3", "ac37adaf4a638fc24e9046864a34c2437fb5f54e9cbad48fab8f8531adde9760"},
		{"64c236d212986b66fa9ca90bb8b0cf59f12aafcbca87ded11e3b3305fb47e3da", "8be44c53f9847ddeb315b7a0b5d2a78cdc168a78e5ffe8eb70a3cc09e1eb5eba", "75473430c0dfb5260db2678532f6c715023f3bf551822b654608cf7c3e08e7f9"},
		{"a68c833addf480dc9b461c02c8fb2ebf5e0d65a2dba3597b6f75d97e13cd7973", "cfb41b903cfd67106c5f36fb872256a118c72b79678f7b9890d2f0e62a5cd8e6", "0d09337f25c3ea170b7e9784f47cd987975e0cb8c29f7c3c1b93a566607f74b4"},
		{"62d2072b6e1d23c72f1866e915e12a4d2adca6a0025f326a340f060b096dbb85", "2beef05cfb8a2c338c21ab5bc5600da46b1b05e3a6a5944671153b67709652c0", "addb57dde8c70ac238c46543a1f7a74e1c166b17b9029b377e2e7a9ff37d06df"},
		{"f244fe21103137e483d8a5bab9364a9cf4a2abfbfbfc5d4dda399b36a0bd9a9b", "0a700aafdd880c43870260b0a6d4e84de503d08e1c85f3d34c5075580a730f2e", "8a4ceb45cc3f0c1973759c924108b62b06d43bebb7887d0129d2e28d36fdfeab"},
	}
	os.Unsetenv(manifest.CSVMissingTermsSetting)
	// Include the opt-in manifest without changing the CSV write anchor.
	os.Setenv(manifest.RowModelSetting, "true")
	for activation, base := range [][3]string{current, conversation, released} {
		for _, variant := range []struct{ v2, local string }{{"false", "false"}, {"true", "false"}, {"true", "true"}} {
			v2 := variant.v2
			os.Setenv(manifest.CSVLocalKeySetting, variant.local)
			os.Setenv(manifest.RowModelV2Setting, v2)
			candidate, err := manifest.Load()
			if err != nil {
				panic(err)
			}
			if activation > 0 {
				activateSourceAPI(candidate, activation == 2)
			}
			sums := headerChecksums(candidate)
			if v2 == "true" {
				predecessors := [][3]string{oldCSV[activation], beforeDataset[activation], beforePracticeProposals[activation]}
				if variant.local == "true" {
					predecessors = [][3]string{beforeLocalConfirmation[activation], beforePracticeProposalsLocal[activation]}
				}
				offset := activation * 4
				if variant.local == "true" {
					offset += 2
				}
				predecessors = append(predecessors, beforeMeaning[offset])
				for _, prior := range predecessors {
					for i, sum := range prior {
						source += fmt.Sprintf("\tcase %q:\n\t\tprevious:=AnalysisManifests(%q)\n\t\treturn append([]string{current,previous[1],previous[0]},previous[2:]...)\n", sum, base[i])
					}
					base = prior
				}
			}
			for i, sum := range sums {
				source += fmt.Sprintf("\tcase %q:\n\t\tprevious:=AnalysisManifests(%q)\n\t\treturn append([]string{current,previous[1],previous[0]},previous[2:]...)\n", sum, base[i])
			}
			if v2 == "true" {
				// The missing-terms variant has its own predecessor and write anchor.
				os.Setenv(manifest.CSVMissingTermsSetting, "true")
				live, err := manifest.Load()
				os.Unsetenv(manifest.CSVMissingTermsSetting)
				if err != nil {
					panic(err)
				}
				if activation > 0 {
					activateSourceAPI(live, activation == 2)
				}
				offset := activation*4 + 1
				if variant.local == "true" {
					offset += 2
				}
				for i, sum := range headerChecksums(live) {
					prior := beforeMeaning[offset][i]
					previous := beforeReopen[offset/2][i]
					source += fmt.Sprintf("\tcase %q:\n\t\treturn []string{current,%q}\n", previous, prior)
					source += fmt.Sprintf("\tcase %q:\n\t\treturn []string{current,%q,%q}\n", sum, prior, previous)
				}
				// Codelist and missing-term variants read the corresponding unextended
				// profile, never a sibling with a different local-key agreement.
				for _, flags := range [][2]string{{"true", "false"}, {"true", "true"}} {
					os.Setenv(manifest.CodelistSetting, flags[0])
					os.Setenv(manifest.CSVMissingTermsSetting, flags[1])
					extended, err := manifest.Load()
					if err != nil {
						panic(err)
					}
					if activation > 0 {
						activateSourceAPI(extended, activation == 2)
					}
					os.Setenv(manifest.CodelistV2Setting, "true")
					automatic, err := manifest.Load()
					os.Unsetenv(manifest.CodelistV2Setting)
					if err != nil {
						panic(err)
					}
					if activation > 0 {
						activateSourceAPI(automatic, activation == 2)
					}
					vocabulary := headerChecksums(automatic)
					for i, sum := range headerChecksums(extended) {
						source += fmt.Sprintf("\tcase %q:\n\t\tprevious:=AnalysisManifests(%q)\n\t\treturn append([]string{current,previous[1],previous[0]},previous[2:]...)\n", vocabulary[i], sum)
						parent := sums[i]
						if flags[1] == "true" {
							parent = codelistBeforeReopen[offset/2][i]
							source += fmt.Sprintf("\tcase %q:\n\t\tprevious:=AnalysisManifests(%q)\n\t\treturn append([]string{current,previous[1],previous[0]},previous[2:]...)\n", parent, sums[i])
						}
						source += fmt.Sprintf("\tcase %q:\n\t\tprevious:=AnalysisManifests(%q)\n\t\treturn append([]string{current,previous[1],previous[0]},previous[2:]...)\n", sum, parent)
					}
				}
				os.Unsetenv(manifest.CodelistSetting)
				os.Unsetenv(manifest.CSVMissingTermsSetting)
			}
			base = sums
		}
	}
	for i, geo := range geoPackage {
		older := []string{service[i], batchMandate[i], batchDecide[i], discovery[i], history[i], onboarding[i], previous[i], legacy}
		add(current[i], append([]string{extractionUnit[i], dt7BeforeAsset[i], dt7FullAssess[i], dt7[i], dt2[i], fileBatch[i], prior[i], geo}, older...))
		add(conversation[i], append([]string{extractionUnit[i], dt7BeforeAssetConversation[i], dt7FullAssessConversation[i], dt7Conversation[i], dt2Conversation[i], fileBatchConversation[i], priorConversation[i], geo}, older...))
		add(released[i], append([]string{extractionUnit[i], dt7BeforeAssetReleased[i], dt7FullAssessReleased[i], dt7Released[i], dt2Released[i], fileBatchReleased[i], priorReleased[i], geo, conversation[i], dt7BeforeAssetConversation[i], dt7FullAssessConversation[i], dt7Conversation[i], dt2Conversation[i], fileBatchConversation[i], priorConversation[i]}, older...))
		add(dt7BeforeAsset[i], append([]string{extractionUnit[i], dt7FullAssess[i], dt7[i], dt2[i], fileBatch[i], prior[i], geo}, older...))
		add(dt7BeforeAssetConversation[i], append([]string{extractionUnit[i], dt7FullAssessConversation[i], dt7Conversation[i], dt2Conversation[i], fileBatchConversation[i], priorConversation[i], geo}, older...))
		add(dt7BeforeAssetReleased[i], append([]string{extractionUnit[i], dt7FullAssessReleased[i], dt7Released[i], dt2Released[i], fileBatchReleased[i], priorReleased[i], geo, dt7BeforeAssetConversation[i], dt7FullAssessConversation[i], dt7Conversation[i], dt2Conversation[i], fileBatchConversation[i], priorConversation[i]}, older...))
		add(dt2[i], append([]string{extractionUnit[i], fileBatch[i], prior[i], geo}, older...))
		add(dt2Conversation[i], append([]string{extractionUnit[i], fileBatchConversation[i], priorConversation[i], geo}, older...))
		add(dt2Released[i], append([]string{extractionUnit[i], fileBatchReleased[i], priorReleased[i], geo, dt2Conversation[i], fileBatchConversation[i], priorConversation[i]}, older...))
		add(fileBatch[i], append([]string{extractionUnit[i], prior[i], geo}, older...))
		add(fileBatchConversation[i], append([]string{extractionUnit[i], priorConversation[i], geo}, older...))
		add(fileBatchReleased[i], append([]string{extractionUnit[i], priorReleased[i], geo, fileBatchConversation[i], priorConversation[i]}, older...))
		add(prior[i], append([]string{extractionUnit[i], geo}, older...))
		add(priorConversation[i], append([]string{extractionUnit[i], geo}, older...))
		add(priorReleased[i], append([]string{extractionUnit[i], geo, priorConversation[i]}, older...))
		add(geo, append([]string{service[i], extractionUnit[i]}, older[1:]...))
		add(extractionUnit[i], older)
	}
	source += "\t}\n\treturn []string{current}\n}\n"
	source += `
// AnalysisCSVWriteManifest preserves the CSV storage fence of the deployed release.
func AnalysisCSVWriteManifest(current string) string {
	switch AnalysisPredecessor(current) {
`
	for i, sum := range extractionUnit {
		source += fmt.Sprintf("\tcase %q:\n\t\treturn %q\n", sum, service[i])
	}
	source += "\t}\n\treturn AnalysisPredecessor(current)\n}\n"
	source += "\nvar beforeProposalPage = map[string]string{\n"
	for _, pair := range proposalPagePairs {
		source += fmt.Sprintf("%q: %q,\n", pair[0], pair[1])
	}
	source += `}
var withProposalPage = func() map[string]string {
 upgrades:=make(map[string]string,len(beforeProposalPage))
 for current,previous:=range beforeProposalPage { upgrades[previous]=current }
 return upgrades
}()
`
	source += "\nvar beforeReferences = map[string]string{\n"
	for _, pair := range referencePairs {
		source += fmt.Sprintf("%q: %q,\n", pair[0], pair[1])
	}
	source += `}
var withReferences = func() map[string]string {
 upgrades:=make(map[string]string,len(beforeReferences))
 for current,previous:=range beforeReferences { upgrades[previous]=current }
 return upgrades
}()
`
	source += "\nvar beforeExchange = map[string]string{\n"
	for _, pair := range exchangePairs {
		source += fmt.Sprintf("%q: %q,\n", pair[0], pair[1])
	}
	source += `}
var withExchange = func() map[string]string {
 upgrades:=make(map[string]string,len(beforeExchange))
 for current,previous:=range beforeExchange { upgrades[previous]=current }
 return upgrades
}()
`
	source += "\nvar beforeBoundary = map[string]string{\n"
	for _, pair := range boundaryPairs {
		source += fmt.Sprintf("%q: %q,\n", pair[0], pair[1])
	}
	source += `}
var withBoundary = func() map[string]string {
 upgrades:=make(map[string]string,len(beforeBoundary))
 for current,previous:=range beforeBoundary { upgrades[previous]=current }
 return upgrades
}()
`
	source += "\nvar beforeDetails = map[string]string{\n"
	for _, pair := range detailPairs {
		source += fmt.Sprintf("%q: %q,\n", pair[0], pair[1])
	}
	source += `}
var withDetails = func() map[string]string {
 upgrades:=make(map[string]string,len(beforeDetails))
 for current,previous:=range beforeDetails { upgrades[previous]=current }
 return upgrades
}()
`
	source += "\nvar beforeHeader = map[string]string{\n"
	for _, pair := range headerPairs {
		source += fmt.Sprintf("%q: %q,\n", pair[0], pair[1])
	}
	source += `}
var withHeader = func() map[string]string {
	upgrades := make(map[string]string, len(beforeHeader))
	for current, previous := range beforeHeader {
		upgrades[previous] = current
	}
	return upgrades
}()
`
	sourceBytes, err := format.Source([]byte(source))
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile("analysis_compatibility.go", sourceBytes, 0644); err != nil {
		panic(err)
	}
}

func activateSourceAPI(m *manifest.Snapshot, withSchemaNotices bool) {
	for i, cap := range m.Capabilities {
		if cap.NextPolicy == "sourceAPI" && (withSchemaNotices || cap.CapabilityID != "ouf.onboarding.schema-notices.read") {
			m.Capabilities[i].PublicationState = "ACTIVE"
		}
	}
}
