package orchestration

// Each group lists its handling and a regression or static check. PostgreSQL
// integration tests require the isolated coordinator database. Entries identify
// the consumer and the exact multiset of signals audited there. This includes
// passive record projections and unrelated homonyms so they cannot silently
// acquire an extra owner read. Do not refresh from the source under test.
var reviewedConsumers = map[string]string{
	// Tenant recovery guidance only. TestTenantRecoveryGuidance and TestLostReplyMaintenance.
	"postgres.Store.SystemStatus":       "Reason",
	"operational.Aggregator.selfStatus": "Reason",
	// Dependency probes persist the outage clock independently of tool attempts.
	"postgres.Store.ReadProbe": `Due not_before`,
	"postgres.Store.SaveProbe": `Due not_before`,
	"probe.State.valid":        `Due*2`,
	"probe.Journal.claim":      `Due*2`,
	"probe.Outage.Poll":        `Due*2`,
	// D-155 / D-174. Escalation changes the due time only. See TestOutage48Hours,
	// TestWorkerOutage48Hours and TestTargetIncident48HoursTenantHeadAndRecovery.
	"analysis.BatchWorker.providerWait": `DecideAttempt Decision`,
	"postgres.retryIncidents":           `control_due due_at*3 semantic_due`,
	"postgres.Store.ApplyOwnerEvidence": `NotBefore`,
	// Public CSV checkpoints and selectors do not dispatch. TestCSVContinuationCheckpoints.
	"analysis.CSVRevision.Closed":              "CSVRevision",
	"analysis.CSVRevision.waitingRows":         "CSVRevision",
	"analysis.CSVRevision.anomaliesResolved":   "CSVRevision*2",
	"analysis.CSVRevision.termsWaitChanged":    "CSVRevision*2",
	"analysis.CSVRevision.practiceOutcomes":    "CSVRevision",
	"analysis.CSVRevision.continuation":        "CSVRevision",
	"analysis.CSVRevision.quarantine":          "CSVRevision",
	"analysis.CSVRevision.refusalContinuation": "CSVRevision",
	"analysis.CSVRevision.reconcileQuery":      "BatchStart CSVRevision",
	// The existing signer applies owner clocks and the original cutoff.
	// TestCSVContinuationRestart checks the same read across sessions.
	"nextstep.WaitRef.CSVWaiting": `NotBefore WaitRef`,
	"nextstep.Engine.csvHuman":    `"notBefore" "transportNotBefore" Decision Issue`,
	"analysis.fileReviewBinding":  `BatchStart`,
	// Availability checks only (internal/probe): they never repeat a business call.
	"httpclient.csvTokenWait.RetryAfter": "csvTokenWait",
	"main.barrier":                       `"Retry-After"`,
	"probe.DelayCapped":                  `RetryAfter*2`,
	"probe.Failed":                       `"Retry-After"*2`,
	// CSV version. The opening persists the read lease and the bounded delay
	// before returning to plan. TestCSVVersionGatewayRestart and TestCSVVersionWait.
	"postgres.Store.SaveCSVSelection": "BatchStart",
	"analysis.CSVSelection.offer":     "Due",
	"analysis.CSVSelection.pause":     `Due`,
	// The page shares the read lease and the budget. The receipt only
	// advances this selection. TestB3DestinationResume and Stale.
	"analysis.CSVSelection.preparePage": "Due",
	"analysis.CSVSelection.stalePage":   "Due",
	"analysis.CSVSelection.receivePage": "Due Observation Result",
	"analysis.versionRefusal":           "Observation Result",
	// A replay without a practice is the CURRENT receipt. TestCSVVersionCurrentAfterCrash.
	"analysis.currentCSV":                      "Result",
	"analysis.Coordinator.checkpointSelection": "BatchStart openingFailure",
	"analysis.BatchStart.openingReader":        "BatchStart",
	"analysis.BatchStart.validOpening":         "BatchStart",
	// A closed opening tells its recorded answer first. The create runs only as
	// a ledger lookup, which cannot dispatch. TestCSVVersionOutcomeBeforeExpiry.
	"analysis.Coordinator.recordedOutcome": "BatchStart csvCall openingFailure",
	"analysis.openingOutcome":              "Result",
	// An ended opening gives way to a new command of the person. Local reads
	// only, no owner call. TestCSVVersionAnswerAfterMandate and RestartAfterOutage.
	"analysis.BatchStart.StartID":           "BatchStart",
	"analysis.BatchStart.openingOver":       "BatchStart",
	"analysis.Coordinator.latestOpening":    "BatchStart*2 ReadBatchStart",
	"postgres.Store.validBatchStorageID":    "ReadBatchStart",
	"analysis.Coordinator.reopening":        "BatchStart*2",
	"analysis.Coordinator.versionedOpening": `Action*2 BatchStart CSVOpeningWait DecideAttempt DecisionFromError Due*5 Observation*2 SavedDue Slow VerifyTableMandate*2 csvCall openCSV openingFailure*3`,
	"orchestration.CSVVersionResponse":      "RetryAfter",
	// D-155. SettleEpoch is the only decision on a changed policy version. Its
	// loop is bounded and reads the policy, never an owner; policyMoving is the
	// shared wait for a version that changes halfway. The others project saved
	// state. epoch_test.go, csv_epoch_test.go, analysis_epoch_test.go.
	"analysis.Coordinator.SettleEpoch":    `BatchStart*2`,
	"analysis.Coordinator.settleRight":    `Action DecisionFromError`,
	"analysis.Coordinator.epochRights":    `BatchStart`,
	"analysis.Coordinator.steadyEpoch":    `BatchStart`,
	"analysis.Coordinator.openBatch":      `BatchStart*5 ReadBatchStart`,
	"analysis.policyMoving":               `attemptFailure`,
	"analysis.policyMovingDecision":       `Decision OwnerObservation ownerDecision`,
	"analysis.BatchStart.OpeningEpoch":    `BatchStart`,
	"analysis.BatchStart.Started":         `BatchStart`,
	"analysis.BatchStart.epochClosed":     `BatchStart`,
	"analysis.EpochStage.onlyWatched":     `CSVRevision`,
	"analysis.TableRowClass.ReopenRights": `BatchStart`,
	"analysis.CSVTerms.ReopenRights":      `Due`,
	"analysis.CSVRevision.ReopenRights":   `CSVRevision*2`,
	"analysis.BatchWorker.settledEpoch":   `BatchWork ReadBatchStart`,
	"analysis.BatchWorker.delayWork":      `Action BatchWork BatchWorkResult Decision*3 Result delay delayEffect`,
	"postgres.Store.MoveBatchEpoch":       `BatchStart*2 readBatchStart*2`,
	"postgres.Store.OpenTableAnalysis":    `BatchMandate`,
	"postgres.reopenRights":               `BatchStart csvHead due_at*2`,
	// startFailure only maps the typed fault to the shared wait or refusal.
	"kernel.workflowServer.startFailure": `Action DecisionFromError batchReadFailure tableMCPError`,
	"kernel.resumedPlan":                 `BatchStart`,
	// D-155. A refusal without a reason and a store fault are waits. settle only
	// reads the receipt and the practice; passing and storeWait map the typed
	// fault to the shared wait. csv_settle_test.go and store_fault_test.go.
	"analysis.CSVOpensTerms": `CSVRevision*2`,
	// Terminal quarantine stores only the checked reasons page. See TestAllRowsQuarantinedStopsProposal.
	"analysis.CSVRevision.rememberReasons": `CSVRevision`,
	"analysis.CSVRevision.OwnerStopped":    `CSVRevision`,
	"analysis.CSVRevision.observeHold":     `CSVRevision`,
	"analysis.CSVRevision.proofRecheckKey": `CSVRevision`,
	"analysis.CSVRevision.RecheckProofs":   `CSVRevision DecideAttempt Due*2 TableDraft`,
	"analysis.CSVRevision.StaleProof":      `CSVRevision`,
	"analysis.CSVTerms.StaleAgain":         `Due`,
	"analysis.CSVTerms.assessmentOf":       `TableDraft`,
	"analysis.CSVTerms.installFits":        `TableDraft`,
	"analysis.CSVTerms.renewFit":           `AssessTableTarget TableDraft`,
	"analysis.CSVTerms.renewFits":          `TableDraft`,
	"analysis.serviceFault":                `Action Code Decision`,
	// Due is the moment of the stop: a failed check of our own opens again after a fixed pause. column_retry_test.go.
	"analysis.CSVMeaningRetry.reopen":    `BatchStart Due`,
	"analysis.CSVRevision.sameAgain":     `CSVRevision`,
	"analysis.CSVRevision.asksToRepeat":  `CSVRevision`,
	"analysis.CSVRevision.returnBinding": `CSVRevision`,
	// Saved keys and groups only. TestGroupKeyAnswers.
	"analysis.CSVRevision.KeyChoice":    `CSVRevision`,
	"analysis.CSVRevision.keyChosen":    `CSVRevision`,
	"analysis.CSVRevision.newQuestions": `CSVRevision`,
	"analysis.CSVRevision.otherKeys":    `CSVRevision`,
	"nextstep.Engine.csvIdenticalRows":  `CSVRevision`,
	// A review that ended before the person wrote anything. csv_withdrawn_test.go.
	"analysis.CSVRevision.endedUntold":       `CSVRevision`,
	"analysis.CSVRevision.identicalQuestion": `CSVRevision`,
	"analysis.CSVRevision.keyAnswerForPage":  `CSVRevision`,
	"analysis.CSVRevision.returnProgress":    `CSVRevision*2 Due*4`,
	"analysis.Coordinator.repeatCSV":         `Action CSVRevision*10 Due*3 Observed SaveCSV TableDraft VerifyTableMandate checkDeadline mandateDecision`,
	"analysis.CSVSummary.readFailure":        `Due mandateDecision`,
	// The signed summary read uses the common finite budget independently of UDP.
	"nextstep.Engine.CSVLinkWait":      `"notBefore"`,
	"nextstep.csvWaitMessage":          `CSVRevision`,
	"nextstep.Engine.csvUnexplained":   `CSVRevision`,
	"nextstep.Engine.csvAnswer":        `CSVRevision`,
	"analysis.CSVRevision.unexplained": `Action*3 BatchStart CSVRevision Decision Diagnosis*5 Observation`,
	"analysis.CSVRevision.reopens":     `CSVRevision`,
	"analysis.CSVRevision.reopened":    `CSVRevision*2 Due`,
	"analysis.CSVRevision.Waiting":     `CSVRevision Due`,
	"analysis.CSVRevision.observeWait": `CSVRevision`,
	"analysis.Coordinator.settle":      `BatchStart CSVRevision*2 DecideAttempt Decision Due*2 Observation*3 OwnerObservation csvAuthority csvCall csvPin`,
	"analysis.passing":                 `Decision DecisionFromError Observation Result`,
	"analysis.diagnosis":               `Action CSVKeyPropertyError Code DecisionFromError`,
	"nextstep.csvRefusal":              `CSVRevision`,
	"orchestration.storeWait":          `Decision*2 Due OwnerObservation SavedDue`,
	// TestMeaningRefreshReview covers automatic catalog changes without new reads.
	"analysis.CSVRevision.MeaningRefreshing": `CSVRevision`,
	// TestHumanRevisionPreparesWhenTheOwnerAsks: who opens the next card, without new reads.
	"analysis.CSVRevision.AwaitsPage": `CSVRevision`,
	// D-188. Column offers and the person's revision are validated in
	// memory. csvPracticeRead is the former single owner read with a wider
	// result limit, and csvRequest is the former body of csvAttempt.
	// TestCSVMeaning*, TestCSVPostgresMeaningReviewRestart.
	"analysis.CSVRevision.attestedState":    `CSVRevision`,
	"analysis.CSVRevision.humanRevision":    `CSVRevision`,
	"analysis.CSVRevision.validOffers":      `CSVRevision`,
	"analysis.CSVRevision.vocabularyMisses": `CSVRevision`,
	"analysis.CSVRevision.matchReview":      `CSVRevision`,
	"analysis.CSVRevision.adoptMeaning":     `CSVRevision`,
	"analysis.CSVRevision.meaningAdvance":   `CSVRevision*2`,
	"analysis.TableDraft.meaningChoices":    `TableDraft`,
	"analysis.TableDraft.compileMeaning":    `TableDraft`,
	"analysis.TableDraft.prepareMeanings":   `CSVKeyPropertyError CSVRevision TableDraft`,
	"analysis.meaningPlan.selectPieces":     `CSVKeyPropertyError*2`,
	// One more search of a key without proposals. The command only saves the
	// draft with that search open, under its revision, and calls no owner. Due is
	// the moment of the command. Dispatch, waits and resume stay in
	// advanceColumns, already audited; CSVStep only recognizes the missing key.
	// TestKeySearchWaitsAndResumes and TestKeySearchIsNeverRepeated.
	"analysis.TableDraft.openKeySearch": `CSVRevision Due TableDraft`,
	"analysis.Coordinator.searchKey":    `CSVRevision TableDraft`,
	// The plan that asked for the search is taken from the draft once, under its
	// revision, and goes to the ordinary command. No owner call: the end of a
	// search that cannot be answered only clears its saved clock.
	// TestKeyPlanResumesByItself, TestKeyPlanIsResumedOnce and
	// TestKeySearchNeverBlocksThePlan.
	"analysis.CSVPipeline.endKeySearch":     `Due`,
	"analysis.Coordinator.ResumeCSVPlan":    `TableDraft`,
	"kernel.workflowServer.csvKeySearch":    `ReadTableDraft tableMCPError`,
	"analysis.CSVReviewScope.keptKeys":      `CSVRevision`,
	"analysis.TableDraft.meaningCorrection": `TableDraft`,
	"analysis.CSVPipeline.reopenMeanings":   `CSVRevision`,
	"analysis.CSVPipeline.scopedStep":       `TableDraft`,
	"analysis.Coordinator.csvPracticeRead":  `Result`,
	"analysis.Coordinator.csvRequest":       `Call DecideAttempt Result*3 ServerCheck attemptFailure openCSVCommand`,
	"analysis.TableDraft.planLeaf":          `TableDraft`,
	// Compare the saved choices and format a human question. No owner calls.
	"analysis.meaningPlan.emptyCorrections": `CSVRevision`,
	"nextstep.Engine.emptyReview":           `TableDraft`,
	"nextstep.Engine.meaningPlan":           `TableDraft`,
	// Other words: a bounded question to the agent, decided on saved state.
	"analysis.TableDraft.OtherWords":  `TableDraft`,
	"analysis.TableDraft.Refusals":    `TableDraft`,
	"analysis.TableDraft.rowKeyError": `CSVKeyPropertyError*2 CSVRevision TableDraft`,
	// Only saved profile counts and the chosen key. No owner call or retry.
	"analysis.csvSource.keyQuestion": `Decision Observed*3`,
	"analysis.TableDraft.confirmKey": `CSVKeyPropertyError*3 CSVRevision TableDraft`,
	// The person's answer on the draft. No decision, clock or owner call.
	"analysis.Coordinator.keepConfirmedKey": `TableDraft`,
	"analysis.CSVCommand.confirmation":      `CSVRevision TableDraft`,
	"analysis.TableDraft.TakeCSVPlan":       `TableDraft`,
	"analysis.TableDraft.DropCSVPlan":       `TableDraft`,
	"analysis.TableDraft.HasCSVPlan":        `TableDraft`,
	// The one judge of a fault for a waiting plan. csv_plan_lifecycle_test.go.
	"analysis.passingFault":              `Action DecisionFromError`,
	"analysis.Coordinator.settleCSVPlan": `CSVRevision`,
	"postgres.Store.SaveCSVKey":          `TableDraft readTableHead`,
	"postgres.Store.DropCSVPlan":         `readTableHead`,
	// A list without a code: the saved answer and the counts of the file. csv_row_number_test.go.
	"analysis.csvSource.codeQuestion":       `Decision*2 Observed*2`,
	"analysis.CSVRevision.numbered":         `CSVRevision`,
	"analysis.TableDraft.numberRows":        `CSVRevision TableDraft`,
	"analysis.TableDraft.replacesKeySearch": `TableDraft`,
	"analysis.Coordinator.replaceKeyPlan":   `TableDraft`,
	"analysis.csvSource.rowKeyFault":        `Observed*2`,
	"analysis.CSVKeyPropertyError.otherKey": `CSVKeyPropertyError CSVRevision SafeError TableDraft`,
	"nextstep.Engine.csvRowKey":             `CSVKeyPropertyError`,
	"nextstep.Engine.csvWaysOut":            `TableDraft`,
	"nextstep.Engine.csvColumnWays":         `TableDraft`,
	"nextstep.Engine.CSVCatalogChoicePage":  `TableDraft`,
	"analysis.CSVRevision.WatchUntil":       `BatchStart CSVRevision`,
	"analysis.BatchStart.MandateOver":       `BatchStart`,
	"analysis.TableDraft.AskedOtherWords":   `TableDraft`,
	"nextstep.Engine.otherWords":            `TableDraft`,
	"nextstep.meaningMessage":               `CSVRevision`,
	// Published column batches. Handoff and counts are passive. The draft
	// checks authority and fences each wave. Owner observations, delays and
	// receipt replays are exercised by TestColumnMeaningWaitRestart,
	// TestColumnMeaningPublicationChange and TestColumnMeaningLostAssessment.
	// A partial round keeps the short wait, and rereading our own open
	// admission is not a new failure. TestColumnMeaningBusyOwner.
	"analysis.columnHandoff":             `Due TableWork TableWorkResult*4 tableBlocked`,
	"analysis.CSVBinding.columnInputs":   `Observed*2`,
	"analysis.CSVPipeline.assessColumns": `TableDraft`,
	// Reads the pinned publication and passes the draft to startColumn and
	// assess. Owner errors go back to columnFailures without retry decisions.
	"analysis.CSVPipeline.batchRowStep": `TableDraft`,
	"analysis.CSVPipeline.checkRows":    `TableDraft`,
	// TestGatewayCSVRestart: a reduced lookup reads its pin after the saved wait.
	"analysis.BatchWorker.searchColumns":  `Action BatchWork DecideAttempt Observation SavedObservation TableDraft attemptFailure*2 call ownerDecision`,
	"orchestration.Decision.CSVWait":      `Decision State`,
	"analysis.CSVPipeline.columnFailures": `Action*2 Code DecideAttempt Due*4 Result Slow TableErrorCode`,
	"analysis.Coordinator.refreshColumns": `Due TableDraft`,
	// Verified CSV metadata and scoped external polling | TestD2PartialAndResume, TestD2WindowAndBudget
	"analysis.pauseDiscovery": `BatchWorkResult WaitReason batchPending`,
	// CSV_EXTERNAL_DISCOVERY_V2. TestExternalV2Contract and TestExternalV2DelegatedDelivery.
	"analysis.meaningReadVersion":                `BatchStart`,
	"analysis.readMeaningV2":                     `BatchStart RetryAfterSeconds*4`,
	"analysis.CSVRevision.liveCard":              `CSVRevision`,
	"analysis.liveCatalogSearch.deliveryArgs":    `BatchStart`,
	"analysis.liveCatalogSearch.prepareDelivery": `BatchStart`,
	"analysis.liveCatalogSearch.progress":        `Due*2`,
	"analysis.liveDiscovery.replacing":           `CSVRevision`,
	"analysis.liveCatalogSearch.reclassify":      `Due`,
	"analysis.liveCatalogSearch.classify":        `BatchStart Due*6 Observation*3 Result`,
	"analysis.CSVPipeline.trackLive":             `Due*4`,
	"analysis.liveCatalogSearch.revalidate":      `BatchStart Due*3 csvCall`,
	"analysis.liveDelivery.query":                `BatchStart CSVRevision`,
	"analysis.liveDelivery.accept":               `Due`,
	"analysis.liveCatalogSearch.deliver":         `Action*2 BatchStart DecideAttempt Due*3 Observation*5 Result Uncertain*2 csvCall`,
	"analysis.meaningRead":                       `BatchStart`,
	"analysis.verifyMeaning":                     `BatchStart`,
	"analysis.liveCatalogSearch.observe":         `Due*2 Observation OwnerObservation Result batchDiscoveryResult`,
	"analysis.liveCatalogSearch.refusal":         `Action*2 DecideAttempt Due*3 Observation*5 Result`,
	"analysis.liveCatalogSearch.step":            `AssessTableTarget DecideAttempt Due*7 Observation*3 Result State TableDraft csvCall executeTableReview`,
	// TestLiveReviewResume. Each live turn reserves one attempt and keeps
	// the owner's review separate from the local draft and its retry clock.
	"analysis.liveCatalogSearch.exhausted":     `Slow`,
	"analysis.liveCatalogSearch.metadataStart": `BatchStart*2`,
	"analysis.CSVPipeline.nextLive":            `CSVRevision Due*5`,
	"analysis.Coordinator.advanceLive":         `CSVRevision Due*2 Result*2 TableDraft csvAuthority`,
	"kernel.discoveryForChat":                  `"notBefore"`,
	"analysis.Coordinator.advanceColumns":      `AssessTableTarget Due TableDraft csvAuthority`,
	// Reader selection uses the locked plan, and a type refusal schedules
	// the retained text target. PlanOffer only projects the plan.
	// TestCSVReaderOpenToProposal and TestCSVReaderSelection.
	"analysis.TableDraft.PlanOffer":           `TableDraft`,
	"analysis.CSVPipeline.assess":             `TableDraft`,
	"analysis.TableWorkItem.assessmentTarget": `TableWork`,
	// D-179. Passive draft projections and review partition | TestD179SharedReads,
	// TestD179SeparateReviews, TestD179CollectSharedRelation.
	"analysis.newPipeline":              `TableDraft`,
	"analysis.csvColumnSearch.direct":   `TableDraft`,
	"analysis.CSVPipeline.startColumn":  `TableDraft`,
	"analysis.CSVTerms.partitionReview": `TableDraft`,
	// Mandate preflight, catalog successor and one pinned operation per
	// checkpoint. Only DecideAttempt schedules retries. SaveCSVMeanings
	// hands off stage 6 under the draft fence. TestD179NoMatchRestart,
	// TestD179Pause, TestCSVRowClassRelationRanges, TestPipelineDenseCatalog.
	"analysis.CSVPipeline.Progress":         `Due`,
	"orchestration.CSVLinkFailures.Record":  `Decision`,
	"analysis.CSVMeaningRetry.pause":        `Action Code DecideAttempt Decision*2 Due*2 Result`,
	"analysis.Coordinator.AdvanceCSVSearch": `Action*3 CSVSnapshot CSVStep DecideAttempt Decision Due*5 Result TableDraft TableErrorCode VerifyTableMandate csvPin`,
	"analysis.CSVPipeline.step":             `AssessTableTarget Due*5 TableDraft`,
	// Independent CSV columns and THS scope | TestCSV265Group, TestCSV265Catalog, TestCSVPlanWideProperty.
	// Historical refusal, read only | TestCSVHeldPropertyRead.
	"postgres.csvPropertyRefused":              `BatchStart CSVRevision`,
	"analysis.TableDraft.SnapshotDate":         `TableDraft`,
	"analysis.CSVRevision.hasV2Proposal":       `CSVRevision`,
	"analysis.CSVRevision.foreignDigest":       `BatchStart CSVRevision`,
	"nextstep.automaticInstruction":            `TableDraft`,
	"analysis.TableDraft.CSVProperties":        `CSVRevision TableDraft`,
	"analysis.TableDraft.FilterCSVProperties":  `CSVRevision TableDraft`,
	"analysis.CSVRevision.heldProposal":        `CSVRevision`,
	"analysis.CSVRevision.propertyRefusal":     `CSVRevision*2`,
	"analysis.CSVRevision.HeldProposalClaim":   `BatchStart CSVRevision`,
	"httpclient.AuthorizationClient.Authorize": `"Retry-After"*2 RetryAfter*2 csvTokenWait`,
	"analysis.CSVBinding.readers":              `Observed*2`,
	"kernel.projectChatPage":                   `"notBefore" "transportNotBefore"`,
	// Passive file projections only. TestFileFieldMatrix935 covers both receipt and audit.
	"fileprivacy.timing":                   `notBefore`,
	"fileprivacy.valid":                    `"notBefore"`,
	"orchestration.projectFileAdmission":   `AdmissionDecision Observation*3`,
	"orchestration.projectFileResponse":    `Code RetryAfter*2`,
	"kernel.restrictHistory":               `notBefore*2`,
	"orchestration.authorizationWait":      `ObserveOwner OwnerObservation*2 RetryAfter*2`,
	"analysis.CSVRevision.proposedFields":  `CSVRevision`,
	"analysis.CSVRevision.HasProposals":    `CSVRevision`,
	"analysis.CSVRevision.verifySummaries": `CSVRevision`,
	"analysis.CSVRevision.verifyPlain":     `CSVRevision`,
	// Published path lookup and passive revision feedback | TestCSVLinkedColumnsDiscoveredBeforeProposal,
	// TestCSVReviewCorrectionReusesPlanAfterPropertyChange.
	"analysis.BatchWorker.csvSearchCatalog":       `TableDraft executeTableReview`,
	"analysis.csvCatalogSearchable":               `TableDraft`,
	"analysis.CSVTerms.beginCatalogSearch":        `TableDraft`,
	"analysis.CSVTerms.catalogSearchStep":         `TableDraft`,
	"analysis.CSVTerms.catalogAssessStep":         `TableDraft`,
	"analysis.CSVTerms.discoverCatalogRelation":   `Action*3 DecideAttempt Due*3 Observation State TableDraft attemptFailure*2 batchCandidateResult batchDiscoveryResult executeTableReview`,
	"analysis.CSVRevision.AllowsTableChanges":     `CSVRevision`,
	"analysis.CSVRevision.TableScope":             `CSVRevision`,
	"postgres.queueCSVClassSearch":                `Due TableDraft`,
	"analysis.TableDraft.WithCSVReviewCorrection": `CSVRevision TableDraft*2`,
	// Wait, proposal lookup and failure routing already present in the CSV baseline.
	"kernel.workflowServer.practiceProposals": `batchReadFailure*2`,
	"manifest.enablePracticeProposals":        `Decision`,
	// Checkpoint projections, deadline and governed recovery | TestCSVLiveExternalEvents
	"analysis.CSVCanSave":                       `CSVRevision*2 CanAdvance`,
	"analysis.CSVTerms.restoreRevision":         `CSVRevision`,
	"analysis.CSVRevision.chargedAttempts":      `CSVRevision`,
	"analysis.CSVRevision.sessionAttempts":      `CSVRevision`,
	"analysis.Coordinator.resumeCSVTerms":       `CSVRevision*4 TableDraft VerifyTableMandate`,
	"analysis.propagationDelay":                 `BatchMandateError DecideAttempt SavedDue`,
	"analysis.Coordinator.termsPracticeVersion": `CSVRevision*2 Due Observation SaveCSV TableDraft`,
	// Practice of a closed analysis, read only | TestCSVPermissionChangeByPhase
	"postgres.Store.CSVHead":                  `CSVRevision csvHead`,
	"analysis.CSVRevision.AllRowsQuarantined": `CSVRevision`,
	"analysis.CSVRevision.Sent":               `CSVRevision`,
	"analysis.CSVRevision.RevisionScope":      `CSVRevision`,
	"analysis.CSVRevision.Watchable":          `CSVRevision`,
	"analysis.Coordinator.CSVObserve":         `BatchStart CSVRevision*2 Due`,
	"kernel.workflowServer.csvReopen":         `BatchStart csvHead`,
	"kernel.csvOver":                          `BatchStart csvHead`,
	"kernel.csvHead":                          `BatchStart CSVRevision*2`,
	"kernel.workflowServer.csvSentPage":       `Action BatchStart CSVObserve CSVRevision DecisionFromError Due batchReadFailure*2`,
	"nextstep.Engine.CSVSentWait":             `"notBefore"`,
	// CSV live catalog | TestCSVLiveRestart, TestCSVLiveCatalogCheck, TestCSVLiveWorkerConflict
	"postgres.Store.SaveCSVCatalogCheck":      `CSVRevision Due*5 TableDraft csvHead due_at*5 readTableHead`,
	"postgres.Store.SaveCSVMeanings":          `TableDraft`,
	"postgres.Store.SaveCSVLive":              `CSVRevision TableDraft`,
	"postgres.Store.saveMeanings":             `CSVRevision TableDraft csvHead*2 due_at*4 readTableHead`,
	"postgres.Store.SaveCSVRowRanges":         `TableDraft`,
	"nextstep.csvConfirmed":                   `CSVRevision`,
	"nextstep.Engine.withOtherPlan":           `CSVKeyPropertyError`,
	"nextstep.Engine.csvMissingProperties":    `TableDraft`,
	"nextstep.Engine.csvPlanCorrection":       `CSVKeyPropertyError`,
	"nextstep.Engine.csvResume":               `CSVRevision`,
	"postgres.reopenWithoutClass":             `due_at*2`,
	"nextstep.Engine.CSVColumnRefused":        `TableDraft`,
	"postgres.refuseCSVCandidate":             `Due*2 TableDraft due_at*4`,
	"analysis.Coordinator.ResumeCSVCatalog":   `Action*3 BatchMandateError CSVRevision Code DecideAttempt*2 Due*10 SavedDue TableDraft*2 TableErrorCode checkDeadline csvAuthority csvPin mandateDecision`,
	"analysis.Coordinator.CheckCSVMeanings":   `Action*2 Due TableDraft*2 TableErrorCode executeTableReview mandateDecision`,
	"analysis.meaningSearch":                  `Action mandateDecision`,
	"analysis.TableDraft.lookupMeanings":      `TableDraft`,
	"analysis.Coordinator.CheckCSVRowRanges":  `Action*2 Due TableDraft*2 mandateDecision`,
	"analysis.CSVTerms.collect":               `TableDraft`,
	"analysis.TableDraft.linkedOptions":       `TableDraft`,
	"analysis.CSVRevision.HasLinked":          `CSVRevision`,
	"analysis.TableDraft.provisional":         `TableDraft`,
	"analysis.CSVTerms.tryLinked":             `TableDraft`,
	"analysis.CSVReading.resolveNodeEvidence": `CSVKeyPropertyError`,
	"analysis.catalogConflict":                `OwnerObservation`,
	"postgres.readCSVTerms":                   `TableDraft`,
	"postgres.Store.SaveCSVTerms":             `TableDraft readTableHead`,
	"analysis.collectCSVTerms":                `TableDraft`,
	"analysis.CSVTerms.finishAssessment":      `TableDraft`,
	"analysis.CSVTerms.Install":               `TableDraft`,
	"analysis.CSVTerms.observeBatch":          `TableDraft`,
	"analysis.CSVTerms.reviewJob":             `TableDraft TableReviewJob*2`,
	"analysis.CSVTerms.semantic":              `Action*3 BatchMandateError DecideAttempt*3 Decision Denied Observation State*3 TableDraft Uncertain*3 attemptFailure executeTableReview reviewRequestFor savedReviewPage`,
	"analysis.TableDraft.CSVCorrection":       `CSVKeyPropertyError CSVRevision TableDraft*2`,
	"analysis.CSVTerms.progress":              `CSVRevision*2 Due*2 TableDraft`,
	"analysis.Coordinator.csvTermsFailure":    `Action*2 BatchMandateError CSVRevision*3 DecideAttempt*2 Due*5 Observation SavedDue TableDraft TableErrorCode checkDeadline mandateDecision`,
	"analysis.CSVTerms.endLinkSearch":         `Due`,
	"analysis.BatchWorker.csvLinkTurn":        `Action CSVRevision CSVSnapshot DecideAttempt Due*3 SavedDue`,
	"analysis.Coordinator.csvTermsStep":       `Action BatchMandateError CSVRevision*6 DecideAttempt*2 Decision Due*5 OwnerObservation SavedDue TableDraft VerifyTableMandate attemptFailure csvPin*2`,
	"analysis.CSVTerms.reassess":              `TableDraft checkCSV`,
	"analysis.Coordinator.csvPracticeVersion": `BatchStart`,
	"nextstep.Engine.csvTermsNext":            `"notBefore" CSVKeyPropertyError CSVRevision Decision Due*3 Issue`,
	"nextstep.Engine.CSVTermAlternatives":     `TableDraft`,

	// Mandate transport and typed credential waits | TestCSVTransportAndRefusals
	"httpclient.BatchMandateClient.Prepare":          `command`,
	"httpclient.BatchMandateClient.Issue":            `command`,
	"httpclient.BatchMandateClient.ReadStartReceipt": `command`,
	"httpclient.BatchMandateClient.Read":             `command`,
	"httpclient.BatchMandateClient.Expire":           `command`,
	"httpclient.BatchMandateClient.command":          `BatchMandateError DecideAttempt Decision Observation ObserveOwner Result post`,
	// TestGatewayCSVProfileWire: expiry is reported to the same decision machine as a 503.
	"httpclient.profileFailure":                           `RetryAfter`,
	"httpclient.BatchMandateClient.Dispatch":              `post*2`,
	"httpclient.BatchMandateClient.postWithHuman":         `"Retry-After"*2 RetryAfter*6`,
	"httpclient.RecoveryClient.QueryOutcome":              `"Retry-After"*2 NotBefore OwnerDue csvTokenWait`,
	"httpclient.GatewayClient.Execute":                    `"Retry-After"*3 RetryAfter*15 csvTokenWait`,
	"httpclient.csvTokenWait.Error":                       `csvTokenWait`,
	"httpclient.ClientCredentialsTokenSource.Token":       `tokenFor`,
	"httpclient.ClientCredentialsTokenSource.boundToken":  `csvTokenWait`,
	"httpclient.ClientCredentialsTokenSource.tokenLocked": `"Retry-After"*2 csvTokenWait*2`,

	// Restore start and seed the first due date | TestPostgresInitialMandateControl
	"postgres.readBatchStart":                `BatchMandate BatchStart*10 ControlDue control_due`,
	"postgres.Store.ReadBatchStart":          `BatchStart readBatchStart`,
	"postgres.Store.LookupBatchStartCommand": `BatchStart*2 ReadBatchStart`,
	"postgres.Store.SaveBatchStart":          `BatchMandate BatchStart*2 saveBatchStart`,
	"postgres.Store.SaveBatchMandateStart":   `BatchMandate BatchStart*3 saveBatchStart`,
	"postgres.Store.saveBatchStart":          `BatchMandate BatchStart*5 ReadBatchStart control_due readBatchStart`,
	"postgres.seedBatchColumns":              `BatchStart due_at`,

	// Persist effect fence and receipt state | TestBatchDecidePostgresAdoptRequiresCompleteReceipt
	"postgres.batchDecisionMembership":    `BatchStart`,
	"postgres.Store.DecideBatch":          `BatchStart readBatchStart`,
	"postgres.saveBatchChoice":            `due_at`,
	"postgres.Store.BatchDecisionAttempt": `Due Observation*5 Result*2 owner_due`,
	"postgres.finishBatchDecisionEffect":  `BatchWork BatchWorkResult Due*2 WaitReason due_at*2`,
	"postgres.finishBatchReformulation":   `BatchWork BatchWorkResult`,

	// Mandate claim, pause and evidence | TestBatchMandatePostgresClosedChatRestartAndLostResponse
	"postgres.Store.CommitBatchMandate":            `BatchMandate*2 control_due`,
	"postgres.Store.NextMandatedBatch":             `due_at*4 mandate_not_before*2`,
	"postgres.Store.ClaimBatchMandateControl":      `BatchMandateControl BatchStart claimMandateControl`,
	"postgres.Store.ClaimPendingMandate":           `BatchMandateControl*2 BatchStart ControlDue claimMandateControl`,
	"postgres.Store.claimMandateControl":           `BatchMandateControl*4 BatchStart ControlDue control_due*4`,
	"postgres.Store.ReserveBatchMandateReceipt":    `BatchMandateControl control_due`,
	"postgres.Store.FinishBatchMandateControl":     `Action*3 BatchMandateControl Code Decision Due RefundReceipt control_due`,
	"postgres.Store.RecordBatchMandateAttempt":     `BatchWork due_at`,
	"postgres.Store.RecordBatchMandatePause":       `BatchWork Decision Due PauseRoute due_at*5`,
	"postgres.Store.RecordBatchMandateObservation": `BatchWork due_at mandate_not_before*2`,
	"postgres.mandateEvidenceReady":                `BatchStart`,
	"postgres.Store.BatchMandateEvidence":          `readBatchStart`,
	"postgres.batchDispatchEvidence":               `due_at*2`,

	// Project batch deadlines and review progress | TestBatchWorkerPostgresWaitReturnsExecutableRead
	"postgres.Store.ReadBatch":          `BatchRead readBatch`,
	"postgres.Store.ReadBatchPage":      `BatchRead*2 readBatch`,
	"postgres.Store.readBatch":          `BatchRead*3 readBatch`,
	"postgres.readBatch":                `BatchRead*3 BatchStart NotBefore*2 State due_at*2 readBatchStart`,
	"postgres.Store.ReadBatchColumn":    `readBatchStart`,
	"postgres.writeBatchChoiceVersion":  `BatchWork BatchWorkResult`,
	"postgres.Store.ObserveBatchReview": `due_at`,

	// Route pause and leased dispatch | TestBatchWorkerPostgresRetryAfterAndLostResponse
	"postgres.Store.ClaimBatchWork":         `BatchWork`,
	"postgres.Store.ClaimMandatedBatch":     `BatchWork`,
	"postgres.Store.ClaimBatchDecisionWork": `BatchWork`,
	"postgres.extendBatchRoutePause":        `due_at*4 extendBatchRoutePause`,
	"postgres.batchClaimHead":               `batchClaimHead due_at*5 mandate_not_before*2`,
	// A refused checkpoint leaves the oldest-first queues without a lease.
	// TestMandatedBatchSkipsBrokenHead, TestTableClaimTransientBackoffAndResume.
	"postgres.Store.claimBatchWork":        `BatchWork*9`,
	"postgres.prepareBatchClaim":           `BatchWork*14 batchClaimHead due_at*4 mandate_not_before*3 readBatchStart`,
	"postgres.guardClaim":                  `Slow TableErrorCode due_at semantic_due`,
	"postgres.Store.BatchDiscoveryReceipt": `Due Observation*4 Result*2 owner_due`,
	"postgres.Store.BeginBatchDispatch":    `BatchWork due_at*2 mandate_not_before`,
	"postgres.Store.dispatchBatchAttempt":  `due_at`,
	"postgres.Store.FinishBatchWork":       `BatchWork BatchWorkResult Decision Due*5 PauseRoute WaitReason*2 control_due due_at*2 extendBatchRoutePause`,
	"postgres.finishBatchWorkSQL":          `due_at*2 mandate_not_before`,

	// Merge summary and successor clocks | TestAttemptDecisionBoundary
	"postgres.analysisSuccessorSQL":        `notBefore`,
	"postgres.Store.ReadAnalysisSuccessor": `Due*2 NotBefore*3 Observation*2 readDiscoveryObservation`,
	"postgres.finishSummary":               `DiscoveryContinuation Due*4 NotBefore*4 ObserveOwner OwnerObservation*2`,
	"postgres.saveDiscoveryClock":          `Due*7 OwnerObservation*2 not_before*7`,
	"postgres.Store.RecordDiscovery":       `Due OwnerObservation*2`,
	"postgres.summaryStepJoin":             `not_before*3`,
	"postgres.liveSummaryColumnSQL":        `not_before*9`,
	"postgres.liveSummaryTimingJoins":      `not_before*2`,
	"postgres.summaryTimingSQL":            `notBefore not_before*2`,
	"postgres.mergeSummaryTiming":          `Due*3 NotBefore*3 OwnerDue readDiscoveryObservation`,
	"postgres.Store.readSummary":           `NotBefore not_before`,

	// Read and fence the same draft | TestTableDraftPostgresCASReplayAndCrash
	"postgres.Store.BeginTableAdoption":         `TableDraft`,
	"postgres.Store.ReadTableAdoptionCandidate": `TableDraft*2 readTableHead`,
	"postgres.Store.ReadTableAssessmentTarget":  `TableDraft*3 csvHead readTableHead`,
	"postgres.resolveTableAssessmentTarget":     `TableDraft`,
	"postgres.Store.RecordTableAssessment":      `TableDraft*2 readTableHead`,
	"postgres.tableAssessmentTargetMatches":     `TableDraft`,

	// Draft transitions and worker deadlines | TestTableDraftPostgresCASReplayAndCrash
	"postgres.seedTableDraft":          `BatchStart due_at`,
	"postgres.tableHeadSQL":            `due_at semantic_due tableHeadSQL`,
	"postgres.readTableHead":           `Due TableDraft*2 readBatchStart tableHeadSQL`,
	"postgres.Store.ReadTableDraft":    `TableDraft*3 csvHead readTableHead`,
	"postgres.Store.ApplyTableCommand": `CSVRevision Due csvHead due_at readTableHead`,
	"postgres.applyTableClass":         `Due*3 TableDraft due_at*2`,
	"postgres.applyTableChanges":       `CSVRevision Due TableDraft due_at`,
	"postgres.applyTableGroup":         `TableDraft`,
	"postgres.reopenTableGroup":        `TableDraft`,
	"postgres.submitTableMapping":      `TableDraft`,

	// Review lease and completion | TestAttemptDecisionBoundary
	"postgres.seedTableReviewEffects":          `semantic_due`,
	"postgres.resumeTableReview":               `TableDraft semantic_due`,
	"postgres.resubmitTableReview":             `TableDraft semantic_due`,
	"postgres.resumeTableReviewAssessment":     `TableDraft semantic_due`,
	"postgres.Store.ClaimTableReviewEffect":    `TableReviewJob*4 readTableHead semantic_due*2`,
	"postgres.tableReviewFence":                `TableReviewJob TableWork`,
	"postgres.Store.BeginTableReviewEffect":    `TableReviewJob`,
	"postgres.Store.FinishTableReviewEffect":   `BlockCode Decision Due TableReviewJob semantic_due`,
	"postgres.Store.TableConfirmationItems":    `TableDraft*2 readTableHead`,
	"postgres.confirmTableMapping":             `TableDraft`,
	"postgres.Store.ReadConfirmedTableMapping": `readTableHead`,

	// Table work availability and due dates | TestAttemptDecisionBoundary
	"postgres.Store.TableProfileSummary": `TableWork`,
	"postgres.tableFence":                `TableWork`,
	"postgres.Store.BeginTableDispatch":  `TableWork`,
	"postgres.Store.ClaimTableWork":      `TableDraft TableWork*6 csvHead due_at*6 readBatchStart`,
	"postgres.refreshTableQueue":         `due_at*3`,
	"postgres.Store.FinishTableWork":     `BlockCode*2 Due*5 TableWork TableWorkResult due_at*5`,

	// CSV snapshot and compare-and-swap | TestCSVPostgresProposalRestartAndCorrection
	"postgres.csvCanSave":        `CSVRevision*2`,
	"postgres.csvHead":           `CSVRevision*2`,
	"postgres.Store.CSVSnapshot": `CSVRevision TableDraft*2 csvHead readTableHead`,
	"postgres.Store.SaveCSV":     `CSVRevision*2 TableDraft csvHead due_at*2 readTableHead`,

	// Task deadlines and saved progress | TestAttemptDecisionBoundary
	"postgres.plannedReadTaskKeys":      `notBefore not_before`,
	"postgres.statusPacingFloor":        `notBefore`,
	"postgres.plannedReadDue":           `not_before`,
	"postgres.analysisTasks":            `NotBefore*4`,
	"postgres.analysisView":             `NotBefore*4 readOwnerDues`,
	"postgres.Store.ClaimAnalysisTask":  `Due*2 NotBefore*6 Observation*2 OwnerObservation Slow readDiscoveryObservation`,
	"postgres.Store.FinishAnalysisTask": `NotBefore*3 Observation`,

	// Other admission protocols and row progress | TestAttemptDecisionBoundary
	"postgres.Store.PinFileRowModel":             `BatchStart readBatchStart`,
	"postgres.Store.SaveRowProgress":             `BatchStart readBatchStart`,
	"postgres.Store.reserveSemanticReprocessing": `AdmissionDecision*19`,
	"postgres.Store.SourceAPIIntent":             `NotBefore SourceAPIIntent*3 not_before`,
	"postgres.Store.AdvanceSourceAPI":            `AttemptOutcome`,
	"postgres.Store.SettleSourceAPIDispatch":     `AttemptOutcome Reconcile`,
	"postgres.Store.advanceSourceAPIIntent":      `not_before*2`,
	"postgres.reserveSourceAPIRead":              `NotBefore*7 SourceAPIReadBudget*2 not_before`,

	// Admission and durable observation clocks | TestBatchWorkerPostgresPublishedRetryAfterSurvivesInterruptedCheckpoint
	// Refusal diagnostics only, no retry or dispatch. TestAdmissionRefusalLog.
	"postgres.Store.logRefusal":               `ServerCheck`,
	"postgres.Store.ChargeWait":               `logRefusal`,
	"postgres.Store.Reserve":                  `AdmissionDecision*3 logRefusal`,
	"postgres.Store.reserveOnce":              `AdmissionDecision*31 Due*3 Observation*3 OwnerObservation SourceAPIReadBudget*2 logRefusal not_before owner_due readDiscoveryObservation`,
	"postgres.Store.Reconcile":                `AttemptOutcome Decision Due*2 NotBefore Observation Uncertain extendBatchRoutePause not_before owner_due`,
	"postgres.latestOwnerDue":                 `owner_due*2`,
	"postgres.ownerObservationColumns":        `owner_due`,
	"postgres.discoveryObservationQuery":      `not_before*2 owner_due`,
	"postgres.Store.ReadOwnerObservation":     `OwnerObservation readOwnerObservation`,
	"postgres.Store.ReadDiscoveryObservation": `OwnerObservation readDiscoveryObservation`,
	"postgres.readDiscoveryObservation":       `OwnerObservation readOwnerObservation scanOwnerObservation`,
	"postgres.readOwnerObservation":           `OwnerObservation scanOwnerObservation`,
	"postgres.scanOwnerObservation":           `Due OwnerObservation*2`,
	"postgres.readOwnerDues":                  `owner_due`,
	"postgres.markRunningSQL":                 `not_before*2`,

	// Opening and preview propagation | TestCSVStartWithoutEnvironmentAndLostCreate/page
	"analysis.Coordinator.pinAPIProposals":      `readOwnedProfilePage`,
	"analysis.Coordinator.finishReaderStart":    `BatchStart*2 SaveBatchMandateStart VerifyTableMandate issueBatchMandate openCSV openingFailure*3 prepareBatchProfile`,
	"analysis.Coordinator.decisionOn":           `attemptFailure mandateDecision`,
	"analysis.Coordinator.StartBatch":           `BatchMandate*2 BatchStart*38 LookupBatchStartCommand Prepare ReadBatchStart SaveBatchMandateStart*2 finishReaderStart*2 issueBatchMandate*2 openCSV openingFailure*6 prepareBatchProfile readOwnedProfilePage`,
	"analysis.Coordinator.prepareBatchProfile":  `Observed*2 readOwnedProfilePage`,
	"analysis.Coordinator.readOwnedProfilePage": `Action BatchMandateError Call Observation*2 attemptFailure ownerDecision*2`,

	// Application receipt validation and delayed read | TestBatchIncompleteAdoptionReadsOnce
	"analysis.BatchWorker.decisionEffect":    `Action*3 BatchDecisionAttempt BatchWork BatchWorkResult*12 Decision*6 DecisionFromError Due*5 Observation*22 Result*3 SavedObservation batchEffectResult*9 batchReviewEffect callBatchDecision delayEffect*7 ownerDecision`,
	"analysis.BatchWorker.callBatchDecision": `BatchWork Call Result*4`,
	"analysis.BatchWorker.delayEffect":       `BatchWork BatchWorkResult DecideAttempt Decision Result SavedDue batchDecision delay`,
	"analysis.batchEffectResult":             `BatchWorkResult*2`,
	"analysis.batchCandidateResult":          `BatchWorkResult*2 batchBlocked`,

	// A person finds and stops their own analysis | TestBatchMandatePostgresStopFromNewChat
	"postgres.Store.RecoveryWork":         `BatchStart ReadBatchStart`,
	"analysis.RecoveryWork.ReconcileStop": `Read`,

	// Typed mandate decisions and resume | TestMandateIssueReceiptAndResume
	"analysis.BatchMandateControl.deadline":        `BatchMandateControl`,
	"analysis.BatchMandateControl.issueDeadline":   `BatchMandateControl`,
	"analysis.BatchMandateControl.readReceipt":     `BatchMandateControl ReadStartReceipt`,
	"analysis.BatchMandateControl.receiptDecision": `BatchMandateControl DecideAttempt*2 Decision*3 Result*2 mandateDecision`,
	"analysis.BatchMandateControl.RefundReceipt":   `BatchMandateControl Decision ReceiptAbsent`,
	"analysis.BatchEvidenceRequest.Matches":        `BatchStart`,
	"analysis.BatchMandate.Key":                    `BatchMandate`,
	"analysis.BatchMandate.BoundView":              `BatchMandate`,
	"analysis.BatchMandateError.Error":             `BatchMandateError Code Diagnosis`,
	"analysis.BatchMandateError.Unwrap":            `Action BatchMandateError Denied Diagnosis`,
	"analysis.attemptFailure":                      `Action BatchMandateError Decision Diagnosis`,
	"analysis.mandateDecision":                     `Decision OwnerObservation ownerDecision`,
	"analysis.BatchMandate.tableVersion":           `BatchMandate`,
	"analysis.Coordinator.issueBatchMandate":       `Action*5 BatchMandateControl BatchStart*3 CSVOpeningWait*2 ClaimPendingMandate ControlDue*2 DecideAttempt*4 Decision*3 Due*2 FinishBatchMandateControl Issue*2 ReceiptAbsent ReserveBatchMandateReceipt Result*2 SavedDue*2 attemptFailure mandateDecision*2`,
	"analysis.batchMandateStateError":              `BatchMandateError OwnerObservation ownerDecision`,

	// Bounded worker control and delivery | TestInitialMandateControl
	"analysis.BatchWorker.RunDue":                       `ClaimBatchMandateControl ClaimMandatedBatch NextMandatedBatch`,
	"analysis.BatchWorker.runMandateControl":            `Action BatchMandateControl DecideAttempt*3 Decision*3 Expire FinishBatchMandateControl*3 Issue OwnerObservation Read Result*3 mandateDecision*2 ownerDecision`,
	"analysis.ownerDecision":                            `DecideAttempt Decision Observation*2 OwnerObservation Result*2`,
	"analysis.BatchWorker.checkBatchMandate":            `Action BatchWork BatchWorkResult Decision Read batchBlock*4 mandateDecision mandateFailure`,
	"analysis.BatchWorker.dispatchMandate":              `BatchWork Decision Denied Dispatch Observation*2 ObserveOwner OwnerObservation Result*3 ownerDecision`,
	"analysis.BatchWorker.mandateFailure":               `Action BatchWork BatchWorkResult Decision*2 Observation RecordBatchMandatePause batchBlock*2 delay`,
	"analysis.BatchWorker.checkpointMandateObservation": `BatchWork BatchWorkResult Due RecordBatchMandateObservation`,

	// Batch effects, observations and backoff | TestBatchWorkerPostgresRetryAfterAndLostResponse
	"analysis.BatchWork.dispatchContext":  `BatchWork`,
	"analysis.BatchWork.Route":            `BatchWork`,
	"analysis.BatchWorker.begin":          `BatchWork`,
	"analysis.recordBatchAttempts":        `BatchWork`,
	"analysis.batchReviewTransition":      `BatchWorkResult`,
	"analysis.batchPrepareReview":         `BatchWorkResult`,
	"analysis.batchReviewEffect":          `BatchWork BatchWorkResult*7 batchEffectResult*3`,
	"analysis.BatchWorker.runInteractive": `BatchWork ClaimBatchDecisionWork*2 ClaimBatchWork`,
	"analysis.BatchWorker.runClaim":       `BatchWork Due FinishBatchWork execute providerWait`,
	"analysis.BatchWorker.execute":        `Action*2 BatchDiscoveryReceipt BatchWork BatchWorkResult*7 DecideAttempt Decision*2 DecisionFromError Due*2 Observation*11 OwnerObservation*2 Result batchBlock*9 batchBlocked batchCandidateResult batchDecision*2 batchDiscoveryResult batchPending batchPublishedSplit call checkBatchMandate decisionEffect delay*4 dispatchMandate mandateFailure*2 ownerDecision*2 published`,
	"analysis.BatchWorker.call":           `BatchWork Call Result*3`,
	"analysis.BatchWorker.published":      `BatchWork*2 BatchWorkResult*3 Decision Due Observation*3 OwnerObservation Result batchBlock*2 batchBlocked batchDecision*2 batchPending*2 batchPublishedSplit*2 call delay dispatchMandate mandateFailure`,
	"analysis.batchPublishedSplit":        `BatchWork BatchWorkResult*3 batchBlocked batchPending`,
	"analysis.batchPending":               `BatchWorkResult*2 Due`,
	"analysis.batchBlocked":               `BatchWorkResult*2`,
	"analysis.batchBlock":                 `BatchWork BatchWorkResult*2 batchBlocked`,
	"analysis.batchOwnerCode":             `OwnerObservation`,
	"analysis.batchOwnerFailure":          `OwnerObservation`,
	"analysis.BatchWorker.batchDecision":  `DecideAttempt Decision*3 Due Observation*2 Result ownerDecision`,
	"analysis.BatchWorker.delay":          `Action*2 BatchWork BatchWorkResult*2 Code DecideAttempt Decision*4 Due*2 Observation PauseRoute RateLimited*2 Result WaitReason batchBlock batchBlocked batchPending`,
	"analysis.batchDiscoveryResult":       `BatchWorkResult*2 Due*7 Observation*17 Result batchBlocked*8 batchPending*5`,

	// Profile data, distinct from owner clocks | TestCSVIndependentSchemaHashes
	"analysis.BatchStart.CurrentCatalog": `BatchStart`,
	"analysis.CSVBinding.Validate":       `Observed*5`,
	"analysis.CSVBinding.classes":        `Observed*3`,
	"analysis.CSVBinding.combinable":     `Observed*4`,
	"analysis.CSVBinding.assessment":     `Observed*2`,

	// Opening and idempotent admission | TestCSVOpeningRetainsScheduledClock
	"analysis.CSVOpeningWait.Error":       `CSVOpeningWait`,
	"analysis.openingFailure":             `Action*2 CSVOpeningWait*3 DecideAttempt*2 Decision NotBefore*3 Result SavedDue SourceAPIReadBudget mandateDecision`,
	"analysis.Coordinator.openCSVCommand": `Action CSVOpeningWait Call DecideAttempt Observation Result attemptFailure`,
	"analysis.Coordinator.csvCall":        `Result csvAttempt`,
	"analysis.Coordinator.csvAttempt":     `Result`,
	"analysis.Coordinator.csvPin":         `BatchStart Observation csvCall`,
	"analysis.csvVersionError":            `Due OwnerObservation`,
	"analysis.Coordinator.openCSV":        `BatchStart csvCall*3 csvPin readOwnedProfilePage`,

	// Revision invariants and local planning | TestCSVKeyRequiresPublishedProperty
	"analysis.CSVRevision.NewProposal":  `CSVRevision`,
	"analysis.CSVRevision.NextRevision": `CSVRevision`,
	// A target is an owner request, consumed under the draft fence. The
	// worker uses ownerDecision and the existing delivery/reconciliation ledger.
	"analysis.CSVRevision.followCard": `CSVRevision`,
	// TestTargetSelectiveReuse and TestTargetMandateWake: one assessment
	// admission per proof and one authenticated turn per persisted wakeup.
	"analysis.Coordinator.columnPin":          "BatchStart VerifyTableMandate csvPin",
	"httpclient.BatchMandateClient.CSVTarget": "post",
	"analysis.CSVRevision.reuseAdvanced":      "CSVRevision*2",
	"analysis.Coordinator.advanceReuse":       "CSVRevision TableDraft",
	"analysis.Coordinator.reuseProof":         "Action BatchMandateError Decision*2 Observation TableDraft callTableReview",
	"analysis.CSVRevision.ReusedDisposition":  "CSVRevision TableDraft",
	"analysis.CSVRevision.wakeRequest":        "CSVRevision",
	// Only the wake is rescheduled. Each turn must acquire fresh authority.
	"analysis.wakeDenial":                      "BatchMandateError Code",
	"postgres.Store.FinishCSVTarget":           "csvHead",
	"analysis.BatchWorker.runSavedTarget":      "Action DecideAttempt Decision Due Result SafeError mandateDecision",
	"analysis.BatchWorker.csvWakeResult":       "Action DecideAttempt Decision Due Result SafeError mandateDecision",
	"analysis.BatchWorker.runLoop":             "SafeError",
	"analysis.TableDraft.deliveryMeanings":     "CSVRevision*2 TableDraft",
	"analysis.BatchWorker.resumeTarget":        "CSVSnapshot Due*2 ObserveOwner VerifyTableMandate attemptFailure ownerDecision",
	"analysis.Coordinator.followTargets":       `Action BuildCSV CSVRevision*2 CSVStep Due*9 OwnerObservation SaveCSV*2 TableDraft csvAuthority ownerDecision`,
	"analysis.Coordinator.deliverTargetStop":   `Action*2 BatchMandateError CSVRevision*2 DecideAttempt Diagnosis*2 Due*5 Observation TableDraft csvAuthority*2`,
	"analysis.Coordinator.currentTargets":      `BatchStart CSVRevision`,
	"analysis.Coordinator.targetFit":           `AssessTableTarget TableDraft executeTableReview*2 published`,
	"analysis.CSVRevision.installTargets":      `CSVRevision TableDraft`,
	"analysis.CSVRevision.ValidTargetProposal": `CSVRevision*2 TableDraft`,
	"analysis.CSVRevision.answersTargets":      `CSVRevision*2`,
	"analysis.CSVRevision.readTargets":         `CSVRevision`,
	"analysis.TableDraft.meaningHint":          `TableDraft`,
	"analysis.CSVRevision.targetsReady":        `CSVRevision TableDraft`,
	"nextstep.meaningPageMessage":              `CSVRevision`,

	"analysis.CSVRevision.CanAdvance":               `CSVRevision*2 Due*13`,
	"analysis.CSVRevision.Comparing":                `CSVRevision`,
	"analysis.CSVRevision.Admit":                    `CSVRevision`,
	"analysis.validateLocalPlan":                    `Observed*2`,
	"analysis.csvSource.unique":                     `Observed*3`,
	"analysis.CSVRevision.matchesPublic":            `CSVRevision`,
	"analysis.CSVRevision.verifyReply":              `BatchStart CSVRevision`,
	"analysis.CSVRevision.publicOutcomes":           `CSVRevision`,
	"nextstep.csvKeyPrompt":                         `Decision*2`,
	"nextstep.Engine.csvNoCode":                     `Decision*2`,
	"analysis.CSVKeyPropertyError.Error":            `CSVKeyPropertyError SafeError`,
	"analysis.CSVKeyPropertyError.Unwrap":           `CSVKeyPropertyError`,
	"analysis.CSVKeyPropertyError.searchOptions":    `CSVKeyPropertyError CSVRevision TableDraft`,
	"analysis.TableDraft.CSVSearchOptions":          `TableDraft`,
	"analysis.TableDraft.CSVAlternativeClass":       `TableDraft`,
	"analysis.TableDraft.CSVClassSearch":            `TableDraft`,
	"analysis.CSVKeyPropertyError.localAlternative": `CSVKeyPropertyError CSVRevision TableDraft`,
	"analysis.CSVKeyPropertyError.alternatives":     `CSVKeyPropertyError*2 CSVRevision TableDraft`,
	"analysis.CSVBinding.resolvedLeaf":              `CSVKeyPropertyError`,
	"analysis.TableDraft.ProjectKeyCounts":          `Observed*3 TableDraft`,
	"analysis.BuildCSV":                             `CSVRevision*2 TableDraft`,
	"analysis.CSVRevision.rectify":                  `CSVRevision*2`,
	"analysis.CSVRevision.impact":                   `CSVRevision*2`,
	"analysis.buildCSV":                             `CSVRevision*15 TableDraft`,

	// Reconstructed THS selections, checkpoint and attestation | TestCSVAccessRevision
	"analysis.CSVRevision.accessOrigin":     `CSVRevision`,
	"analysis.CSVRevision.accessBasis":      `CSVRevision`,
	"analysis.CSVRevision.matchAccess":      `CSVRevision`,
	"analysis.CSVRevision.applyAccess":      `CSVRevision`,
	"analysis.CSVRevision.accessAdvance":    `CSVRevision*2`,
	"analysis.CSVRevision.attestedProgress": `CSVRevision`,
	"analysis.CSVRevision.sameAccess":       `CSVRevision*2`,

	// State, deadline and durable proposal transitions | TestCSVWaitFiniteOnRestart
	"analysis.CSVRevision.Deadline": `BatchStart CSVRevision`,
	// A dispatch without an answer has two clocks: the next read of its receipt
	// and the next dispatch. These only move them. DecideAttempt still decides,
	// and the second read in deliverCSV only looks for a late receipt.
	// csv_late_answer_test.go, csv_retry_test.go.
	"analysis.CSVRevision.awaiting":   `CSVRevision`,
	"analysis.CSVRevision.unanswered": `CSVRevision Decision Due`,
	"analysis.CSVRevision.look":       `CSVRevision Decision Due*6`,
	"analysis.CSVRevision.answered":   `CSVRevision`,
	"analysis.CSVRevision.looksAgain": `CSVRevision*2 Due*2`,
	"analysis.CSVRevision.climb":      `CSVRevision Decision`,
	"analysis.CSVRevision.pause":      `Action CSVRevision Decision`,
	"analysis.CSVRevision.pauseAfter": `Action CSVRevision Code DecideAttempt Decision*2 Due*4 Result SavedDue Slow`,
	// Compares two saved times, only for the text of the wait.
	"analysis.CSVRevision.AtRequestLimit": `CSVRevision Due*2`,
	"analysis.CSVRevision.observed":       `Action CSVRevision Code DecideAttempt Due*2 Result SavedDue`,
	"analysis.CSVRevision.checkDeadline":  `BatchStart CSVRevision Due`,
	"analysis.CSVRevision.observing":      `CSVRevision`,
	"analysis.CSVRevision.transition":     `CSVRevision`,
	"analysis.CSVRevision.proposal":       `BatchStart CSVRevision`,
	"analysis.CSVRevision.refuse":         `CSVRevision Due`,
	"analysis.CSVRevision.reconcile":      `BatchStart CSVRevision`,
	"analysis.CSVRevision.accept":         `BatchStart CSVRevision`,

	// Authority, observation and reconciliation | TestCSVStartWithoutEnvironmentAndLostCreate
	"analysis.Coordinator.csvLocalAuthority": `BatchStart attemptFailure mandateDecision`,
	"analysis.BatchStart.CSVSuccessor":       `BatchStart`,
	"analysis.Coordinator.csvAuthority":      `BatchStart VerifyTableMandate`,
	"analysis.Coordinator.checkCSV":          `BatchStart csvAuthority csvPin`,
	// Publication evidence only. csvRowRead delegates to csvCall and returns
	// its error unchanged. An unavailable optional link schedules no work.
	"analysis.Coordinator.csvSaved":  `BatchStart CSVRevision*2 ReadBatchStart`,
	"analysis.Coordinator.csvLoaded": `BatchStart CSVObserve CSVRevision`,
	// SafeError only names, in the log, why the link of the data is not told.
	"analysis.Coordinator.CSVPublishedSummary": `SafeError`,
	"analysis.Coordinator.csvSummary":          `BatchStart CSVRevision SafeError*2`,
	// Rows that UDP does not show: one more read of the practice says whether to
	// wait. passingRead only maps the typed fault to that wait, which ends within
	// a fixed window. TestCSVLoadedButReserved.
	"analysis.Coordinator.CSVMissing":       `CSVObserve`,
	"analysis.CSVRevision.Stopped":          `CSVRevision`,
	"analysis.passingRead":                  `Action DecideAttempt Decision Result mandateDecision`,
	"nextstep.Engine.CSVMissingNext":        `CSVNext`,
	"analysis.Coordinator.csvRowRead":       `BatchStart Result csvCall`,
	"analysis.TableDraft.LinkedSearchClass": `TableDraft`,
	"kernel.waitService.pickerMessage":      `Decision Open`,
	"analysis.CSVRevision.loadedColumns":    `CSVRevision`,
	"analysis.ReadCSVPracticeState":         `CSVRevision`,
	"analysis.CSVRevision.visibility":       `CSVRevision`,
	// Match visibility to the saved plan before naming columns. No attempt decision.
	"analysis.CSVPracticeState.bindColumns": `CSVRevision`,
	// proposalVersion reads checkpoint versions only. CSVStep preserves Wait and
	// rereads the snapshot to detect unchanged conflicts without replaying a write.
	"analysis.proposalVersion": `CSVRevision TableDraft`,
	// The optional open data card no longer schedules a model verification retry.
	"analysis.CSVRevision.isolateSummary": "CSVRevision",
	// TestCSVWithdrawnPublication: clear the obsolete due time and save the verified withdrawal.
	"analysis.CSVRevision.withdrawn": "CSVRevision*2 Due",
	"analysis.Coordinator.CSVStep":   `Action*8 BatchStart BuildCSV CSVKeyPropertyError*10 CSVObserve CSVRevision*12 CSVSnapshot*2 Code DecideAttempt*6 Decision DecisionFromError Diagnosis Due*17 Observation*4 OwnerObservation*5 Result*5 SaveCSV*11 SavedDue*3 VerifyTableMandate*2 checkCSV checkDeadline*3 csvCall csvPin*3 deliverCSV mandateDecision*3 ownerDecision`,
	// The question of the owner about the keys is saved on a refused revision. It adds no dispatch or clock.
	"analysis.CSVRevision.keyReturned": `CSVRevision Observed*2`,
	"analysis.CSVRevision.KeyAnswer":   `CSVRevision`,
	// Only fingerprints the refused plan and its copy questions.
	"analysis.CSVRevision.copyAnswer":    `CSVRevision`,
	"analysis.CSVRevision.keyUnanswered": `CSVRevision`,
	"analysis.CSVRevision.keyOffer":      `CSVRevision TableDraft`,
	"nextstep.Engine.csvKeyReturn":       `CSVRevision`,
	"nextstep.csvKeyPageOf":              `CSVRevision`,
	"nextstep.csvKeyList":                `CSVRevision`,
	"nextstep.csvQuestionGroups":         `CSVRevision`,
	"nextstep.Engine.csvKeyPageAnswers":  `CSVRevision`,
	"analysis.CSVRevision.PageAnswer":    `CSVRevision`,
	"analysis.CSVRevision.pageEnd":       `CSVRevision`,
	"analysis.CSVRevision.changedIn":     `CSVRevision`,
	"analysis.CSVRevision.answersIn":     `CSVRevision`,
	"analysis.CSVRevision.AskNext":       `CSVRevision`,
	"nextstep.csvKeyParts":               `CSVRevision`,
	"nextstep.csvGroupNames":             `CSVRevision`,
	"nextstep.Engine.csvKeyChoices":      `CSVRevision`,
	"analysis.CSVRevision.nodeChoices":   `BuildCSV*4 CSVRevision TableDraft`, // Local previews only, no dispatch or budget change.
	"analysis.CSVRevision.verified":      `BatchStart CSVRevision`,
	// Pure comparisons of the owner's selection with the saved offers.
	"analysis.CSVRevision.verifySelection": `CSVRevision`,
	"analysis.CSVRevision.sameMeaning":     `CSVRevision*2`,
	// The catalog of a repeated check. Neither chooses a wait or a retry.
	"analysis.CSVRevision.verifiedIn":        `BatchStart CSVRevision`,
	"analysis.CSVRevision.verifiedBehind":    `BatchStart CSVRevision`,
	"analysis.BatchStart.attestedCatalog":    `BatchStart`,
	"analysis.CSVRevision.modelBasis":        `CSVRevision`,
	"analysis.CSVRevision.modelHash":         `CSVRevision`,
	"analysis.CSVRevision.review":            `CSVRevision`,
	"analysis.CSVRevision.reviewReplacement": `CSVRevision`,
	"analysis.CSVRevision.reviewProgress":    `CSVRevision Due`,
	"analysis.Coordinator.deliverCSV":        `Action*4 BatchMandateError CSVRevision*30 Code DecideAttempt*5 Decision Diagnosis*7 Due*6 Observation*10 OwnerObservation*5 Result State TableDraft TableErrorCode Uncertain*5 checkCSV checkDeadline*2 csvAttempt csvCall*2 ownerDecision verifyTableMapping`,
	"analysis.CSVRevision.boundProposals":    `CSVRevision`,
	"analysis.CSVRevision.ValidateSummaries": `CSVRevision`,
	// Reads a refusal already recorded and only names its column.
	"analysis.CSVRevision.UnrecognizedVocabulary": `CSVRevision`,
	"analysis.CSVRevision.refusedVocabulary":      `CSVRevision`,
	// One optional read after a recorded refusal. Its failure schedules no
	// work and the refusal stands with the column of the answer.
	// TestEveryRefusedColumn, TestRefusedColumnsDelivery.
	"analysis.Coordinator.readRefusedColumns": `BatchStart CSVRevision`,
	"analysis.CSVRevision.refusedColumns":     `CSVRevision`,
	// A content already published | TestCSVDuplicateHold, TestCSVDuplicateResumesByItself
	"analysis.CSVRevision.Duplicate": `CSVRevision`,

	// Legacy profile and plan projection | TestAttemptDecisionBoundary
	"analysis.operationHeld":           `Action*2 Code DecisionFromError`,
	"analysis.buildWork":               `Observation*4`,
	"analysis.intentOverrides":         `Observation`,
	"analysis.Coordinator.batchFinish": `NotBefore Result`,
	"analysis.Coordinator.Reformulate": `SummaryAccess`,
	"analysis.Coordinator.Replan":      `SummaryAccess`,

	// Preparation gate before dispatch | TestCSVStartWithoutEnvironmentAndLostCreate/matrix/review
	"analysis.Coordinator.BindFileReview": `Action CSVStep DecideAttempt Due ReadBatchStart SavedDue attemptFailure checkCSV`,

	// Separate row protocol and receipt lookup | TestRowModelV2Receipts
	"analysis.BatchStart.checkRowSelection":    `BatchStart`,
	"analysis.projectArgs":                     `BatchStart`,
	"analysis.RowProgress.MutationArguments":   `BatchStart`,
	"analysis.RowProgress.PinMutation":         `BatchStart`,
	"analysis.Coordinator.checkPrepare":        `BatchStart`,
	"analysis.BatchStart.RowWait":              `Action BatchStart DecisionFromError Due NotBefore SourceAPIReadBudget`,
	"analysis.CSVRevision.changeable":          `CSVRevision`,
	"analysis.BatchStart.rowPause":             `BatchStart NotBefore*2 SourceAPIReadBudget`,
	"analysis.Coordinator.rowCall":             `BatchStart Call Due*3 NotBefore Observation*6 Result*2 ServerCheck SourceAPIIntent*3 SourceAPIReadBudget VerifyTableMandate*2 attemptFailure*2 ownerDecision*2`,
	"analysis.Coordinator.dispatchRowMutation": `BatchStart Due Observation rowCall`,
	"analysis.Coordinator.projectRow":          `BatchStart rowCall`,
	"analysis.Coordinator.proposeRow":          `BatchStart rowCall`,
	"analysis.Coordinator.readRow":             `BatchStart rowCall`,
	"postgres.Store.PauseRowProject":           `not_before*2`,
	"analysis.Coordinator.recoverRow":          `BatchStart NotBefore*3 SourceAPIIntent SourceAPIReadBudget dispatchRowMutation lookupRowReceipt`,
	"analysis.Coordinator.lookupRowReceipt":    `AttemptOutcome*2 BatchStart NotBefore SourceAPIIntent SourceAPIReadBudget rowCall`,
	"analysis.Coordinator.RowStep":             `BatchStart dispatchRowMutation*2 projectRow proposeRow readRow*2 recoverRow`,

	// Plan and summary observation floor | TestReadRetryTimeUsesLatestBound
	"analysis.Summary.State":                     `State`,
	"analysis.Coordinator.Plan":                  `plan`,
	"analysis.Coordinator.plan":                  `readProfilePage*4`,
	"analysis.Coordinator.Read":                  `SummaryAccess`,
	"analysis.Coordinator.Step":                  `Call ClaimAnalysisTask Due*4 NotBefore*8 Observation*11 RetryAfter Slow SummaryAccess readRetryTime`,
	"analysis.Coordinator.withAnalysisSuccessor": `ReadAnalysisSuccessor`,
	"analysis.readRetryTime":                     `OwnerDue`,
	"analysis.DiscoveryContinuation":             `NotBefore OwnerDue`,
	"analysis.DiscoveryEvidenceWithCompletion":   `DiscoveryContinuation*2`,
	"analysis.Hint.Timing":                       `"notBefore" NotBefore*2`,
	"analysis.Coordinator.SummaryAccess":         `readProfilePage`,

	// Interactive assessment, adoption and receipt | TestTableAdoptionTimeoutAndFailedReceiptReadRequireReconciliation
	"analysis.tableAssessmentBinding":             `BatchStart`,
	"analysis.tableAssessmentArgs":                `BatchStart`,
	"analysis.BatchWorker.AdoptTableAssessment":   `ResolveTableAdoption TableDraft`,
	"analysis.BatchWorker.ResolveTableAdoption":   `Action*3 BatchMandateError DecideAttempt*2 Decision*3 DecisionFromError Diagnosis*2 Observation Result*2 TableDraft TableReviewJob checkCSV executeTableReview ownerDecision readTableReceipt reviewRequestFor`,
	"analysis.BatchWorker.ReconcileTableAdoption": `ResolveTableAdoption TableDraft`,
	"analysis.BatchWorker.readTableReceipt":       `TableReviewJob callTableReview checkCSV`,
	// TestColumnProposalRefusal checks the owner decision and signed unit.
	"analysis.BatchStart.columnRefusal":      `BatchStart`,
	"analysis.BatchWorker.AssessTableTarget": `Action Decision Observation*2 TableDraft callTableReview checkCSV csvAuthority`,

	// Published mappings and Semantic pages | TestCSVReviewBatchPagePreservesDecision
	"analysis.BatchWorker.currentTableCatalog":    `TableWork`,
	"analysis.BatchWorker.VerifyTableMapping":     `TableDraft verifyTableMapping`,
	"analysis.BatchWorker.verifyTableMapping":     `Observation*2 TableDraft executeTableReview*2 published tableBatchPublications`,
	"analysis.BatchWorker.tableBatchPublications": `TableDraft executeTableReview`,
	"analysis.CompileTableMapping":                `TableDraft`,

	// Mandate check and terminal diagnosis | TestWrappedAttemptDecisionSurvivesDispatch
	"analysis.VerifyTableMandate": `BatchStart verifyTableMandate`,
	"analysis.verifyTableMandate": `BatchStart Read`,
	"analysis.TableErrorCode":     `BatchMandateError SafeError`,

	// Review operation, lease and checkpoint | TestCSVReviewAttemptMatrix
	"analysis.BatchWorker.runTableReviewEffect": `Action*5 ClaimTableReviewEffect DecideAttempt*9 Decision*4 Due FinishTableReviewEffect HoldBinding Observation SavedDue*3 State TableErrorCode*2 Uncertain VerifyTableMandate callTableReview executeTableReview finishTablePause*4 finishTableReviewFailure*2 mandateDecision providerWait reviewRequestFor*2 savedReviewPage*2`,
	"analysis.finishTableReviewFailure":         `Action*2 Code DecideAttempt Decision*2 Diagnosis Observation TableReviewJob finishTablePause`,
	"analysis.TableReviewEffect.receiptDue":     `CSVRevision Decision Due*2`,
	"analysis.finishTablePause":                 `DecideAttempt Decision*3 Observation Result SavedDue TableReviewJob`,
	"analysis.reviewFailureCode":                `OwnerObservation`,
	"analysis.tableEffectKey":                   `TableReviewJob`,
	"analysis.reviewRequestFor":                 `Action Decision TableReviewJob`,
	"analysis.tableReviewCandidate":             `TableReviewJob`,
	"analysis.tableReviewResponse":              `BatchWork TableReviewJob batchReviewEffect`,

	// Semantic consultation and attempt dispatch | TestCSVStartWithoutEnvironmentAndLostCreate/matrix/review
	"analysis.BatchWorker.VerifyTableReviewAvailability": `TableDraft callTableReview`,
	"analysis.BatchWorker.TableReviewCanResubmit":        `TableDraft callTableReview`,
	"analysis.adoptionContext":                           `TableReviewJob`,
	"analysis.BatchWorker.callTableReview":               `BatchStart Result executeTableReview`,
	"analysis.BatchWorker.executeTableReview":            `Action*2 BatchStart Call*2 DecideAttempt Decision*4 Observation Result*7 SavedObservation ServerCheck attemptFailure*2 ownerDecision savedReviewPage semanticAttempt*2`,
	"analysis.BatchWorker.semanticAttempt":               `Action Call DecideAttempt Decision Observation*3 Result*2 attemptFailure`,

	// Discovery decisions and retry scheduling | TestCSVClockAndEvidenceResume
	"analysis.csvRemote": `TableWork`,

	"analysis.maintenanceDecision":         `Decision OwnerObservation ownerDecision`,
	"kernel.assessmentInputError":          `batchReadFailure`,
	"analysis.BatchWorker.RunTableDue":     `BlockCode ClaimTableWork Due FinishTableWork tableWork`,
	"analysis.tableBlocked":                `BlockCode TableWork TableWorkResult*3`,
	"analysis.BatchWorker.tableWork":       `Action*3 BatchWorkResult Code DecideAttempt*2 Decision Dispatch Due*10 Observation*2 ObserveOwner Result*3 TableErrorCode TableWork TableWorkResult*14 batchCandidateResult batchDiscoveryResult mandateDecision providerWait tableAssessResult tableBlocked*24 tableFailure tablePublishedResults*2 tableRetry*4 verifyTableMandate`,
	"analysis.tableRetry":                  `Action Code DecideAttempt Decision*2 Due*2 Result TableWork TableWorkResult*3 tableBlocked`,
	"analysis.tableFailure":                `OwnerObservation TableWork TableWorkResult tableBlocked`,
	"analysis.tablePublishedResults":       `Due TableWork TableWorkResult*3`,
	"analysis.tableAssessResult":           `BlockCode*2 Due TableWork TableWorkResult*2`,
	"orchestration.Decision.AdmissionWait": `Decision`,
	"analysis.Coordinator.CSVAdvance":      `BatchStart CSVRevision CSVStep*2 Due`,
	"analysis.CSVRevision.Publishing":      `CSVRevision`,
	"analysis.CSVTerms.assess":             `AssessTableTarget TableDraft`,
	"analysis.CSVTerms.renewProof":         `TableDraft`,
	"analysis.CSVTerms.pinned":             `TableDraft*2`,
	"analysis.TableDraft.reviewCommand":    `CSVRevision TableDraft`,
	"analysis.TableDraft.citedPlan":        `CSVRevision TableDraft`,
	"analysis.TableDraft.resumePlan":       `CSVRevision TableDraft*2`,
	"analysis.Coordinator.resumeCSV":       `CSVRevision*5 SaveCSV TableDraft VerifyTableMandate`,
	"analysis.CSVRevision.ownWork":         `CSVRevision`,
	"analysis.CSVRevision.RecoveryKey":     `CSVRevision Slow`,
	"analysis.CSVRevision.resumed":         `CSVRevision*2 Due`,
	"analysis.CSVRevision.stop":            `CSVRevision`,
	"analysis.tableNextOption":             `Due*2 TableWorkResult*2`,
	"analysis.RefuseCSVCandidate":          `TableWorkResult*3`,

	// Profile access and authorization | TestAttemptDecisionBoundary
	"analysis.Coordinator.PlanUnit":        `plan`,
	"analysis.Coordinator.readProfilePage": `readOwnedProfilePage`,
	"kernel.actorOrDelegationDenial":       `governedCallErrorResult`,

	// Batch reads, commands and owner timing | TestBatchStatusWaitFitsEveryConfiguredWindow
	"kernel.workflowServer.restartBatchCandidates": `BatchStart`,
	"kernel.admitAnalysisCall":                     `AttemptOutcome Dispatch Reconcile Reserve`,
	"kernel.workflowServer.batchPreview":           `analysisReadError*3`,
	"kernel.workflowServer.batchReadSelector":      `ReadBatchStart`,
	"kernel.workflowServer.decideAnalysisBatch":    `batchReadFailure*8 batchStartForRead csvStation rowStation`,
	"kernel.workflowServer.batchDecisionCommand":   `SafeError`,
	"kernel.batchReadFailure":                      `analysisReadError`,
	"kernel.workflowServer.readAnalysisBatch":      `BatchRead BatchStart BatchStatusNext ReadBatch ReadBatchPage batchReadFailure*3`,
	"kernel.batchHeadNext":                         `BatchRead BatchStatusNext NotBefore`,
	"kernel.workflowServer.readBatchCandidates":    `BatchStart batchReadFailure*8`,
	"kernel.workflowServer.callBatchReview":        `"notBefore" BatchStart ReadBatch batchReadFailure*9`,
	"kernel.workflowServer.prepareBatchReview":     `batchReadFailure`,

	// Published hints, summary projection and errors | TestWaitRetriesRefusedSummaryRead
	"kernel.workflowServer.publishedNext":      `SafeError publishedHint`,
	"kernel.workflowServer.publishedHint":      `SummaryAccess`,
	"kernel.workflowServer.admitPublishedStep": `SummaryAccess publishedHint`,
	"kernel.workflowServer.summaryFailureFor":  `SafeError`,
	"kernel.workflowServer.analysisSummary":    `BatchRead BatchStatusNext ReadBatch SummaryAccess`,
	"kernel.workflowServer.summaryPage":        `BatchRead*2 State*2`,
	"kernel.workflowServer.batchSummaryDetail": `BatchRead`,
	"kernel.analysisReadError":                 `SafeError governedCallErrorResult`,
	"kernel.recordAnalysisRead":                `"ouf/ownerObservation" OwnerObservation SummaryAccess attachObservation`,

	// Binding, adoption and assessment waits | TestCSVStartWithoutEnvironmentAndLostCreate/matrix
	"kernel.workflowServer.tableAttemptWait":     `Action Decision TableAttemptWait TableDraft`,
	"kernel.workflowServer.adoptTableAssessment": `BatchMandateError Decision HoldBinding ReadTableAdoptionCandidate ResolveTableAdoption TableErrorCode VerifyTableMandate batchReadFailure tableAttemptWait*2 tableMCPError*5 tableNext`,
	"kernel.registerTableAssess":                 `AssessTableTarget BatchMandateError CSVKeyPropertyError Decision ReadTableAssessmentTarget RecordTableAssessment TableErrorCode VerifyTableMandate batchStartForRead tableAttemptWait tableMCPError*3 tableNext*2`,

	// Draft reads and reason priority | TestCSVStartWithoutEnvironmentAndLostCreate/matrix/review
	"kernel.workflowServer.tableNext":         `BatchStatusNext*5 CSVKeyPropertyError Due*4 TableDraft tableNext`,
	"kernel.workflowServer.tablePage":         `ReadTableDraft TableDraft*3`,
	"kernel.tableBody":                        `Due TableDraft`,
	"kernel.projectTableDraft":                `TableDraft`,
	"kernel.projectTableItem":                 `TableDraft`,
	"kernel.compactTableHeader":               `TableDraft`,
	"kernel.workflowServer.packTablePage":     `TableDraft*3`,
	"kernel.workflowServer.readTableMCP":      `CSVSnapshot CSVStep Due TableDraft*3 csvStation*2 tableBody*2 tableMCPError*11 tableNext*2 tablePage*3`,
	"kernel.workflowServer.batchStartForRead": `BatchStart*5 ReadBatchStart`,
	"kernel.workflowServer.readTableDetail":   `CSVSnapshot ReadTableDraft batchReadFailure*4 tableMCPError*6 tableNext`,
	"kernel.workflowServer.tableMCPError":     `Action DecisionFromError TableReadWait batchReadFailure*3`,
	"kernel.workflowServer.tableDecide":       `BatchStart CSVKeyPropertyError ReadTableDraft*2 VerifyTableMandate batchReadFailure tableMCPError*5 tableNext`,

	// THS wait and permanent rejection | TestCSVStartWithoutEnvironmentAndLostCreate/matrix/review
	"kernel.workflowServer.tableReviewHTTP": `"Retry-After" "notBefore" Action DecisionFromError Due ReadTableDraft Reason SafeError TableConfirmationItems TableDraft*2 TableErrorCode TableReviewCanResubmit*2 VerifyTableMandate*2 VerifyTableMapping VerifyTableReviewAvailability tableNext tablePage`,

	// CSV routing and safe inventory | TestCSVStartWithoutEnvironmentAndLostCreate/path
	"kernel.workflowServer.loadConfirmedTableOnboarding": `batchReadFailure*3 batchStartForRead`,
	"kernel.workflowServer.csvPage":                      `BatchStart CSVRevision`,
	"kernel.workflowServer.csvPageUntil":                 `BatchStart CSVNext CSVRevision Due batchReadFailure*2 tableMCPError*3`,
	// TestRepeatedReadConflict: stop unchanged reads without replaying a command.
	"kernel.conflictHistory.repeated":  "CSVRevision",
	"kernel.workflowServer.csvStation": `BatchStart CSVKeyPropertyError CSVRevision CSVStep Due SafeError batchReadFailure*5 tableMCPError`,
	// TestNewChatFindsRunningAndFinishedLoads also checks the closed revision before consultation.
	"kernel.workflowServer.csvResume": `Action CSVRevision*2 DecideAttempt DecisionFromError Observation Observed VerifyTableMandate batchStartForRead csvHead`,

	// Separate discovery adoption protocol | TestSemanticAdoptionReceiptsReplayLossAndOwnerError
	"kernel.callDiscoveryAdoption":        `Call Due*2 Observation*5 attachObservation governedCallErrorResult`,
	"kernel.readDiscoveryAdoptionReceipt": `Call Due Observation SavedObservation attachObservation*2 governedCallErrorResult`,

	// Governed command binding and response clocks | TestCSVStartWithoutEnvironmentAndLostCreate/matrix/review
	"kernel.serverWithManifest": `ClaimWaitRead`,
	"kernel.registerUploadTool": `Call Observation RetryAfter attachObservation governedCallErrorResult`,
	// Nothing was dispatched: a wait or a fresh read | TestPreparationOvertakenByWorker
	"kernel.reviewBindingNext":       `Action DecisionFromError TableReadWait`,
	"kernel.registerGovernedTool":    `BindFileReview analysisReadError*2 batchReadFailure*4 batchStartForRead*2 publishedHint recordAnalysisRead`,
	"kernel.invokeBound":             `BindFileReview Call*2 Observation*6 RetryAfter*10 analysisReadError attachObservation governedCallErrorResult*3`,
	"kernel.projectAcquisitionLimit": `Observed*6`,
	"kernel.ownerContent":            `"ouf/ownerNotBefore" OwnerDue`,
	"kernel.ownerProblemAt":          `NotBefore*2 OwnerDue RetryAfter RetryAfterSeconds notBefore`,
	"kernel.verifiedGatewayIdentity": `Read`,

	// Plan, history, links and admission | TestAttemptDecisionBoundary
	// Table STATUS reads are mutually exclusive. Chat admission failures return before the read.
	"kernel.registerAnalysisTool":        `Action CSVOpening CSVOpeningWait Decision DecisionFromError NotBefore*2 PlanUnit Read RetryAfterSeconds SafeError StartBatch analysisReadError batchReadFailure*7 batchStartForRead*2 csvStation governedCallErrorResult readTableDetail readTableMCP*4 rowStation*2 summaryFailure*4 tableMCPError`,
	"kernel.classifyLink":                `Result RetryAfter*3 RetryAfterSeconds`,
	"kernel.workflowServer.bindTHSLinks": `Call`,
	"kernel.replayResult":                `Result`,
	"kernel.workflowServer.rowStation":   `BatchStart RowStep batchReadFailure*2 projectRow*2`,
	"kernel.workflowServer.projectRow":   `BatchStart batchReadFailure*3`,
	"kernel.windowAdmissionErrorResult":  `RetryAfterSeconds`,

	// Separate source API timing | TestSourceAPIReadScheduleIncludesAttemptDuration
	"kernel.callSourceAPI":        `Call NotBefore*5 SourceAPIIntent*3 SourceAPIReadBudget*2 governedCallErrorResult*2`,
	"kernel.sourceAPIReadPaused":  `NotBefore*3 SourceAPIReadBudget`,
	"kernel.nativeAPIIngestion":   `Observation`,
	"kernel.projectAPITransition": `Observation`,

	// Wait verification and observation propagation | TestMachineWaitOwnerFloor
	"kernel.workflowServer.registerWait":    `WaitRef*2`,
	"kernel.workflowServer.wait":            `Open*2`,
	"kernel.workflowServer.waitObservation": `"notBefore" Decision*3 Due*4 NotBefore Observation OwnerDue*4 OwnerObservation*2 Postpone*10 ReadBatchStart SavedObservation WaitRef governedCallErrorResult`,
	"kernel.newWorkflowServer":              `Read`,
	"kernel.workflowServer.register":        `admitPublishedStep analysisReadError*2 summaryFailure`,
	"kernel.attachObservation":              `"ouf/ownerNotBefore" "ouf/ownerObservation"*2 Due*4 OwnerObservation*2`,
	"kernel.ownerObject":                    `"ouf/ownerNotBefore" "transportNotBefore"`,
	"kernel.workflowServer.engine":          `Issue OwnerObservation*4 SavedObservation*2`,
	"kernel.workflowServer.observedEngine":  `"ouf/ownerObservation" Observed OwnerObservation`,
	"kernel.workflowServer.resultNext":      `Due*2 Observed*4`,
	"kernel.workflowServer.decorateResult":  `"ouf/ownerNotBefore" "ouf/ownerObservation" "transportNotBefore" Observation WaitRef`,
	"kernel.workflowServer.packTableItems":  `TableDraft*3`,

	// End or wait of a practice read directly | TestCSVPracticeStateReachesTheChat
	"nextstep.Engine.CSVPracticeNext": `"notBefore" Decision Issue`,

	// Signed batch and table continuations | TestBatchStatusWaitFitsEveryConfiguredWindow
	"nextstep.Engine.BatchStatusNext":  `"notBefore"`,
	"nextstep.Engine.TableReadWait":    `"notBefore" Action Decision Due Observation Observed Reason`,
	"nextstep.Engine.TableAttemptWait": `"notBefore" Action Decision Due Observation Observed Reason`,
	// Failed analysis reads consult the shared budget before signing the same read.
	"nextstep.Engine.BatchNext":       `Observed OwnerObservation`,
	"nextstep.Engine.BatchReviewNext": `Decision*2 Issue*2`,

	// CSV continuations and explicit choices | TestCSVStartWithoutEnvironmentAndLostCreate/path
	"nextstep.Engine.CSVNext":              `"notBefore"*3 BatchStatusNext CSVRevision Decision Due*12 Issue TableDraft`,
	"nextstep.Engine.CSVOpening":           `"notBefore" Action Decision Due`,
	"nextstep.Engine.CSVPlanKey":           `TableDraft`,
	"nextstep.Engine.CSVKeyDecision":       `CSVKeyPropertyError`,
	"nextstep.Engine.repeatedNodeDecision": `CSVRevision`,
	"nextstep.Engine.CSVMeaningDecision":   `"notBefore"*2 Due*2 TableDraft`,
	"nextstep.Engine.CSVDecision":          `"notBefore" Due TableDraft`,
	"nextstep.Engine.draftClassSearch":     `TableDraft`,
	"nextstep.Engine.CSVClassRefused":      `TableDraft`,

	// Owner and saved floors, other decision protocols | TestOwnerContinuationConstructionBoundary
	"nextstep.Engine.SummaryNext":           `State`,
	"nextstep.get":                          `OwnerDue*2`,
	"nextstep.Engine.Evaluate":              `Observed OwnerObservation`,
	"nextstep.Engine.blockedRule":           `Decision Issue`,
	"nextstep.Engine.evaluate":              `Issue WaitRef*3`,
	"nextstep.Engine.ownerNext":             `"notBefore" Due*5 NotBefore Observed*6 OwnerDue*2 OwnerObservation SavedObservation*2 WaitRef`,
	"nextstep.Engine.ResumeLocalRead":       `"notBefore" Decision NotBefore WaitRef`,
	"nextstep.observationAt":                `"transportNotBefore"*2 OwnerDue`,
	"nextstep.Engine.failure":               `WaitRef`,
	"nextstep.Engine.batchWait":             `Decision Issue`,
	"nextstep.Engine.RowNext":               `Decision*2 WaitRef`,
	"nextstep.Engine.apiHuman":              `Decision Issue`,
	"nextstep.apiRetryDelay":                `OwnerDue`,
	"nextstep.Engine.apiConversationResult": `Decision Issue`,
	"nextstep.Engine.CSVReopen":             `BatchStart`,
	"nextstep.Engine.CSVSentRead":           `BatchStart`,
	"nextstep.apiConversationObservation":   `Observation`,

	// Chat inactivity and signed resumption | TestWaitBackgroundResume, TestCSVProgressEvidence
	"nextstep.WaitRef.observe":          `WaitRef`,
	"nextstep.Signer.BackgroundCommand": `WaitRef`,

	// Sign, verify and postpone waits | TestMachineWaitOwnerFloor
	"nextstep.WaitRef.MatchesResource": `WaitRef`,
	"nextstep.WaitRef.Block":           `WaitRef`,
	"nextstep.Signer.Issue":            `Decision*7 NotBefore OwnerDue*2 RetryAfter WaitRef*2`,
	"nextstep.Signer.seal":             `WaitRef`,
	"nextstep.Signer.sealWait":         `Read WaitRef`,
	"nextstep.WaitRef.RestoreArgs":     `WaitRef`,
	"nextstep.Signer.BindPollMessage":  `WaitRef`,
	"nextstep.Signer.ContinuePoll":     `WaitRef`,
	"nextstep.WaitRef.Background":      `WaitRef`,
	"nextstep.Signer.issuePoll":        `NotBefore WaitRef`,
	"nextstep.Signer.Postpone":         `NotBefore*2 WaitRef`,
	"nextstep.WaitRef.pollNext":        `NotBefore WaitRef`,
	"nextstep.WaitRef.ReadArgs":        `WaitRef`,
	"nextstep.WaitRef.Next":            `Decision*4 NotBefore WaitRef`,
	"nextstep.Signer.TableReview":      `Decision WaitRef`,
	"nextstep.WaitRef.Refresh":         `WaitRef`,
	"nextstep.WaitRef.ResumeCommand":   `"notBefore" NotBefore WaitRef`,
	"nextstep.Signer.Open":             `WaitRef`,
	"nextstep.Signer.open":             `WaitRef*3`,
	"nextstep.Signer.ClaimCommand":     `WaitRef*3`,
	"nextstep.WaitRef.selector":        `WaitRef`,
	"nextstep.WaitRef.RecoverPrivate":  `"notBefore" NotBefore*2 WaitRef*2`,
	"nextstep.Signer.retain":           `NotBefore Read WaitRef`,
	"nextstep.Signer.restore":          `WaitRef`,
	"nextstep.CSVStopReason":           `BatchStart`,
	"nextstep.CSVSentStop":             `BatchStart`,
	"nextstep.csvKeySummary":           `TableDraft`,

	// Unrelated transport and identity reads | TestAttemptDecisionBoundary
	"operational.Aggregator.callProducer": `Call`,
	"operational.ownerAPI.ServeHTTP":      `Read`,

	// Decision access and transitions | TestAttemptTransitions
	"orchestration.Decision.Valid":           `Decision`,
	"orchestration.Decision.attemptDecision": `Decision*2`,
	"orchestration.DecisionFromError":        `Decision*3 attemptDecision*2`,
	"orchestration.Decision.State":           `Decision`,
	"orchestration.Decision.Look":            `Decision`,
	"orchestration.Decision.Action":          `Decision`,
	"orchestration.Decision.Uncertain":       `Decision`,
	"orchestration.Decision.HoldBinding":     `Decision`,
	"orchestration.Decision.RateLimited":     `Decision`,
	"orchestration.Decision.Denied":          `Decision`,
	"orchestration.Decision.ReceiptAbsent":   `Decision`,
	"orchestration.Decision.PauseRoute":      `Decision`,
	"orchestration.Decision.Diagnosis":       `Decision`,
	"orchestration.Decision.Observation":     `Decision OwnerObservation`,
	"orchestration.Decision.Due":             `Decision Due`,
	"orchestration.Decision.Reason":          `Decision`,
	"orchestration.Decision.Operation":       `Decision`,
	"orchestration.Decision.Code":            `Decision`,
	"orchestration.Decision.BlockCode":       `Code Decision`,
	"orchestration.DecideAttempt":            `Action Decision*16 DecisionFromError Diagnosis*2 Due*11 Observation*9 decideAttempt`,
	"orchestration.decideAttempt":            `Action Decision*17 Due*21 Observation OwnerObservation SavedDue*3 State Uncertain decideAttempt`,

	// Saved clocks, observation and ledger | TestOwnerDueLatestBoundSurvivesReceiptReplay
	"orchestration.Service.SavedObservation":   `OwnerObservation*2 ReadDiscoveryObservation ReadOwnerObservation`,
	"orchestration.ObserveOwner":               `Due*4 OwnerDue OwnerObservation*2 RetryAfter*2`,
	"orchestration.OwnerDue":                   `"Retry-After"*2 "notBefore" "transportNotBefore"`,
	"orchestration.AttemptOutcome.Observation": `AttemptOutcome Decision*2 Observation OwnerObservation`,
	"orchestration.exchangeResponse":           `RetryAfter*4`,
	// Caller windows leave no synthetic owner wait | TestDispatchDeadlineAttribution
	"orchestration.Service.Call": `Action*2 AttemptOutcome*2 BindFileReview*2 DecideAttempt*4 Decision*5 Diagnosis*2 Dispatch NotBefore*3 Observation*21 ObserveOwner Reconcile*2 Reserve RetryAfter*6 ServerCheck*5 SourceAPIIntent*7 SourceAPIReadBudget Uncertain*2`,
	// Only scoped checks enter the charged CSV window. TestCSVInternalAdmissions, TestCSVControlWindow.
	"orchestration.csvControlWindowBudget": `ServerCheck`,

	// Independent read and admission budgets | TestSourceAPIReadScheduleIncludesAttemptDuration
	"orchestration.SourceAPIReadBudget.Error":    `SourceAPIReadBudget`,
	"orchestration.SourceAPIReadBudget.Schedule": `NotBefore*4 RetryAfter*7 Slow SourceAPIReadBudget`,
	"orchestration.NewWindowBudgetError":         `RetryAfterSeconds`,

	// Maintenance decision | TestMissingRecoveryRouteIsTerminal
	"recovery.Service.RunOnce": `Action DecideAttempt Diagnosis*2 NotBefore Observation OwnerDue OwnerObservation Result RetryAfter*2`,

	// Separate permit validity interval | TestAttemptDecisionBoundary
	"reprocessing.Verify": `NotBefore`,
}
