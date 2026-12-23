package postgres

import (
 "encoding/json"
 "errors"
 "testing"
 "time"

 "github.com/GioNob/ouf-mcp-server/internal/analysis"
 "github.com/GioNob/ouf-mcp-server/internal/manifest"
 "github.com/google/uuid"
)

func TestCSVPostgresReaderAssessmentRestart(t *testing.T) {
 t.Setenv(manifest.CSVMissingTermsSetting,"true")
 t.Setenv(manifest.CodelistSetting,"true")
 t.Setenv("OUF_MCP_CSV_READER_PROOFS_V1_ENABLED","true")
 ctx,store,scope,sum,id,_,binding,_:=csvDraftFixture(t,false,true)
 d,items,_,err:=store.CSVSnapshot(ctx,scope,id,sum)
 if err!=nil || len(items)!=3 {t.Fatal(err)}
 hash:="sha256:"+analysis.Digest(id)
 args,_:=json.Marshal(map[string]string{"proofHash":hash})
 var j analysis.CSVTerms
 if err=json.Unmarshal([]byte(`{"Frontier":{"Ordinal":2,"TextFallback":true,"Checked":0,"Options":[{"Property":{"termRef":"urn:fixture:p2"}}]}}`), &j);err!=nil {t.Fatal(err)}
 j.Started,j.Stage,j.Pin,j.Serial=time.Now().UTC(),"ASSESS",&binding.Pin,1
 j.Command=analysis.CSVCommand{ExpectedRevision:d.Revision,CommandKey:uuid.NewString()}
 j.AssessmentRevision,j.Index,j.CatalogChecks=17,2,3
 j.Due=time.Now().Add(time.Hour)
 j.Refreshed=map[int]analysis.TableCandidate{}
 for n,reader:=range []string{"INTEGER_V1","DATE_ISO_V1"} {
  evidence,_:=json.Marshal(map[string]any{"code":"CSV_READER_PROVEN","ordinal":n,"details":map[string]string{"reader":reader,"proofHash":hash,"columnHash":"sha256:"+analysis.Digest(n)}})
  c:=analysis.TableCandidate{Transform:analysis.TableTransform{ID:reader,Version:1,Args:args},TableAssessment:analysis.TableAssessment{Verdict:"FIT",AssessRef:uuid.NewString(),BindingHash:analysis.Digest(n),ExpiresAt:time.Now().Add(-time.Hour),Evidence:[]json.RawMessage{evidence}}}
  j.Refreshed[n]=c
 }
 if err=store.SaveCSVTerms(ctx,scope,sum,d,j);err!=nil {t.Fatal(err)}
 head,_,_,err:=store.CSVSnapshot(ctx,scope,id,sum)
 saved:=head.Terms
 if err!=nil || saved==nil || saved.Frontier==nil || !saved.Frontier.TextFallback || saved.Frontier.Checked!=0 || len(saved.Frontier.Options)!=1 || saved.Index!=2 || saved.AssessmentRevision!=17 || saved.CatalogChecks!=3 {t.Fatal("text fallback lost",err)}
 for n,old:=range j.Refreshed {
  got:=saved.Refreshed[n]
  in:=got.AssessmentInput(id,head.Revision,n)
  var a map[string]string
  var e struct{Details struct{Reader,ProofHash,ColumnHash string}}
  if !in.CSVTransformValid() || in.Target.Transform.ID!=old.Transform.ID || json.Unmarshal(in.Target.Transform.Args,&a)!=nil || a["proofHash"]!=hash || got.AssessRef!=old.AssessRef || len(got.Evidence)!=1 || json.Unmarshal(got.Evidence[0],&e)!=nil || e.Details.Reader!=old.Transform.ID || e.Details.ProofHash!=hash || e.Details.ColumnHash!="sha256:"+analysis.Digest(n) {t.Fatal("expired receipt lost",n)}
 }
 if err=store.SaveCSVTerms(ctx,scope,sum,d,j);!errors.Is(err,analysis.ErrConflict) {t.Fatal("stale writer",err)}
}
