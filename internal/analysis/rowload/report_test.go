package rowload

import "testing"

func TestLoadRankAndCorrelation(t *testing.T) {
	p := Profile{Run: "synthetic", Scope: "composed", Version: "v2", Processes: 101, Users: 100, Fields: 1000, DurationNS: 1e9, Database: "fixture", Restart: "none"}
	a, b := Trace{Profile: p}, Trace{Profile: p}
	for i := 101; i > 0; i-- {
		dst := &a
		if i > 99 {
			dst = &b
		}
		dst.Samples = append(dst.Samples, Sample{i, "status", 0, "ok", int64(i) * 1e6, nil})
	}
	poll := int64(1000000)
	b.Samples = append(b.Samples, Sample{1, "visibility", 0, "ok", 3000000, &poll}, Sample{2, "visibility", 0, "expectedInvisible", 0, nil}, Sample{3, "visibility", 0, "ok", 0, nil})
	for i, status := range []string{"timeout", "error", "429", "incomplete"} {
		b.Samples = append(b.Samples, Sample{i + 1, "ack", 0, status, 0, nil})
	}
	r, err := Reduce(a, b)
	if err != nil {
		t.Fatal(err)
	}
	s, v, k := r.Operations["status"], r.Operations["visibility"], r.Operations["ack"]
	if s.Completed != 101 || *s.P99 != 100 || s.Rate != 101 || *v.P99 != 3 || *v.PollP99 != 1 || v.Invisible != 1 || v.Incomplete != 99 || k.Timeout != 1 || k.Limited != 1 || k.Errors != 1 || k.Incomplete != 98 || k.P99 != nil || r.Operations["decision"].Incomplete != 101 {
		t.Fatal(r)
	}
	if _, err = Reduce(a, a); err == nil {
		t.Fatal("duplicate")
	}
	for _, field := range []string{"scope", "run", "version"} {
		c := b
		switch field {
		case "scope":
			c.Profile.Scope = "local"
		case "run":
			c.Profile.Run = "other"
		case "version":
			c.Profile.Version = "v1"
		}
		if _, err = Reduce(a, c); err == nil {
			t.Fatal(field)
		}
	}
}
