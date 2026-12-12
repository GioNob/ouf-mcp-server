// Package rowload reduces offline observations. Durations are measured by
// one observer per operation. Host clocks are never subtracted from each other.
package rowload

import (
	"errors"
	"fmt"
	"slices"
)

var Classes = []string{"status", "page", "decision", "ack", "visibility"}

type Sample struct {
	Process  int    `json:"process"`
	Class    string `json:"class"`
	Sequence int    `json:"sequence"`
	Outcome  string `json:"outcome"`
	NS       int64  `json:"elapsedNs"`
	PollNS   *int64 `json:"pollNs,omitempty"`
}

type Profile struct {
	Run        string `json:"run"`
	Scope      string `json:"scope"`
	Version    string `json:"version"`
	Processes  int    `json:"processes"`
	Users      int    `json:"users"`
	Fields     int    `json:"fields"`
	Seed       int    `json:"seed"`
	RTTms      int    `json:"rttMs"`
	JitterMS   int    `json:"jitterMs"`
	Warmup     int    `json:"warmup"`
	DurationNS int64  `json:"durationNs"`
	WarmupNS   int64  `json:"warmupNs"`
	DrainNS    int64  `json:"drainNs"`
	Restart    string `json:"restart"`
	Database   string `json:"database"`
}
type Trace struct {
	Profile Profile  `json:"profile"`
	Samples []Sample `json:"samples"`
}
type Stats struct {
	Completed  int      `json:"completed"`
	Timeout    int      `json:"timeout"`
	Errors     int      `json:"errors"`
	Limited    int      `json:"http429"`
	Invisible  int      `json:"expectedInvisible"`
	Incomplete int      `json:"incomplete"`
	P99        *float64 `json:"p99Ms"`
	PollP99    *float64 `json:"pollP99Ms,omitempty"`
	Rate       float64  `json:"completedPerSecond"`
	Missing    string   `json:"unavailable,omitempty"`
}
type Report struct {
	Profile    Profile          `json:"profile"`
	Operations map[string]Stats `json:"operations"`
}

// Nearest rank over completed observations only. Nil is distinct from zero.
func percentile(ns []int64) *float64 {
	if len(ns) == 0 {
		return nil
	}
	slices.Sort(ns)
	ms := float64(ns[(99*len(ns)-1)/100]) / 1e6
	return &ms
}

func Reduce(traces ...Trace) (Report, error) {
	var out Report
	if len(traces) == 0 {
		return out, errors.New("missing trace")
	}
	p := traces[0].Profile
	if p.Run == "" || p.Scope != "local" && p.Scope != "composed" || p.Version != "v1" && p.Version != "v2" ||
		p.Processes < 1 || p.DurationNS <= 0 || p.Users < 1 || p.Fields < 1 || p.Warmup < 0 || p.WarmupNS < 0 ||
		p.DrainNS < 0 || p.DrainNS > p.DurationNS || p.RTTms < 0 || p.JitterMS < 0 || p.Database == "" || p.Restart == "" {
		return out, errors.New("invalid profile")
	}
	out = Report{p, map[string]Stats{}}
	type key struct {
		process, seq int
		class        string
	}
	seen := map[key]bool{}
	for _, t := range traces {
		if t.Profile != p {
			return Report{}, errors.New("different run, version or scope")
		}
		for _, s := range t.Samples {
			k := key{s.Process, s.Sequence, s.Class}
			if seen[k] || s.Process < 1 || s.Process > p.Processes || s.Sequence < 0 || !slices.Contains(Classes, s.Class) ||
				s.NS < 0 || s.NS > p.DurationNS ||
				(s.PollNS != nil && (s.Class != "visibility" || *s.PollNS < 0 || *s.PollNS > s.NS)) {
				return Report{}, fmt.Errorf("duplicate or invalid observation %v", k)
			}
			seen[k] = true
		}
	}
	for _, class := range Classes {
		var stat Stats
		var ns, poll []int64
		covered := map[int]bool{}
		for _, t := range traces {
			for _, s := range t.Samples {
				if s.Class != class {
					continue
				}
				covered[s.Process] = true
				switch s.Outcome {
				case "ok":
					if s.NS == 0 || class == "visibility" && s.PollNS == nil {
						stat.Incomplete++
						continue
					}
					ns = append(ns, s.NS)
					if s.PollNS != nil {
						poll = append(poll, *s.PollNS)
					}
				case "timeout":
					stat.Timeout++
				case "error":
					stat.Errors++
				case "429":
					stat.Limited++
				case "incomplete":
					stat.Incomplete++
				case "expectedInvisible":
					if class != "visibility" {
						return Report{}, errors.New("invisibility outside visibility probe")
					}
					stat.Invisible++
				default:
					return Report{}, errors.New("unknown outcome")
				}
			}
		}
		if len(covered) == 0 && p.Scope == "local" && (class == "ack" || class == "visibility") {
			stat.Missing = "external owner and durable storage required"
		} else {
			stat.Incomplete += p.Processes - len(covered)
			if len(ns) == 0 {
				stat.Missing = "no completed observations"
			}
		}
		stat.Completed = len(ns)
		stat.P99, stat.PollP99 = percentile(ns), percentile(poll)
		stat.Rate = float64(stat.Completed) * 1e9 / float64(p.DurationNS)
		out.Operations[class] = stat
	}
	return out, nil
}
