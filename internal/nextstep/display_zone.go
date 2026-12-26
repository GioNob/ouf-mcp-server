package nextstep

import (
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/displaytime"
)

const DisplayZoneSetting = displaytime.DisplayZoneSetting
const (
	displayDay  = "02/01"
	displayTime = "15:04 del 02/01"
)

func DisplayZone() (*time.Location, error)       { return displaytime.DisplayZone() }
func display(at time.Time, layout string) string { return displaytime.Format(at, layout) }
