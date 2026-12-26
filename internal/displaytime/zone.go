package displaytime

import (
	"fmt"
	"os"
	"time"
	_ "time/tzdata" // The runtime image has no zone files.
)

// DisplayZoneSetting names the time zone of the dates told to people.
const DisplayZoneSetting = "OUF_DISPLAY_TIME_ZONE"

// DisplayZone reads the setting. The start fails on an error, so that no
// message can carry a date of the wrong zone. "Local" would depend on the host.
func DisplayZone() (*time.Location, error) {
	name := os.Getenv(DisplayZoneSetting)
	if name == "" {
		name = "Europe/Rome"
	}
	zone, err := time.LoadLocation(name)
	if err != nil || name == "Local" {
		return nil, fmt.Errorf("%s must be an IANA time zone such as Europe/Rome", DisplayZoneSetting)
	}
	return zone, nil
}

const CSVMinute = "02/01/2006 alle 15:04"

func Format(at time.Time, layout string) string {
	if zone, err := DisplayZone(); err == nil {
		at = at.In(zone)
	}
	return at.Format(layout)
}
