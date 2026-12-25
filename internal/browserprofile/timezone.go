package browserprofile

import (
	"fmt"
	"strings"
	"time"
)

// Timezone is a resolved, request-scoped browser clock presentation.
// OffsetMinutes has JavaScript's sign: Tokyo is -540, not +540.
type Timezone struct {
	Name          string
	OffsetMinutes int
}

func (zone Timezone) Normalized() (Timezone, error) {
	zone.Name = strings.TrimSpace(zone.Name)
	if zone.Name == "" {
		zone.Name = "UTC"
	}
	if zone.OffsetMinutes < -14*60 || zone.OffsetMinutes > 14*60 {
		return Timezone{}, fmt.Errorf("browser timezone offset is invalid")
	}
	if _, err := time.LoadLocation(zone.Name); err != nil {
		return Timezone{}, fmt.Errorf("browser timezone name is invalid")
	}
	return zone, nil
}

func (zone Timezone) DisplayName() string {
	switch zone.Name {
	case "UTC", "Etc/UTC":
		return "Coordinated Universal Time"
	case "Asia/Tokyo":
		return "Japan Standard Time"
	case "Asia/Shanghai", "Asia/Hong_Kong":
		return "China Standard Time"
	case "America/New_York", "America/Toronto":
		if zone.OffsetMinutes == 240 {
			return "Eastern Daylight Time"
		}
		if zone.OffsetMinutes == 300 {
			return "Eastern Standard Time"
		}
	case "America/Los_Angeles":
		if zone.OffsetMinutes == 420 {
			return "Pacific Daylight Time"
		}
		if zone.OffsetMinutes == 480 {
			return "Pacific Standard Time"
		}
	}
	return zone.Name
}

func (zone Timezone) DateString(at time.Time) string {
	local := at.In(time.FixedZone(zone.Name, -zone.OffsetMinutes*60))
	return local.Format("Mon Jan 02 2006 15:04:05 GMT-0700") + " (" + zone.DisplayName() + ")"
}
