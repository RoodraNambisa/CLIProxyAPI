package browserprofile

type Platform uint8

const (
	PlatformUnknown Platform = iota
	PlatformMac
	PlatformWindows
	PlatformLinux
)
