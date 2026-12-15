package usage

// PersistentInfo records protocol evidence, never instructions or estimated
// deadlines. Sent is an observed transport boundary, not an acknowledgement.
// The zero value stays absent in ordinary requests and historical snapshots.
type PersistentInfo struct {
	Client          PersistentProtocol `json:"client,omitempty"`
	Outbound        PersistentProtocol `json:"outbound,omitempty"`
	Response        PersistentProtocol `json:"response,omitempty"`
	Sent            bool               `json:"sent,omitempty"`
	ClientRenewal   bool               `json:"client_renewal,omitempty"`
	OutboundRenewal bool               `json:"outbound_renewal,omitempty"`
	ClientClock     bool               `json:"client_clock,omitempty"`
	Clock           bool               `json:"clock,omitempty"`
}

// PersistentProtocol describes the exact representation at one boundary.
type PersistentProtocol uint8

const (
	PersistentUnset     PersistentProtocol = iota
	PersistentCodex                        // Codex's native "disabled" effort.
	PersistentResponses                    // Public deadline, including an update requesting renewal.
	PersistentExplicit                     // Literal effort "persistent" from a compatible client.
	PersistentConflict                     // Both a public deadline and a fixed top-level effort.
)

var persistentProtocolNames = [...]string{"", "codex", "responses", "explicit", "conflict"}

func (v PersistentProtocol) String() string               { return codeName(persistentProtocolNames[:], uint8(v)) }
func (v PersistentProtocol) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *PersistentProtocol) UnmarshalText(data []byte) error {
	*v = PersistentProtocol(lookupName(persistentProtocolNames[:], string(data), 0))
	return nil
}
