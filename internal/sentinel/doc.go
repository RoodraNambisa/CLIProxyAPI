// Package sentinel owns computation sessions, the local runtime and the
// remote protocol. Each generation owns its default network resources until
// its last user releases it. Injected transports remain caller-owned.
//
// LoginTransport is the boundary to the caller's browser. Account state,
// credentials and their error policies belong to the caller.
package sentinel
