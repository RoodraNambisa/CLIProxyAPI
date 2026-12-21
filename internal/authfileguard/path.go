package authfileguard

import "github.com/router-for-me/CLIProxyAPI/v6/internal/pathlock"

// PathIdentity returns the platform-normalized identity of a managed file.
func PathIdentity(path string) string { return pathlock.Identity(path) }

func pathIdentityKeys(path string) []string { return pathlock.Keys(path) }
