package auth

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
)

func TestGoogleUltraLoginFileRoundTrip(t *testing.T) {
	dir := t.TempDir()
	store := NewFileTokenStore()
	store.SetBaseDir(dir)
	_, key, err := googleultra.GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	record := BuildGoogleUltraLoginAuth(&googleultra.TokenResponse{AccessToken: "fixture", RefreshToken: "fixture-r", ExpiresIn: 3600}, key, &googleultra.Identity{Email: "fake@example.invalid", Sub: "subject/unsafe"})
	if filepath.Base(record.FileName) != record.FileName || record.Provider != "google-ultra" {
		t.Fatal("unsafe credential")
	}
	path, err := store.Save(t.Context(), record)
	if err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(path); err != nil || st.Mode().Perm()&0077 != 0 {
		t.Fatal("credential permissions")
	}
	list, err := store.List(t.Context())
	if err != nil || len(list) != 1 || list[0].Provider != "google-ultra" {
		t.Fatalf("list: %v", err)
	}
	loaded := googleultra.ExtractDPoPConfig(list[0].Metadata)
	if loaded == nil || loaded.JWK == nil || loaded.JWK.D != key.D {
		t.Fatal("missing bound key")
	}
}
