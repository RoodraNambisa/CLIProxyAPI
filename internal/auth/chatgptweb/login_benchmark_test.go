package chatgptweb

import "testing"

// Planning a timeout should not duplicate cookies or unrelated account state.
func BenchmarkLoginAcquisitionTimeout(b *testing.B) {
	service := newTestWebService(Options{})
	input := LoginInput{Credential: &Credential{
		Email: "test@example.com", Password: "fixture", Cookies: make([]Cookie, 128),
	}}
	b.ReportAllocs()
	for b.Loop() {
		service.LoginAcquisitionTimeout(input)
	}
}

func BenchmarkLoginServiceConstruction(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		newTestWebService(Options{})
	}
}
