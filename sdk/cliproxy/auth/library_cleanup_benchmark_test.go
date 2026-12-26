package auth

import "testing"

// Poll the middle of a large job without measuring setup or provider I/O.
func BenchmarkLibraryCleanupPage(b *testing.B) {
	task := LibraryCleanupTask{State: "running", TotalCredentials: LibraryCleanupMaxTargets, Results: make([]LibraryCleanupResult, LibraryCleanupMaxTargets)}
	for i := range task.Results {
		item := &task.Results[i]
		item.Stage = "completed"
		item.Deleted = 1
		task.DeletedFiles++
		task.ProcessedCredentials++
	}
	jobs := &LibraryCleanupManager{job: &libraryCleanupJob{task: task}}
	b.ReportAllocs()
	for b.Loop() {
		progress := jobs.PublicSnapshot(1000)
		if len(progress.Results) != 25 || progress.ProcessedCredentials != task.TotalCredentials || progress.DeletedFiles != task.TotalCredentials {
			b.Fatal("invalid page")
		}
	}
}
