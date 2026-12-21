package helps

import (
	"context"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"sync/atomic"
	"time"
)

type imagePollMetrics struct {
	attempts atomic.Uint64
	acquired atomic.Uint64
}

type imageProtocolMetrics struct {
	taskIDsObserved                  atomic.Uint64
	exactStreamsStarted              atomic.Uint64
	exactStreamsCompleted            atomic.Uint64
	exactStreamFallbacks             atomic.Uint64
	finalMessagesCaptured            atomic.Uint64
	taskPagesFetched                 atomic.Uint64
	hiddenOutputsIgnored             atomic.Uint64
	incompletePointersObserved       atomic.Uint64
	allSourcesExhaustedWithoutOutput atomic.Uint64
	taskPagesEmpty                   atomic.Uint64
	taskPagesUnrecognized            atomic.Uint64
	taskPageParseErrors              atomic.Uint64
	taskRecords                      atomic.Uint64
	taskInvalidRecords               atomic.Uint64
	taskImageRecords                 atomic.Uint64
	taskMatchedRecords               atomic.Uint64
	taskOtherConversationRecords     atomic.Uint64
	taskIdentityMismatchRecords      atomic.Uint64
	taskMissingIDRecords             atomic.Uint64
	taskMissingResponseIDRecords     atomic.Uint64
}

// ChatGPTWebImageProtocolRuntimeSnapshot contains only aggregate image
// convergence counters. It never contains task, conversation, or asset IDs.
type ChatGPTWebImageProtocolRuntimeSnapshot struct {
	TaskIDsObserved                  uint64                                 `json:"task_ids_observed"`
	ExactStreamsStarted              uint64                                 `json:"exact_streams_started"`
	ExactStreamsCompleted            uint64                                 `json:"exact_streams_completed"`
	ExactStreamFallbacks             uint64                                 `json:"exact_stream_fallbacks"`
	FinalMessagesCaptured            uint64                                 `json:"final_messages_captured"`
	TaskPagesFetched                 uint64                                 `json:"task_pages_fetched"`
	HiddenOutputsIgnored             uint64                                 `json:"hidden_outputs_ignored"`
	IncompletePointersObserved       uint64                                 `json:"incomplete_pointers_observed"`
	AllSourcesExhaustedWithoutOutput uint64                                 `json:"all_sources_exhausted_without_output"`
	TaskDiagnostics                  ChatGPTWebImageTaskDiagnosticsSnapshot `json:"task_diagnostics"`
}

// ChatGPTWebImageTaskDiagnosticsSnapshot distinguishes empty responses from
// unrecognized shapes and records excluded by the current-turn identity checks.
type ChatGPTWebImageTaskDiagnosticsSnapshot struct {
	EmptyPages               uint64 `json:"empty_pages"`
	UnrecognizedPages        uint64 `json:"unrecognized_pages"`
	ParseErrors              uint64 `json:"parse_errors"`
	Records                  uint64 `json:"records"`
	InvalidRecords           uint64 `json:"invalid_records"`
	ImageRecords             uint64 `json:"image_records"`
	MatchedRecords           uint64 `json:"matched_records"`
	OtherConversationRecords uint64 `json:"other_conversation_records"`
	IdentityMismatchRecords  uint64 `json:"identity_mismatch_records"`
	MissingTaskIDRecords     uint64 `json:"missing_task_id_records"`
	MissingResponseIDRecords uint64 `json:"missing_response_id_records"`
}

// ProtocolSnapshot returns the current image convergence
// counters without exposing upstream identities or response contents.
func (r *ImageResources) ProtocolSnapshot() ChatGPTWebImageProtocolRuntimeSnapshot {
	return ChatGPTWebImageProtocolRuntimeSnapshot{
		TaskIDsObserved:                  r.protocol.taskIDsObserved.Load(),
		ExactStreamsStarted:              r.protocol.exactStreamsStarted.Load(),
		ExactStreamsCompleted:            r.protocol.exactStreamsCompleted.Load(),
		ExactStreamFallbacks:             r.protocol.exactStreamFallbacks.Load(),
		FinalMessagesCaptured:            r.protocol.finalMessagesCaptured.Load(),
		TaskPagesFetched:                 r.protocol.taskPagesFetched.Load(),
		HiddenOutputsIgnored:             r.protocol.hiddenOutputsIgnored.Load(),
		IncompletePointersObserved:       r.protocol.incompletePointersObserved.Load(),
		AllSourcesExhaustedWithoutOutput: r.protocol.allSourcesExhaustedWithoutOutput.Load(),
		TaskDiagnostics: ChatGPTWebImageTaskDiagnosticsSnapshot{
			EmptyPages:               r.protocol.taskPagesEmpty.Load(),
			UnrecognizedPages:        r.protocol.taskPagesUnrecognized.Load(),
			ParseErrors:              r.protocol.taskPageParseErrors.Load(),
			Records:                  r.protocol.taskRecords.Load(),
			InvalidRecords:           r.protocol.taskInvalidRecords.Load(),
			ImageRecords:             r.protocol.taskImageRecords.Load(),
			MatchedRecords:           r.protocol.taskMatchedRecords.Load(),
			OtherConversationRecords: r.protocol.taskOtherConversationRecords.Load(),
			IdentityMismatchRecords:  r.protocol.taskIdentityMismatchRecords.Load(),
			MissingTaskIDRecords:     r.protocol.taskMissingIDRecords.Load(),
			MissingResponseIDRecords: r.protocol.taskMissingResponseIDRecords.Load(),
		},
	}
}

func (r *ImageResources) ObserveTaskPage(state ChatGPTWebImageTaskState, err error) {
	if err != nil {
		r.protocol.taskPageParseErrors.Add(1)
		return
	}
	diagnostics := state.Diagnostics
	if !diagnostics.Recognized {
		r.protocol.taskPagesUnrecognized.Add(1)
		return
	}
	if diagnostics.Records == 0 {
		r.protocol.taskPagesEmpty.Add(1)
	}
	r.protocol.taskRecords.Add(uint64(diagnostics.Records))
	r.protocol.taskInvalidRecords.Add(uint64(diagnostics.InvalidRecords))
	r.protocol.taskImageRecords.Add(uint64(diagnostics.ImageRecords))
	r.protocol.taskMatchedRecords.Add(uint64(diagnostics.MatchedRecords))
	r.protocol.taskOtherConversationRecords.Add(uint64(diagnostics.OtherConversationRecords))
	r.protocol.taskIdentityMismatchRecords.Add(uint64(diagnostics.IdentityMismatchRecords))
	r.protocol.taskMissingIDRecords.Add(uint64(diagnostics.MissingTaskIDRecords))
	r.protocol.taskMissingResponseIDRecords.Add(uint64(diagnostics.MissingResponseIDRecords))
}

func (r *ImageResources) ObserveAccumulator(accumulator *ChatGPTWebImageAccumulator) {
	if accumulator == nil {
		return
	}
	if accumulator.FinalMessageSeen {
		r.protocol.finalMessagesCaptured.Add(1)
	}
	if accumulator.HiddenOutputSeen {
		r.protocol.hiddenOutputsIgnored.Add(1)
	}
	if accumulator.IncompleteOutputSeen {
		r.protocol.incompletePointersObserved.Add(1)
	}
}

// ChatGPTWebImagePollRuntimeSnapshot contains only aggregate poll-slot data.
type ChatGPTWebImagePollRuntimeSnapshot struct {
	Limit            int    `json:"limit"`
	QueueLimit       int    `json:"queue_limit"`
	Active           int64  `json:"active"`
	Queued           int64  `json:"queued"`
	PeakActive       int64  `json:"peak_active"`
	PeakQueued       int64  `json:"peak_queued"`
	Shrinking        bool   `json:"shrinking"`
	AcquireAttempts  uint64 `json:"acquire_attempts"`
	Acquired         uint64 `json:"acquired"`
	ImmediateRejects uint64 `json:"immediate_rejects"`
	QueueRejects     uint64 `json:"queue_rejects"`
	TimedOut         uint64 `json:"timed_out"`
	Canceled         uint64 `json:"canceled"`
	TotalWaitNanos   uint64 `json:"total_wait_nanos"`
	MaxWaitNanos     uint64 `json:"max_wait_nanos"`
}

// PollSnapshot returns the current poll-slot metrics.
func (r *ImageResources) PollSnapshot() ChatGPTWebImagePollRuntimeSnapshot {
	admission := r.Admissions.PollSnapshot()
	return ChatGPTWebImagePollRuntimeSnapshot{
		Limit:            admission.Limit,
		QueueLimit:       admission.QueueLimit,
		Active:           int64(admission.Active),
		Queued:           int64(admission.Queued),
		PeakActive:       int64(admission.PeakActive),
		PeakQueued:       int64(admission.PeakQueued),
		Shrinking:        admission.Shrinking,
		AcquireAttempts:  r.poll.attempts.Load(),
		Acquired:         r.poll.acquired.Load(),
		ImmediateRejects: admission.ImmediateRejects,
		QueueRejects:     admission.QueueRejects,
		TimedOut:         admission.TimedOut,
		Canceled:         admission.Canceled,
		TotalWaitNanos:   uint64(max(admission.TotalWait.Nanoseconds(), int64(0))),
		MaxWaitNanos:     uint64(max(admission.MaxWait.Nanoseconds(), int64(0))),
	}
}

func (r *ImageResources) AcquirePoll(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	r.poll.attempts.Add(1)
	release, err := r.Admissions.AcquirePoll(ctx)
	core.ObserveRequestPhaseContext(ctx, core.ImagePhasePollSlotWait, started)
	if err != nil {
		return nil, err
	}
	r.poll.acquired.Add(1)
	return release, nil
}

func (r *ImageResources) ObserveTaskID() {
	if r != nil {
		r.protocol.taskIDsObserved.Add(1)
	}
}

func (r *ImageResources) StartExactStream() {
	if r != nil {
		r.protocol.exactStreamsStarted.Add(1)
	}
}

func (r *ImageResources) CompleteExactStream() {
	if r != nil {
		r.protocol.exactStreamsCompleted.Add(1)
	}
}

func (r *ImageResources) RecordTaskPage() {
	if r != nil {
		r.protocol.taskPagesFetched.Add(1)
	}
}

func (r *ImageResources) RecordExactFallback() {
	if r != nil {
		r.protocol.exactStreamFallbacks.Add(1)
	}
}

func (r *ImageResources) RecordMissingOutput() {
	if r != nil {
		r.protocol.allSourcesExhaustedWithoutOutput.Add(1)
	}
}
