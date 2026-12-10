package customobjects

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"testing"

	objectsdk "prototype/internal/object_sdk"
	"prototype/internal/object_sdk/storage"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBenchmarkConfigureWriteRecoverAndAudit(t *testing.T) {
	state := storage.NewInMemoryStorage()
	object := NewBenchmark("benchmark", 42)
	if err := object.Init(context.Background(), state); err != nil {
		t.Fatal(err)
	}

	configured := benchmarkCall(t, object, state, "configure", []byte(`{"version":2,"initial_state_bytes":1048593}`))
	if !configured.Configured || !configured.ConfigurationApplied ||
		configured.InitialStateBytes != 1048593 || configured.OperationCount != 0 {
		t.Fatalf("configure response = %+v", configured)
	}
	state.GetChangesAndReset()
	idempotent := benchmarkCall(t, object, state, "configure", []byte(`{"version":2,"initial_state_bytes":1048593}`))
	if idempotent.ConfigurationApplied {
		t.Fatalf("idempotent configuration was reported as newly applied: %+v", idempotent)
	}
	if batch := state.GetChangesAndReset(); !batch.Noop {
		t.Fatalf("idempotent configuration produced changes: %+v", batch)
	}
	if _, err := object.Handle(context.Background(), state, "configure", []byte(`{"version":2,"initial_state_bytes":1}`)); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting configuration code = %s, want %s", status.Code(err), codes.AlreadyExists)
	}

	operationID, _ := hex.DecodeString("00112233445566778899aabbccddeeff")
	payload := append([]byte{benchmarkWriteVersion}, operationID...)
	payload = append(payload, []byte("mutation-one")...)
	written := benchmarkCall(t, object, state, "write", payload)
	if written.ConfigurationApplied || !written.Applied || written.OperationID != hex.EncodeToString(operationID) ||
		written.OperationCount != 1 || written.OperationSequence != 1 ||
		written.PreviousOperationDigest != zeroBenchmarkDigest() ||
		written.OperationResultDigest != written.OperationDigest ||
		written.MutationBytes != uint64(len("mutation-one")) {
		t.Fatalf("write response = %+v", written)
	}
	state.GetChangesAndReset()

	duplicate := benchmarkCall(t, object, state, "write", payload)
	if duplicate.Applied || duplicate.OperationCount != 1 || duplicate.OperationSequence != 1 ||
		duplicate.OperationResultDigest != written.OperationResultDigest {
		t.Fatalf("duplicate response = %+v", duplicate)
	}
	if batch := state.GetChangesAndReset(); !batch.Noop {
		t.Fatalf("duplicate write produced changes: %+v", batch)
	}
	secondID, _ := hex.DecodeString("102132435465768798a9bacbdcedfe0f")
	secondPayload := append([]byte{benchmarkWriteVersion}, secondID...)
	secondPayload = append(secondPayload, []byte("mutation-two")...)
	second := benchmarkCall(t, object, state, "write", secondPayload)
	if second.OperationSequence != 2 || second.PreviousOperationDigest != written.OperationResultDigest ||
		second.OperationResultDigest == written.OperationResultDigest {
		t.Fatalf("second write did not extend the first write: %+v", second)
	}
	state.GetChangesAndReset()

	recovered := NewBenchmark("benchmark", 42)
	if err := recovered.Init(context.Background(), state); err != nil {
		t.Fatalf("recover benchmark: %v", err)
	}
	audit := benchmarkCall(t, recovered, state, "audit", nil)
	if audit.StateValid == nil || !*audit.StateValid ||
		audit.ActualInitialStateBytes == nil || *audit.ActualInitialStateBytes != 1048593 ||
		audit.ActualOperationCount == nil || *audit.ActualOperationCount != 2 ||
		audit.ActualOperationDigest != second.OperationResultDigest {
		t.Fatalf("audit response = %+v", audit)
	}
}

func TestBenchmarkRejectsConflictingDuplicateAndReportsMembership(t *testing.T) {
	state := storage.NewInMemoryStorage()
	object := NewBenchmark("benchmark", 7)
	benchmarkCall(t, object, state, "configure", []byte(`{"version":2,"initial_state_bytes":0}`))
	state.GetChangesAndReset()

	operationID, _ := hex.DecodeString("ffeeddccbbaa99887766554433221100")
	payload := append([]byte{benchmarkWriteVersion}, operationID...)
	payload = append(payload, 'a')
	benchmarkCall(t, object, state, "write", payload)
	state.GetChangesAndReset()

	conflict := append([]byte{benchmarkWriteVersion}, operationID...)
	conflict = append(conflict, 'b')
	if _, err := object.Handle(context.Background(), state, "write", conflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting write code = %s, want %s", status.Code(err), codes.AlreadyExists)
	}

	request, _ := json.Marshal(benchmarkContainsRequest{OperationIDs: []string{
		hex.EncodeToString(operationID),
		"00000000000000000000000000000000",
	}})
	encoded, err := object.Handle(context.Background(), state, "contains", request)
	if err != nil {
		t.Fatal(err)
	}
	var response benchmarkContainsResponse
	if err := json.Unmarshal(encoded, &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Present) != 2 || !response.Present[0] || response.Present[1] {
		t.Fatalf("contains response = %+v", response)
	}
}

func TestBenchmarkRequiresConfiguration(t *testing.T) {
	object := NewBenchmark("benchmark", 1)
	_, err := object.Handle(context.Background(), storage.NewInMemoryStorage(), "read", nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("read before configure code = %s, want %s", status.Code(err), codes.InvalidArgument)
	}
}

func benchmarkCall(
	t *testing.T,
	object objectsdk.ObjectImpl,
	state objectsdk.Storage,
	method string,
	payload []byte,
) benchmarkResponse {
	t.Helper()
	encoded, err := object.Handle(context.Background(), state, method, payload)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	var response benchmarkResponse
	if err := json.Unmarshal(encoded, &response); err != nil {
		t.Fatalf("decode %s response: %v", method, err)
	}
	return response
}
