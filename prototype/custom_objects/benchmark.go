package customobjects

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	objectsdk "prototype/internal/object_sdk"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	benchmarkVersion      = 2
	benchmarkWriteVersion = 1
	benchmarkOperationID  = 16
	benchmarkInitialChunk = 1 << 20
	benchmarkRecordHeader = 1 + 8 + sha256.Size + sha256.Size

	benchmarkConfigKey       = "benchmark/config"
	benchmarkStatsKey        = "benchmark/stats"
	benchmarkInitialPrefix   = "benchmark/initial/"
	benchmarkOperationPrefix = "benchmark/operations/"
)

type benchmarkConfig struct {
	Version           int    `json:"version"`
	InitialStateBytes uint64 `json:"initial_state_bytes"`
	InitialDigest     string `json:"initial_digest"`
}

type benchmarkStats struct {
	Version            int    `json:"version"`
	OperationCount     uint64 `json:"operation_count"`
	MutationBytes      uint64 `json:"mutation_bytes"`
	OperationDigestHex string `json:"operation_digest"`
}

type benchmarkResponse struct {
	Version                 int      `json:"version"`
	Configured              bool     `json:"configured"`
	ConfigurationApplied    bool     `json:"configuration_applied,omitempty"`
	Applied                 bool     `json:"applied,omitempty"`
	OperationID             string   `json:"operation_id,omitempty"`
	InitialStateBytes       uint64   `json:"initial_state_bytes"`
	OperationCount          uint64   `json:"operation_count"`
	MutationBytes           uint64   `json:"mutation_bytes"`
	OperationDigest         string   `json:"operation_digest"`
	OperationSequence       uint64   `json:"operation_sequence,omitempty"`
	PreviousOperationDigest string   `json:"previous_operation_digest,omitempty"`
	OperationResultDigest   string   `json:"operation_result_digest,omitempty"`
	StateValid              *bool    `json:"state_valid,omitempty"`
	ActualInitialStateBytes *uint64  `json:"actual_initial_state_bytes,omitempty"`
	ActualOperationCount    *uint64  `json:"actual_operation_count,omitempty"`
	ActualMutationBytes     *uint64  `json:"actual_mutation_bytes,omitempty"`
	ActualOperationDigest   string   `json:"actual_operation_digest,omitempty"`
	Problems                []string `json:"problems,omitempty"`
}

type benchmarkContainsRequest struct {
	OperationIDs []string `json:"operation_ids"`
}

type benchmarkContainsResponse struct {
	Version      int      `json:"version"`
	OperationIDs []string `json:"operation_ids"`
	Present      []bool   `json:"present"`
}

type Benchmark struct {
	kind string
	id   uint64
}

type benchmarkOperationRecord struct {
	Sequence       uint64
	PreviousDigest [sha256.Size]byte
	ResultDigest   [sha256.Size]byte
	Mutation       []byte
}

func NewBenchmark(kind string, id uint64) objectsdk.ObjectImpl {
	return &Benchmark{kind: kind, id: id}
}

func (b *Benchmark) Init(ctx context.Context, storage objectsdk.Storage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	configValue, hasConfig := storage.Get(benchmarkConfigKey)
	statsValue, hasStats := storage.Get(benchmarkStatsKey)
	if hasConfig != hasStats {
		return errorsForCorruptBenchmarkState("configuration and statistics disagree")
	}
	if !hasConfig {
		return nil
	}
	if _, err := decodeBenchmarkConfig(configValue); err != nil {
		return err
	}
	_, err := decodeBenchmarkStats(statsValue)
	return err
}

func (b *Benchmark) Handle(
	ctx context.Context,
	storage objectsdk.Storage,
	method string,
	payload []byte,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch method {
	case "configure":
		return b.configure(ctx, storage, payload)
	case "write":
		return b.write(storage, payload)
	case "read":
		return b.read(storage)
	case "contains":
		return b.contains(storage, payload)
	case "audit":
		return b.audit(ctx, storage)
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown benchmark method %q", method)
	}
}

func (b *Benchmark) configure(
	ctx context.Context,
	storage objectsdk.Storage,
	payload []byte,
) ([]byte, error) {
	var requested struct {
		Version           int    `json:"version"`
		InitialStateBytes uint64 `json:"initial_state_bytes"`
	}
	if err := json.Unmarshal(payload, &requested); err != nil {
		return nil, status.Error(codes.InvalidArgument, "decode benchmark configuration")
	}
	if requested.Version != benchmarkVersion {
		return nil, status.Errorf(codes.InvalidArgument, "benchmark configuration version must be %d", benchmarkVersion)
	}

	if _, ok := storage.Get(benchmarkConfigKey); ok {
		config, stats, err := loadBenchmarkState(storage)
		if err != nil {
			return nil, err
		}
		if config.InitialStateBytes != requested.InitialStateBytes {
			return nil, status.Errorf(codes.AlreadyExists,
				"benchmark object is configured with %d initial bytes", config.InitialStateBytes)
		}
		return encodeBenchmarkResponse(config, stats, false, false, "", nil)
	}
	if _, ok := storage.Get(benchmarkStatsKey); ok {
		return nil, errorsForCorruptBenchmarkState("statistics exist without configuration")
	}
	if requested.InitialStateBytes > uint64(^uint(0)>>1) {
		return nil, status.Error(codes.InvalidArgument, "initial state is too large for this runtime")
	}

	digest := sha256.New()
	remaining := requested.InitialStateBytes
	for chunkIndex := uint64(0); remaining > 0; chunkIndex++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		size := min(remaining, uint64(benchmarkInitialChunk))
		value := benchmarkBytes(b.kind, b.id, chunkIndex, int(size))
		_, _ = digest.Write(value)
		storage.Put(benchmarkInitialKey(chunkIndex), value)
		remaining -= size
	}
	config := benchmarkConfig{
		Version:           benchmarkVersion,
		InitialStateBytes: requested.InitialStateBytes,
		InitialDigest:     hex.EncodeToString(digest.Sum(nil)),
	}
	stats := benchmarkStats{
		Version:            benchmarkVersion,
		OperationDigestHex: zeroBenchmarkDigest(),
	}
	configValue, _ := json.Marshal(config)
	statsValue, _ := json.Marshal(stats)
	storage.Put(benchmarkConfigKey, configValue)
	storage.Put(benchmarkStatsKey, statsValue)
	return encodeBenchmarkResponse(config, stats, true, false, "", nil)
}

func (b *Benchmark) write(storage objectsdk.Storage, payload []byte) ([]byte, error) {
	config, stats, err := loadBenchmarkState(storage)
	if err != nil {
		return nil, err
	}
	if len(payload) < 1+benchmarkOperationID || payload[0] != benchmarkWriteVersion {
		return nil, status.Errorf(codes.InvalidArgument,
			"benchmark write must contain version %d, a 16-byte operation ID, and mutation bytes",
			benchmarkWriteVersion)
	}
	operationID := payload[1 : 1+benchmarkOperationID]
	mutation := payload[1+benchmarkOperationID:]
	operationIDHex := hex.EncodeToString(operationID)
	operationKey := benchmarkOperationPrefix + operationIDHex
	if existing, ok := storage.Get(operationKey); ok {
		record, err := decodeBenchmarkOperation(existing)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(record.Mutation, mutation) {
			return nil, status.Error(codes.AlreadyExists, "operation ID already contains a different mutation")
		}
		return encodeBenchmarkResponse(config, stats, false, false, operationIDHex, &record)
	}
	if stats.OperationCount == ^uint64(0) || uint64(len(mutation)) > ^uint64(0)-stats.MutationBytes {
		return nil, status.Error(codes.ResourceExhausted, "benchmark statistics overflow")
	}

	previousDigest, err := decodeDigest(stats.OperationDigestHex)
	if err != nil {
		return nil, err
	}
	resultDigest := nextBenchmarkDigest(previousDigest, operationID, mutation)
	record := benchmarkOperationRecord{
		Sequence: stats.OperationCount + 1, PreviousDigest: previousDigest,
		ResultDigest: resultDigest, Mutation: mutation,
	}
	stats.OperationCount++
	stats.MutationBytes += uint64(len(mutation))
	stats.OperationDigestHex = hex.EncodeToString(resultDigest[:])
	statsValue, _ := json.Marshal(stats)
	storage.Put(operationKey, encodeBenchmarkOperation(record))
	storage.Put(benchmarkStatsKey, statsValue)
	return encodeBenchmarkResponse(config, stats, false, true, operationIDHex, &record)
}

func (b *Benchmark) read(storage objectsdk.Storage) ([]byte, error) {
	config, stats, err := loadBenchmarkState(storage)
	if err != nil {
		return nil, err
	}
	return encodeBenchmarkResponse(config, stats, false, false, "", nil)
}

func (b *Benchmark) contains(storage objectsdk.Storage, payload []byte) ([]byte, error) {
	if _, _, err := loadBenchmarkState(storage); err != nil {
		return nil, err
	}
	var request benchmarkContainsRequest
	if err := json.Unmarshal(payload, &request); err != nil {
		return nil, status.Error(codes.InvalidArgument, "decode benchmark membership request")
	}
	response := benchmarkContainsResponse{
		Version:      benchmarkVersion,
		OperationIDs: request.OperationIDs,
		Present:      make([]bool, len(request.OperationIDs)),
	}
	for index, operationID := range request.OperationIDs {
		decoded, err := hex.DecodeString(operationID)
		if err != nil || len(decoded) != benchmarkOperationID {
			return nil, status.Errorf(codes.InvalidArgument, "operation_ids[%d] must be 32 hexadecimal characters", index)
		}
		_, response.Present[index] = storage.Get(benchmarkOperationPrefix + operationID)
	}
	return json.Marshal(response)
}

func (b *Benchmark) audit(ctx context.Context, storage objectsdk.Storage) ([]byte, error) {
	config, stats, err := loadBenchmarkState(storage)
	if err != nil {
		return nil, err
	}
	problems := make([]string, 0)

	initialValues := storage.GetPrefix(benchmarkInitialPrefix)
	initialKeys := sortedKeys(initialValues)
	initialDigest := sha256.New()
	var actualInitialBytes uint64
	for _, key := range initialKeys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value := initialValues[key]
		actualInitialBytes += uint64(len(value))
		_, _ = initialDigest.Write(value)
	}
	if actualInitialBytes != config.InitialStateBytes {
		problems = append(problems, "initial state byte count differs from configuration")
	}
	if hex.EncodeToString(initialDigest.Sum(nil)) != config.InitialDigest {
		problems = append(problems, "initial state digest differs from configuration")
	}

	operationValues := storage.GetPrefix(benchmarkOperationPrefix)
	type identifiedOperation struct {
		id     []byte
		record benchmarkOperationRecord
	}
	operations := make([]identifiedOperation, 0, len(operationValues))
	for _, key := range sortedKeys(operationValues) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		operationIDHex := key[len(benchmarkOperationPrefix):]
		operationID, decodeErr := hex.DecodeString(operationIDHex)
		if decodeErr != nil || len(operationID) != benchmarkOperationID {
			problems = append(problems, "stored operation has an invalid identifier")
			continue
		}
		record, decodeErr := decodeBenchmarkOperation(operationValues[key])
		if decodeErr != nil {
			problems = append(problems, "stored operation record is invalid")
			continue
		}
		operations = append(operations, identifiedOperation{id: operationID, record: record})
	}
	sort.Slice(operations, func(i, j int) bool { return operations[i].record.Sequence < operations[j].record.Sequence })
	var actualOperationDigest [sha256.Size]byte
	var actualMutationBytes uint64
	for index, operation := range operations {
		expectedSequence := uint64(index + 1)
		if operation.record.Sequence != expectedSequence {
			problems = append(problems, "operation sequence is not contiguous")
		}
		if operation.record.PreviousDigest != actualOperationDigest {
			problems = append(problems, "operation chain previous digest differs")
		}
		expectedDigest := nextBenchmarkDigest(actualOperationDigest, operation.id, operation.record.Mutation)
		if operation.record.ResultDigest != expectedDigest {
			problems = append(problems, "operation chain result digest differs")
		}
		actualOperationDigest = expectedDigest
		actualMutationBytes += uint64(len(operation.record.Mutation))
	}
	actualOperationCount := uint64(len(operations))
	actualOperationDigestHex := hex.EncodeToString(actualOperationDigest[:])
	if actualOperationCount != stats.OperationCount {
		problems = append(problems, "operation count differs from statistics")
	}
	if actualMutationBytes != stats.MutationBytes {
		problems = append(problems, "mutation byte count differs from statistics")
	}
	if actualOperationDigestHex != stats.OperationDigestHex {
		problems = append(problems, "operation digest differs from statistics")
	}

	valid := len(problems) == 0
	response := benchmarkResponse{
		Version:                 benchmarkVersion,
		Configured:              true,
		InitialStateBytes:       config.InitialStateBytes,
		OperationCount:          stats.OperationCount,
		MutationBytes:           stats.MutationBytes,
		OperationDigest:         stats.OperationDigestHex,
		StateValid:              &valid,
		ActualInitialStateBytes: &actualInitialBytes,
		ActualOperationCount:    &actualOperationCount,
		ActualMutationBytes:     &actualMutationBytes,
		ActualOperationDigest:   actualOperationDigestHex,
		Problems:                problems,
	}
	return json.Marshal(response)
}

func loadBenchmarkState(storage objectsdk.Storage) (benchmarkConfig, benchmarkStats, error) {
	configValue, hasConfig := storage.Get(benchmarkConfigKey)
	statsValue, hasStats := storage.Get(benchmarkStatsKey)
	if !hasConfig && !hasStats {
		return benchmarkConfig{}, benchmarkStats{}, status.Error(codes.InvalidArgument, "benchmark object is not configured")
	}
	if hasConfig != hasStats {
		return benchmarkConfig{}, benchmarkStats{}, errorsForCorruptBenchmarkState("configuration and statistics disagree")
	}
	config, err := decodeBenchmarkConfig(configValue)
	if err != nil {
		return benchmarkConfig{}, benchmarkStats{}, err
	}
	stats, err := decodeBenchmarkStats(statsValue)
	return config, stats, err
}

func decodeBenchmarkConfig(value []byte) (benchmarkConfig, error) {
	var config benchmarkConfig
	if err := json.Unmarshal(value, &config); err != nil || config.Version != benchmarkVersion {
		return benchmarkConfig{}, errorsForCorruptBenchmarkState("configuration is invalid")
	}
	if digest, err := hex.DecodeString(config.InitialDigest); err != nil || len(digest) != sha256.Size {
		return benchmarkConfig{}, errorsForCorruptBenchmarkState("initial digest is invalid")
	}
	return config, nil
}

func decodeBenchmarkStats(value []byte) (benchmarkStats, error) {
	var stats benchmarkStats
	if err := json.Unmarshal(value, &stats); err != nil || stats.Version != benchmarkVersion {
		return benchmarkStats{}, errorsForCorruptBenchmarkState("statistics are invalid")
	}
	if _, err := decodeDigest(stats.OperationDigestHex); err != nil {
		return benchmarkStats{}, err
	}
	return stats, nil
}

func decodeDigest(value string) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	decoded, err := hex.DecodeString(value)
	if err != nil || len(decoded) != len(digest) {
		return digest, errorsForCorruptBenchmarkState("operation digest is invalid")
	}
	copy(digest[:], decoded)
	return digest, nil
}

func encodeBenchmarkResponse(
	config benchmarkConfig,
	stats benchmarkStats,
	configurationApplied, applied bool,
	operationID string,
	operation *benchmarkOperationRecord,
) ([]byte, error) {
	response := benchmarkResponse{
		Version:              benchmarkVersion,
		Configured:           true,
		ConfigurationApplied: configurationApplied,
		Applied:              applied,
		OperationID:          operationID,
		InitialStateBytes:    config.InitialStateBytes,
		OperationCount:       stats.OperationCount,
		MutationBytes:        stats.MutationBytes,
		OperationDigest:      stats.OperationDigestHex,
	}
	if operation != nil {
		response.OperationSequence = operation.Sequence
		response.PreviousOperationDigest = hex.EncodeToString(operation.PreviousDigest[:])
		response.OperationResultDigest = hex.EncodeToString(operation.ResultDigest[:])
	}
	return json.Marshal(response)
}

func encodeBenchmarkOperation(record benchmarkOperationRecord) []byte {
	value := make([]byte, benchmarkRecordHeader+len(record.Mutation))
	value[0] = benchmarkVersion
	binary.BigEndian.PutUint64(value[1:9], record.Sequence)
	copy(value[9:9+sha256.Size], record.PreviousDigest[:])
	copy(value[9+sha256.Size:benchmarkRecordHeader], record.ResultDigest[:])
	copy(value[benchmarkRecordHeader:], record.Mutation)
	return value
}

func decodeBenchmarkOperation(value []byte) (benchmarkOperationRecord, error) {
	if len(value) < benchmarkRecordHeader || value[0] != benchmarkVersion {
		return benchmarkOperationRecord{}, errorsForCorruptBenchmarkState("operation record is invalid")
	}
	record := benchmarkOperationRecord{Sequence: binary.BigEndian.Uint64(value[1:9])}
	if record.Sequence == 0 {
		return benchmarkOperationRecord{}, errorsForCorruptBenchmarkState("operation sequence is invalid")
	}
	copy(record.PreviousDigest[:], value[9:9+sha256.Size])
	copy(record.ResultDigest[:], value[9+sha256.Size:benchmarkRecordHeader])
	record.Mutation = value[benchmarkRecordHeader:]
	return record, nil
}

func nextBenchmarkDigest(previous [sha256.Size]byte, operationID, mutation []byte) [sha256.Size]byte {
	mutationDigest := sha256.Sum256(mutation)
	value := make([]byte, 0, len(previous)+len(operationID)+len(mutationDigest))
	value = append(value, previous[:]...)
	value = append(value, operationID...)
	value = append(value, mutationDigest[:]...)
	return sha256.Sum256(value)
}

func benchmarkInitialKey(index uint64) string {
	return benchmarkInitialPrefix + fmt.Sprintf("%020d", index)
}

func benchmarkBytes(kind string, objectID, chunkIndex uint64, size int) []byte {
	result := make([]byte, size)
	seed := []byte(kind + ":" + strconv.FormatUint(objectID, 10) + ":" + strconv.FormatUint(chunkIndex, 10))
	for offset, block := 0, uint64(0); offset < len(result); block++ {
		input := make([]byte, len(seed)+8)
		copy(input, seed)
		binary.BigEndian.PutUint64(input[len(seed):], block)
		digest := sha256.Sum256(input)
		offset += copy(result[offset:], digest[:])
	}
	return result
}

func zeroBenchmarkDigest() string {
	return hex.EncodeToString(make([]byte, sha256.Size))
}

func sortedKeys(values map[string][]byte) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func errorsForCorruptBenchmarkState(message string) error {
	return status.Error(codes.DataLoss, "benchmark state is corrupt: "+message)
}
