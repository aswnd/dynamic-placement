// stale-invoke contains experiment-only commands that call identity-protected
// internal node RPCs. It captures and replays stale placement evidence and can
// issue an explicit relocation to the current owner.
package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	nodev1 "prototype/api/node/v1"
	"prototype/internal/etcdmodel"
	"prototype/internal/grpcidentity"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

const defaultTimeout = 10 * time.Second

func main() {
	if len(os.Args) < 2 {
		fatalf("usage: stale-invoke <capture|invoke> [flags]")
	}
	var err error
	switch os.Args[1] {
	case "capture":
		err = capture(os.Args[2:])
	case "invoke":
		err = invoke(os.Args[2:])
	case "relocate":
		err = relocate(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q (want capture, invoke, or relocate)", os.Args[1])
	}
	if err != nil {
		fatalf("%v", err)
	}
}

func relocate(arguments []string) error {
	flags := flag.NewFlagSet("relocate", flag.ContinueOnError)
	target := flags.String("target", "", "source node gRPC address")
	targetIdentity := flags.String("target-identity", "", "source runtime ID")
	objectKind := flags.String("object-kind", "", "object kind")
	objectID := flags.Uint64("object-id", 0, "object ID")
	targetCluster := flags.String("target-cluster", "", "destination cluster ID")
	timeout := flags.Duration("timeout", 2*time.Minute, "relocation command timeout")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	for name, value := range map[string]string{
		"target": *target, "target-identity": *targetIdentity,
		"object-kind": *objectKind, "target-cluster": *targetCluster,
	} {
		if value == "" {
			return fmt.Errorf("--%s is required", name)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	connection, err := grpcidentity.NewConnection(
		*target,
		grpcidentity.Node(*targetIdentity),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("connect to source runtime: %w", err)
	}
	defer connection.Close()
	_, err = nodev1.NewNodeServiceClient(connection).InternalRelocate(ctx, &nodev1.InternalRelocateRequest{
		ObjectKind:      *objectKind,
		ObjectId:        *objectID,
		TargetClusterId: *targetCluster,
	})
	if err != nil {
		return fmt.Errorf("InternalRelocate: %w", err)
	}
	return nil
}

func capture(arguments []string) error {
	flags := flag.NewFlagSet("capture", flag.ContinueOnError)
	etcdEndpoints := flags.String("etcd-endpoints", "etcd:2379", "comma-separated etcd endpoints")
	objectKind := flags.String("object-kind", "", "object kind")
	objectID := flags.Uint64("object-id", 0, "object ID")
	output := flags.String("output", "-", "placement JSON output path, or - for stdout")
	timeout := flags.Duration("timeout", defaultTimeout, "capture timeout")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if *objectKind == "" {
		return errors.New("--object-kind is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   splitNonempty(*etcdEndpoints),
		DialTimeout: min(*timeout, 5*time.Second),
	})
	if err != nil {
		return fmt.Errorf("connect to etcd: %w", err)
	}
	defer client.Close()

	placement, err := capturePlacement(ctx, client, *objectKind, *objectID)
	if err != nil {
		return err
	}
	encoded, err := protojson.MarshalOptions{Indent: "  "}.Marshal(placement)
	if err != nil {
		return fmt.Errorf("encode placement: %w", err)
	}
	encoded = append(encoded, '\n')
	if *output == "-" {
		_, err = os.Stdout.Write(encoded)
		return err
	}
	if err := os.WriteFile(*output, encoded, 0o600); err != nil {
		return fmt.Errorf("write placement: %w", err)
	}
	return nil
}

func capturePlacement(ctx context.Context, client *clientv3.Client, objectKind string, objectID uint64) (*nodev1.Placement, error) {
	placementKey := etcdmodel.PlacementKey(objectKind, objectID)
	for attempts := 0; attempts < 3; attempts++ {
		placements, err := client.Get(ctx, placementKey)
		if err != nil {
			return nil, fmt.Errorf("read placement: %w", err)
		}
		if len(placements.Kvs) != 1 {
			return nil, errors.New("placement does not exist")
		}
		placementKV := placements.Kvs[0]
		record, err := etcdmodel.DecodePlacementRecord(placementKV)
		if err != nil {
			return nil, fmt.Errorf("decode placement: %w", err)
		}
		runtimeKey := etcdmodel.RuntimeKey(record.ClusterID, record.RuntimeID)
		epochKey := etcdmodel.ObjectEpochKey(objectKind, objectID, record.ObjectEpoch)
		response, err := client.Txn(ctx).Then(
			clientv3.OpGet(placementKey),
			clientv3.OpGet(runtimeKey),
			clientv3.OpGet(epochKey),
		).Commit()
		if err != nil {
			return nil, fmt.Errorf("read placement snapshot: %w", err)
		}
		current := response.Responses[0].GetResponseRange().Kvs
		runtimes := response.Responses[1].GetResponseRange().Kvs
		epochs := response.Responses[2].GetResponseRange().Kvs
		if len(current) != 1 || current[0].ModRevision != placementKV.ModRevision || current[0].Lease != placementKV.Lease {
			continue
		}
		if len(runtimes) != 1 || runtimes[0].Lease != placementKV.Lease || len(epochs) != 1 {
			return nil, errors.New("placement runtime or epoch is no longer live")
		}
		runtimeRecord, err := etcdmodel.DecodeRuntimeRecord(runtimes[0].Value)
		if err != nil {
			return nil, fmt.Errorf("decode runtime: %w", err)
		}
		epochRecord, err := etcdmodel.DecodeObjectEpochRecord(epochs[0])
		if err != nil {
			return nil, fmt.Errorf("decode object epoch: %w", err)
		}
		if epochRecord.RuntimeID != record.RuntimeID || epochRecord.RuntimeLeaseID != placementKV.Lease ||
			epochRecord.ClusterID != record.ClusterID {
			return nil, errors.New("placement and object epoch assignments disagree")
		}
		lease, err := client.TimeToLive(ctx, clientv3.LeaseID(placementKV.Lease))
		if err != nil || lease.TTL <= 0 {
			return nil, errors.New("placement lease is no longer live")
		}
		return &nodev1.Placement{
			RuntimeId:                 record.RuntimeID,
			ObjectEpoch:               record.ObjectEpoch,
			LeaseId:                   placementKV.Lease,
			ClusterId:                 record.ClusterID,
			RuntimeAddress:            runtimeRecord.RuntimeAddress,
			RecoverySourceObjectEpoch: epochRecord.RecoverySourceObjectEpoch,
			RecoverySourceClusterId:   epochRecord.RecoverySourceClusterID,
			ObjectKind:                objectKind,
			ObjectId:                  objectID,
			LeaseTtlSeconds:           lease.TTL,
		}, nil
	}
	return nil, errors.New("placement changed repeatedly while it was captured")
}

func invoke(arguments []string) error {
	flags := flag.NewFlagSet("invoke", flag.ContinueOnError)
	placementPath := flags.String("placement", "", "captured placement JSON file")
	target := flags.String("target", "", "gRPC target override (defaults to captured runtime_address)")
	method := flags.String("method", "get", "object method")
	payloadText := flags.String("payload", "", "UTF-8 request payload")
	payloadBase64 := flags.String("payload-base64", "", "base64 request payload")
	originCluster := flags.String("origin-cluster", "test", "origin cluster ID")
	requestIDHex := flags.String("request-id", "", "32 hexadecimal characters; random when omitted")
	expectCode := flags.String("expect-code", "", "expected gRPC code, for example Aborted")
	timeout := flags.Duration("timeout", defaultTimeout, "invocation timeout")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if *placementPath == "" {
		return errors.New("--placement is required")
	}
	if *payloadText != "" && *payloadBase64 != "" {
		return errors.New("use only one of --payload or --payload-base64")
	}
	encoded, err := os.ReadFile(*placementPath)
	if err != nil {
		return fmt.Errorf("read placement: %w", err)
	}
	placement := &nodev1.Placement{}
	if err := protojson.Unmarshal(encoded, placement); err != nil {
		return fmt.Errorf("decode placement: %w", err)
	}
	payload := []byte(*payloadText)
	if *payloadBase64 != "" {
		payload, err = base64.StdEncoding.DecodeString(*payloadBase64)
		if err != nil {
			return fmt.Errorf("decode payload: %w", err)
		}
	}
	requestID, err := requestID(*requestIDHex)
	if err != nil {
		return err
	}
	destination := placement.GetRuntimeAddress()
	if *target != "" {
		destination = *target
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	connection, err := grpcidentity.NewConnection(destination, grpcidentity.Node(placement.GetRuntimeId()),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect to captured runtime: %w", err)
	}
	defer connection.Close()
	response, invokeErr := nodev1.NewNodeServiceClient(connection).InternalInvoke(ctx, &nodev1.InternalInvokeRequest{
		Placement:       placement,
		Method:          *method,
		Payload:         payload,
		OriginClusterId: *originCluster,
		RequestId:       requestID,
	})
	code := status.Code(invokeErr)
	result := struct {
		Code      string `json:"code"`
		Message   string `json:"message,omitempty"`
		Payload   string `json:"payload_base64,omitempty"`
		RequestID string `json:"request_id"`
	}{Code: code.String(), RequestID: hex.EncodeToString(requestID)}
	if invokeErr != nil {
		result.Message = status.Convert(invokeErr).Message()
	} else {
		result.Payload = base64.StdEncoding.EncodeToString(response.GetPayload())
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	if *expectCode != "" {
		if !strings.EqualFold(*expectCode, code.String()) {
			return fmt.Errorf("gRPC code = %s, want %s", code, *expectCode)
		}
		return nil
	}
	if invokeErr != nil {
		return fmt.Errorf("InternalInvoke: %w", invokeErr)
	}
	return nil
}

func requestID(value string) ([]byte, error) {
	if value == "" {
		result := make([]byte, 16)
		if _, err := rand.Read(result); err != nil {
			return nil, fmt.Errorf("generate request ID: %w", err)
		}
		return result, nil
	}
	result, err := hex.DecodeString(value)
	if err != nil || len(result) != 16 {
		return nil, errors.New("--request-id must contain 32 hexadecimal characters")
	}
	return result, nil
}

func splitNonempty(value string) []string {
	var result []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			result = append(result, part)
		}
	}
	return result
}

func fatalf(format string, values ...any) {
	fmt.Fprintf(os.Stderr, "stale-invoke: "+format+"\n", values...)
	os.Exit(2)
}
