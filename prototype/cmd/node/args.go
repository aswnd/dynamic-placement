package main

import (
	"flag"
	"fmt"
	"math"
	"net/url"
	"strings"

	"prototype/internal/failpoint"
	"prototype/internal/validation"
	"prototype/node/incarnation"
	"prototype/node/incarnation/relocationpolicy"
)

type Args struct {
	EtcdEndpoints        []string
	GRPCAddress          string
	RuntimeID            string
	NodeAddress          string
	ClusterID            string
	RelocationMode       incarnation.RelocationMode
	PlacementPolicy      relocationpolicy.Mode
	MovementPricing      relocationpolicy.MovementPricing
	ForecastURL          string
	ClusterDatabaseURLs  map[string]string
	ObjectStoreEndpoint  string
	ObjectStoreRegion    string
	ObjectStoreBucket    string
	ObjectStoreAccessKey string
	ObjectStoreSecretKey string
	Failpoints           string
	FailpointStateDir    string
}

func parseArgs(arguments []string) (Args, error) {
	var args Args
	var clusterDatabaseURLs string
	var etcdEndpoints string
	var relocationMode string
	var placementPolicy string
	var movementPricing string
	flags := flag.NewFlagSet("node", flag.ContinueOnError)

	flags.StringVar(&etcdEndpoints, "etcd-endpoints", "localhost:2379", "comma-separated etcd endpoints")
	flags.StringVar(&args.GRPCAddress, "grpc-address", ":9090", "gRPC listen address")

	flags.StringVar(&args.RuntimeID, "runtime-id", "", "stable runtime ID")
	flags.StringVar(&args.NodeAddress, "node-address", "localhost:9090", "node gRPC address advertised through etcd")
	flags.StringVar(&args.ClusterID, "cluster-id", "", "node cluster ID")
	flags.StringVar(&relocationMode, "relocation-mode", string(incarnation.RelocationModePrecopy), "relocation mechanism: release-then-assign, release-then-assign-eager, or precopy")
	flags.StringVar(&placementPolicy, "placement-policy", string(relocationpolicy.ModeReactive), "placement policy: static, reactive, or proactive")
	flags.StringVar(&movementPricing, "movement-pricing", string(relocationpolicy.PricingDemandWeighted), "reactive/proactive cutover pricing: free or demand-weighted")
	flags.StringVar(&args.ForecastURL, "forecast-url", "", "HTTP base URL of the forecast service (required for proactive policy)")
	flags.StringVar(&clusterDatabaseURLs, "cluster-database-urls", "", "comma-separated PostgreSQL URLs (cluster-id=url)")
	flags.StringVar(&args.ObjectStoreEndpoint, "object-store-endpoint", "http://localhost:3900", "S3-compatible object storage endpoint")
	flags.StringVar(&args.ObjectStoreRegion, "object-store-region", "garage", "object storage region")
	flags.StringVar(&args.ObjectStoreBucket, "object-store-bucket", "object-frames", "object storage bucket")
	flags.StringVar(&args.ObjectStoreAccessKey, "object-store-access-key", "", "object storage access key")
	flags.StringVar(&args.ObjectStoreSecretKey, "object-store-secret-key", "", "object storage secret key")
	flags.StringVar(&args.Failpoints, "failpoints", "", "comma-separated deterministic failpoints, optionally name@hit-count")
	flags.StringVar(&args.FailpointStateDir, "failpoint-state-dir", "/tmp/prototype-failpoints", "directory for one-shot failpoint markers")

	if err := flags.Parse(arguments); err != nil {
		return Args{}, err
	}

	for _, endpoint := range strings.Split(etcdEndpoints, ",") {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint == "" {
			continue
		}
		endpoint, err := validation.ValidateAddress(endpoint, true)
		if err != nil {
			return Args{}, fmt.Errorf("--etcd-endpoints: %w", err)
		}
		args.EtcdEndpoints = append(args.EtcdEndpoints, endpoint)
	}
	if len(args.EtcdEndpoints) == 0 {
		return Args{}, fmt.Errorf("--etcd-endpoints must contain at least one endpoint")
	}

	grpcAddress, err := validation.ValidateAddress(args.GRPCAddress, false)
	if err != nil {
		return Args{}, fmt.Errorf("--%s: %w", "grpc-address", err)
	}
	args.GRPCAddress = grpcAddress

	runtimeID, err := validation.ValidateRuntimeID(args.RuntimeID)
	if err != nil {
		return Args{}, fmt.Errorf("--runtime-id: %w", err)
	}
	args.RuntimeID = runtimeID

	nodeAddress, err := validation.ValidateGRPCAddress(args.NodeAddress)
	if err != nil {
		return Args{}, fmt.Errorf("--%s: %w", "node-address", err)
	}
	args.NodeAddress = nodeAddress

	clusterID, err := validation.ValidateClusterID(args.ClusterID)
	if err != nil {
		return Args{}, fmt.Errorf("--cluster-id: %w", err)
	}
	args.ClusterID = clusterID
	args.RelocationMode, err = incarnation.ParseRelocationMode(relocationMode)
	if err != nil {
		return Args{}, fmt.Errorf("--relocation-mode: %w", err)
	}
	args.PlacementPolicy, err = relocationpolicy.ParseMode(placementPolicy)
	if err != nil {
		return Args{}, fmt.Errorf("--placement-policy: %w", err)
	}
	args.MovementPricing, err = relocationpolicy.ParseMovementPricing(movementPricing)
	if err != nil {
		return Args{}, fmt.Errorf("--movement-pricing: %w", err)
	}
	if args.PlacementPolicy == relocationpolicy.ModeProactive {
		forecastURL, parseErr := url.ParseRequestURI(args.ForecastURL)
		if parseErr != nil || (forecastURL.Scheme != "http" && forecastURL.Scheme != "https") || forecastURL.Host == "" {
			return Args{}, fmt.Errorf("--forecast-url must be an HTTP(S) URL for proactive policy")
		}
	}
	args.ClusterDatabaseURLs = make(map[string]string)
	if clusterDatabaseURLs != "" {
		for _, entry := range strings.Split(clusterDatabaseURLs, ",") {
			parts := strings.SplitN(entry, "=", 2)
			if len(parts) != 2 {
				return Args{}, fmt.Errorf("--cluster-database-urls: invalid entry %q", entry)
			}
			cluster, err := validation.ValidateClusterID(parts[0])
			if err != nil {
				return Args{}, fmt.Errorf("--cluster-database-urls: invalid cluster %q", parts[0])
			}
			if _, exists := args.ClusterDatabaseURLs[cluster]; exists {
				return Args{}, fmt.Errorf("--cluster-database-urls: duplicate cluster %q", cluster)
			}
			parsed, err := url.ParseRequestURI(parts[1])
			if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
				return Args{}, fmt.Errorf("--cluster-database-urls: invalid PostgreSQL URL for %q", cluster)
			}
			args.ClusterDatabaseURLs[cluster] = parts[1]
		}
	}
	if _, exists := args.ClusterDatabaseURLs[args.ClusterID]; !exists {
		return Args{}, fmt.Errorf("--cluster-database-urls: no PostgreSQL URL for node cluster %q", args.ClusterID)
	}
	objectStoreEndpoint, err := url.ParseRequestURI(args.ObjectStoreEndpoint)
	if err != nil || (objectStoreEndpoint.Scheme != "http" && objectStoreEndpoint.Scheme != "https") || objectStoreEndpoint.Host == "" {
		return Args{}, fmt.Errorf("--object-store-endpoint must be an HTTP(S) URL")
	}
	if args.ObjectStoreRegion == "" || args.ObjectStoreBucket == "" || args.ObjectStoreAccessKey == "" || args.ObjectStoreSecretKey == "" {
		return Args{}, fmt.Errorf("object store region, bucket, access key, and secret key are required")
	}
	if err := failpoint.Validate(args.Failpoints); err != nil {
		return Args{}, fmt.Errorf("--failpoints: %w", err)
	}
	if args.Failpoints != "" && args.FailpointStateDir == "" {
		return Args{}, fmt.Errorf("--failpoint-state-dir is required when failpoints are configured")
	}

	return args, nil
}

func positiveFinite(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}
