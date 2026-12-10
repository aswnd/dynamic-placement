package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	nodev1 "prototype/api/node/v1"
	customobjects "prototype/custom_objects"
	"prototype/internal/eventlog"
	"prototype/internal/failpoint"
	"prototype/internal/grpcidentity"
	objectsdk "prototype/internal/object_sdk"
	"prototype/internal/rpctrace"
	"prototype/node"
	"prototype/node/incarnation/activation"
	"prototype/node/incarnation/relocationpolicy"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

const (
	shutdownTimeout = 10 * time.Second
	etcdDialTimeout = 5 * time.Second
)

var objectFactories = map[string]objectsdk.Factory{
	"benchmark": customobjects.NewBenchmark,
	"counter":   customobjects.NewCounter,
}

func main() {
	args, err := parseArgs(os.Args[1:])
	if err != nil {
		log.Fatal(err)
	}
	eventlog.Configure(args.RuntimeID, args.ClusterID, string(args.RelocationMode))
	failpoints, err := failpoint.New(args.Failpoints, args.FailpointStateDir)
	if err != nil {
		log.Fatalf("configure failpoints: %v", err)
	}

	mainCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	etcdClient, err := clientv3.New(clientv3.Config{Endpoints: args.EtcdEndpoints, DialTimeout: etcdDialTimeout})
	if err != nil {
		log.Fatalf("create etcd client: %v", err)
	}
	defer etcdClient.Close()

	postgresConfig, err := pgxpool.ParseConfig(args.ClusterDatabaseURLs[args.ClusterID])
	if err != nil {
		log.Fatalf("parse PostgreSQL configuration: %v", err)
	}
	postgresConfig.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(mainCtx, postgresConfig)
	if err != nil {
		log.Fatalf("create PostgreSQL pool: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(mainCtx); err != nil {
		log.Fatalf("connect to PostgreSQL: %v", err)
	}
	if err := initializePostgres(mainCtx, pool); err != nil {
		log.Fatalf("initialize PostgreSQL: %v", err)
	}

	clusterPools := map[string]*pgxpool.Pool{args.ClusterID: pool}
	for clusterID, databaseURL := range args.ClusterDatabaseURLs {
		if clusterID == args.ClusterID {
			continue
		}
		remoteConfig, err := pgxpool.ParseConfig(databaseURL)
		if err != nil {
			log.Fatalf("parse PostgreSQL configuration for cluster %s: %v", clusterID, err)
		}
		remoteConfig.MaxConns = 4
		remotePool, err := pgxpool.NewWithConfig(mainCtx, remoteConfig)
		if err != nil {
			log.Fatalf("create PostgreSQL pool for cluster %s: %v", clusterID, err)
		}
		defer remotePool.Close()
		clusterPools[clusterID] = remotePool
	}
	awsConfig, err := config.LoadDefaultConfig(mainCtx,
		config.WithRegion(args.ObjectStoreRegion),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(args.ObjectStoreAccessKey, args.ObjectStoreSecretKey, "")))
	if err != nil {
		log.Fatalf("configure object storage client: %v", err)
	}
	objectStore := s3.NewFromConfig(awsConfig, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(args.ObjectStoreEndpoint)
		options.UsePathStyle = true
	})

	node := node.New(
		etcdClient,
		args.RuntimeID,
		args.NodeAddress,
		args.ClusterID,
		args.RelocationMode,
		relocationpolicy.Config{
			Mode:            args.PlacementPolicy,
			MovementPricing: args.MovementPricing,
			Forecaster:      relocationpolicy.NewHTTPForecaster(args.ForecastURL),
			Clusters:        mapKeys(args.ClusterDatabaseURLs),
		},
		activation.Dependencies{
			Etcd:              etcdClient,
			Pool:              pool,
			ClusterPools:      clusterPools,
			ObjectStore:       objectStore,
			ObjectStoreBucket: args.ObjectStoreBucket,
			Failpoints:        failpoints,
		},
		objectFactories,
	)
	identity := grpcidentity.Node(args.RuntimeID)
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(rpctrace.Unary, nodeUnaryServerInterceptor(identity)),
		grpc.StatsHandler(rpctrace.Handler{}),
		grpc.StreamInterceptor(grpcidentity.StreamServerInterceptor(identity)),
		grpc.UnknownServiceHandler(grpcidentity.UnknownServiceHandler(identity)),
	)
	nodev1.RegisterNodeServiceServer(grpcServer, node)
	reflection.Register(grpcServer)

	grpcListener, err := net.Listen("tcp", args.GRPCAddress)
	if err != nil {
		log.Fatalf("listen for gRPC: %v", err)
	}

	nodeCtx, stopNode := context.WithCancel(context.Background())
	nodeFinished := make(chan struct{})
	go func() {
		defer close(nodeFinished)
		node.Run(nodeCtx)
	}()
	serverResult := make(chan error, 1)
	go func() {
		serverResult <- grpcServer.Serve(grpcListener)
	}()

	var serverErr error
	var serverFinished bool
	select {
	case <-mainCtx.Done():
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			grpcServer.GracefulStop()
		}()
		shutdownTimer := time.NewTimer(shutdownTimeout)
		select {
		case <-stopped:
		case <-shutdownTimer.C:
			grpcServer.Stop()
			<-stopped
		}
		shutdownTimer.Stop()
	case serverErr = <-serverResult:
		serverFinished = true
	}
	stopNode()
	<-nodeFinished
	if !serverFinished {
		serverErr = <-serverResult
	}
	if errors.Is(serverErr, grpc.ErrServerStopped) {
		serverErr = nil
	}
	if serverErr != nil {
		log.Fatal(serverErr)
	}
}

func mapKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}

func nodeUnaryServerInterceptor(identity string) grpc.UnaryServerInterceptor {
	verifyIdentity := grpcidentity.UnaryServerInterceptor(identity)
	return func(
		ctx context.Context,
		request any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if info.FullMethod == nodev1.NodeService_Invoke_FullMethodName {
			return handler(ctx, request)
		}
		return verifyIdentity(ctx, request, info, handler)
	}
}
