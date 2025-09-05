package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kroksys/go-grpc-unary-vs-stream/gen/demo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func(ctx context.Context) { <-ctx.Done(); stop() }(ctx)

	logger := slog.Default()
	grpcServer(ctx, logger, &demoServer{})
}

func grpcServer(ctx context.Context, logger *slog.Logger, s *demoServer) {
	const GrpcPort = 7788
	const ShutdownTimeout time.Duration = time.Second * 10
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", GrpcPort))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	srv := grpc.NewServer()

	// help clients make request without knowing the proto schema in advance
	reflection.RegisterV1(srv)
	demo.RegisterDemoServer(srv, s)

	go func() {
		logger.InfoContext(ctx, fmt.Sprintf("grpc server listening on port %d", GrpcPort))
		if err := srv.Serve(lis); err != nil {
			logger.ErrorContext(ctx, "grpc server error", "error", err.Error())
		}
	}()
	<-ctx.Done()

	// grpc server has graceful shutdown but we still want to limit how long takes place
	// so we limit the shutdown time after with server will be focefully stopped.
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		logger.Info("grpc server exiting - successful graceful shutdown")
	case <-time.After(ShutdownTimeout):
		logger.Info("grpc server exiting - force stop grpc serve because of timeout", "timeout", ShutdownTimeout)
		srv.Stop() // Force stop
	}
}

type demoServer struct {
	demo.UnimplementedDemoServer
}

func (demoServer) Query(ctx context.Context, req *demo.QueryRequest) (*demo.QueryResponse, error) {
	return &demo.QueryResponse{RequestId: req.GetRequestId()}, nil
}

func (demoServer) QueryServerStream(req *demo.QueryBulkRequest, stream grpc.ServerStreamingServer[demo.QueryResponse]) error {
	for i := 0; i < len(req.GetSourceId()); i++ {
		if err := stream.Send(&demo.QueryResponse{
			RequestId: req.RequestId,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (demoServer) QueryStream(stream grpc.BidiStreamingServer[demo.QueryRequest, demo.QueryResponse]) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&demo.QueryResponse{
			RequestId: msg.RequestId,
		}); err != nil {
			return err
		}
	}
}

func (demoServer) QueryStreamBulk(stream grpc.BidiStreamingServer[demo.QueryBulkRequest, demo.QueryBulkResponse]) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		resp := &demo.QueryBulkResponse{
			SourceId: []*demo.SourceId{},
		}
		resp.SourceId = append(resp.SourceId, msg.GetSourceId()...)
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}
