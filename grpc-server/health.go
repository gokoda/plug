package grpcserver

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/gokoda/core/health"
)

// watchInterval is how often Watch re-checks health.
var watchInterval = 5 * time.Second

// healthServer implements the standard gRPC health service on top of a
// health.Registry. The overall service ("") is SERVING when every check
// passes; a check's name can be asked for as a service name.
type healthServer struct {
	healthpb.UnimplementedHealthServer
	reg *health.Registry
}

func (h *healthServer) status(ctx context.Context, service string) (healthpb.HealthCheckResponse_ServingStatus, error) {
	if h.reg == nil {
		if service == "" {
			return healthpb.HealthCheckResponse_SERVING, nil
		}
		return 0, status.Errorf(codes.NotFound, "unknown service %q", service)
	}
	rep := h.reg.Check(ctx)
	ok := rep.OK()
	if service != "" {
		res, found := rep.Checks[service]
		if !found {
			return 0, status.Errorf(codes.NotFound, "unknown service %q", service)
		}
		ok = res.Status == health.StatusUp
	}
	if ok {
		return healthpb.HealthCheckResponse_SERVING, nil
	}
	return healthpb.HealthCheckResponse_NOT_SERVING, nil
}

func (h *healthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	st, err := h.status(ctx, req.GetService())
	if err != nil {
		return nil, err
	}
	return &healthpb.HealthCheckResponse{Status: st}, nil
}

// Watch sends the status at once and again whenever it changes.
func (h *healthServer) Watch(req *healthpb.HealthCheckRequest, stream healthpb.Health_WatchServer) error {
	ctx := stream.Context()
	last := healthpb.HealthCheckResponse_ServingStatus(-1)
	t := time.NewTicker(watchInterval)
	defer t.Stop()
	for {
		st, err := h.status(ctx, req.GetService())
		if err != nil {
			st = healthpb.HealthCheckResponse_SERVICE_UNKNOWN
		}
		if st != last {
			if err := stream.Send(&healthpb.HealthCheckResponse{Status: st}); err != nil {
				return err
			}
			last = st
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}
