# Gokoda etcd

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/plug/etcd` connects a service to etcd and implements service discovery on it: servers register their address under the service's name when they start, and clients call other services by name instead of by IP and port.

```sh
go get github.com/gokoda/plug/etcd
```

## Do you need it?

Often not. On Kubernetes, Docker Compose and Railway every service already has a DNS name, so `PAYROLL_GRPC_TARGET=payroll:9090` reaches it, balanced over its replicas, with nothing extra. Use a registry where DNS doesn't reach (VMs, bare metal, services spread over several platforms) or when clients should see every instance as soon as it starts or stops.

## In a gokoda service

Add the module to the services that serve and to those that call:

```go
gokoda.New("payroll").Modules(
	etcd.Module(), // ETCD_ENDPOINTS=etcd:2379
	grpcserver.Module(grpcserver.WithServices(&grpcapi.PayrollService{})),
	httpserver.Module(httpserver.WithControllers(&webapi.Controller{})),
)

gokoda.New("search").Modules(
	etcd.Module(),
	grpcclient.Module("PAYROLL", payrollv1.NewPayrollServiceClient), // PAYROLL_GRPC_TARGET=discovery:///payroll
	httpclient.Module("PAYROLL", payrollclient.New),                 // PAYROLL_HTTP_BASE_URL=discovery://payroll
)
```

- **Servers** (`plug/grpc-server`, `plug/http-server`) register once they are listening, as `payroll` with protocol `grpc` or `http`, and deregister first thing when they stop, before draining, so clients move away before connections close. The address registered is the listener's, with a wildcard host replaced by the machine's address (the pod IP on Kubernetes, the container's under Docker); set `GRPC_SERVER_ADVERTISE_ADDR` or `HTTP_SERVER_ADVERTISE_ADDR` when others should use another.
- **gRPC clients** with a `discovery:///payroll` target watch payroll's `grpc` endpoints and balance calls round-robin over them, picking up changes as they happen.
- **HTTP clients** with a `discovery://payroll` base URL send each request, and each retry, to the next of payroll's `http` endpoints, over plain HTTP.
- Targets such as `payroll:9090` keep working as before, so services can move one at a time.

## How endpoints are kept

Each endpoint is a JSON value at `<PREFIX>/<service>/<protocol>/<instance ID>`, such as `/gokoda/services/payroll/grpc/payroll-7d9f-1a2b3c4d`, attached to one lease per client:

- **Running:** the client keeps the lease alive. If the lease is lost anyway (etcd out of reach for longer than `TTL`), the client takes a new one and registers its endpoints again.
- **Stopping:** `Stop` revokes the lease, so the endpoints go at once.
- **Crashed:** etcd drops the endpoints when `TTL` (10s) runs out.

Watchers get the whole list after every change. They follow reconnects, a lost leader and compaction by reading the list again.

## Directly

```go
client, err := etcd.Open(ctx, cfg) // a discovery.Registry and discovery.Resolver
a.Add(client)                      // connects on Start, withdraws its endpoints on Stop

_ = client.Register(ctx, discovery.Endpoint{Service: "payroll", Protocol: "grpc", ID: discovery.InstanceID(), Addr: "10.0.4.7:9090"})
eps, _ := client.Resolve(ctx, "payroll", "grpc")
updates, _ := client.Watch(ctx, "payroll", "grpc") // now, then after every change
```

`client.Raw()` is the underlying `*clientv3.Client`. For tests, `discovery.NewMemory()` from core implements the same ports in memory.

## Configuration

With `etcd.Module`, these are read with the `ETCD_` prefix:

| Variable | Default | |
| --- | --- | --- |
| `ENDPOINTS` | `localhost:2379` | comma-separated cluster members |
| `USERNAME`, `PASSWORD` | | etcd authentication |
| `TLS` | false | use TLS, with the system's CAs unless `TLS_CA_FILE` is set |
| `TLS_CA_FILE`, `TLS_CERT_FILE`, `TLS_KEY_FILE` | | a private CA; a client certificate |
| `DIAL_TIMEOUT` | 5s | start-up fails if etcd doesn't answer in time |
| `PREFIX` | `/gokoda/services` | where endpoints are kept |
| `TTL` | 10s | how long a crashed instance's endpoints stay (at least 2s) |

The client is a component: `Start` connects and fails if etcd doesn't answer, `Stop` withdraws this process's endpoints and closes, and it is a health check.

## License

MIT
