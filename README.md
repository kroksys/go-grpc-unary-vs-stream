# Go GRPC stream vs unary latency
Compare gRPC latency between unary and streaming calls. There are 4 server types:
* unary - normal request, response like in http server.
* srvstream - client requests bulk request (give me 10 things) and server streams its response back.
* stream - always open connection that streams request and response.
* stream-bulk - the same as stream but request and response can have bulk items.

### How to run
#### Start a server
```sh
make server
```

Edit client/client.go to change number of requests. Client will exectue total of numberOfRequests * numberOfIdsInRequest.
```go
const (
	numberOfRequests     = 1000
	numberOfIdsInRequest = 100
)
```
#### Run the client
```sh
make client
```

### Example output
![Screenshot](./images/Screenshot.png)