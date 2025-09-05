gen:
	protoc --go_out=. --go-grpc_out=. demo.proto

tools:
	brew install protoc

server:
	go run server/server.go

client:
	go run client/client.go

.PHONY: server client tools gen