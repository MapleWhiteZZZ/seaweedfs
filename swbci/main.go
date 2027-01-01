// csidrive <unix socket> <Service/Method> <request as JSON>: one CSI call; prints the answer as JSON, or the gRPC error (exit 1).
package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	_ "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func main() {
	sock, method, body := os.Args[1], os.Args[2], os.Args[3]
	svc, name, _ := strings.Cut(method, "/")
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName("csi.v1." + svc))
	must(err)
	m := d.(protoreflect.ServiceDescriptor).Methods().ByName(protoreflect.Name(name))
	in, err := protoregistry.GlobalTypes.FindMessageByName(m.Input().FullName())
	must(err)
	out, err := protoregistry.GlobalTypes.FindMessageByName(m.Output().FullName())
	must(err)
	req, resp := in.New().Interface(), out.New().Interface()
	must(protojson.Unmarshal([]byte(body), req))
	c, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	must(c.Invoke(ctx, "/csi.v1."+method, req, resp))
	b, err := protojson.Marshal(resp)
	must(err)
	fmt.Println(string(b))
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
