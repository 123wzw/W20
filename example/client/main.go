package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UnaryRequest struct {
	Message       string
	SimulateError bool
}

type UnaryResponse struct {
	Message string
}

type ExampleServiceClient interface {
	UnaryCall(ctx context.Context, in *UnaryRequest, opts ...grpc.CallOption) (*UnaryResponse, error)
}

type exampleServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewExampleServiceClient(cc grpc.ClientConnInterface) ExampleServiceClient {
	return &exampleServiceClient{cc}
}

func (c *exampleServiceClient) UnaryCall(ctx context.Context, in *UnaryRequest, opts ...grpc.CallOption) (*UnaryResponse, error) {
	out := new(UnaryResponse)
	err := c.cc.Invoke(ctx, "/example.ExampleService/UnaryCall", in, out, opts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func main() {
	conn, err := grpc.Dial(":50051", grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := NewExampleServiceClient(conn)

	fmt.Println("=== Test 1: Rate Limiting ===")
	testRateLimiting(client)

	fmt.Println("\n=== Test 2: Circuit Breaker ===")
	testCircuitBreaker(client)
}

func testRateLimiting(client ExampleServiceClient) {
	ctx := context.Background()
	successCount := 0
	rateLimitCount := 0

	for i := 0; i < 10; i++ {
		req := &UnaryRequest{
			Message:       fmt.Sprintf("Request %d", i+1),
			SimulateError: false,
		}

		resp, err := client.UnaryCall(ctx, req)
		if err != nil {
			if status.Code(err) == codes.ResourceExhausted {
				rateLimitCount++
				fmt.Printf("Request %d: Rate limited - %v\n", i+1, err)
			} else {
				fmt.Printf("Request %d: Error - %v\n", i+1, err)
			}
		} else {
			successCount++
			fmt.Printf("Request %d: Success - %s\n", i+1, resp.Message)
		}
	}

	fmt.Printf("\nResults: %d successful, %d rate limited\n", successCount, rateLimitCount)
}

func testCircuitBreaker(client ExampleServiceClient) {
	ctx := context.Background()

	fmt.Println("Sending requests with 60% error rate to trigger circuit breaker...")

	successCount := 0
	errorCount := 0
	circuitOpenCount := 0

	for i := 0; i < 30; i++ {
		simulateError := (i % 5) < 3

		req := &UnaryRequest{
			Message:       fmt.Sprintf("CB Request %d", i+1),
			SimulateError: simulateError,
		}

		resp, err := client.UnaryCall(ctx, req)
		if err != nil {
			if status.Code(err) == codes.Unavailable && err.Error() == "circuit breaker is open for method /example.ExampleService/UnaryCall" {
				circuitOpenCount++
				fmt.Printf("Request %d: Circuit OPEN - %v\n", i+1, err)
			} else {
				errorCount++
				fmt.Printf("Request %d: Error (simulated) - %v\n", i+1, err)
			}
		} else {
			successCount++
			fmt.Printf("Request %d: Success - %s\n", i+1, resp.Message)
		}

		time.Sleep(100 * time.Millisecond)
	}

	fmt.Printf("\nResults: %d successful, %d errors, %d circuit open\n", successCount, errorCount, circuitOpenCount)

	if circuitOpenCount > 0 {
		fmt.Println("\nCircuit breaker successfully opened!")
	}
}
