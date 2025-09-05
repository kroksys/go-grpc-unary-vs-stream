package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	"github.com/kroksys/go-grpc-unary-vs-stream/gen/demo"
	"github.com/oklog/ulid/v2"
	"github.com/olekukonko/tablewriter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	numberOfRequests     = 1000
	numberOfIdsInRequest = 100
)

func main() {
	conn, err := grpc.NewClient("localhost:7788", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func(ctx context.Context) { <-ctx.Done(); stop() }(ctx)

	client := demo.NewDemoClient(conn)

	all := []stats{}
	group := []stats{}
	labels := []string{}

	all1, group1 := unaryLatency(ctx, client)
	all = append(all, all1)
	group = append(group, group1)
	labels = append(labels, "unary")

	all2, group2 := queryServerStreamLatency(ctx, client)
	all = append(all, all2)
	group = append(group, group2)
	labels = append(labels, "srvstream")

	all4, group4 := queryBidiStreamLatency(ctx, client)
	all = append(all, all4)
	group = append(group, group4)
	labels = append(labels, "stream")

	all5, group5 := queryBidiBulkStreamLatency(ctx, client)
	all = append(all, all5)
	group = append(group, group5)
	labels = append(labels, "stream-bulk")

	reportLatencies(all, group, labels)
}

func unaryLatency(ctx context.Context, c demo.DemoClient) (stats, stats) {
	all := []time.Duration{}   // every individual RPC latency
	group := []time.Duration{} // per-outer-iteration avg

	for range numberOfRequests {
		var innerSum time.Duration
		for range numberOfIdsInRequest {
			start := time.Now()
			_, err := c.Query(ctx, &demo.QueryRequest{
				RequestId: ulid.Make().String(),
				SourceId:  &demo.SourceId{Id: ulid.Make().String()}},
			)
			if err != nil {
				log.Fatalf("Query: %v", err)
			}
			d := time.Since(start)
			all = append(all, d)
			innerSum += d
		}
		group = append(group, innerSum)
	}
	return getStats(all), getStats(group)
}

// ask for 10 ids in one request and server will stream the results back
func queryServerStreamLatency(ctx context.Context, c demo.DemoClient) (stats, stats) {
	all := make([]time.Duration, 0, numberOfRequests*numberOfIdsInRequest)
	group := make([]time.Duration, numberOfRequests)

	for i := range numberOfRequests {
		// Build a batch of SourceIds
		start := time.Now()
		srcs := make([]*demo.SourceId, 0, numberOfIdsInRequest)
		for range numberOfIdsInRequest {
			srcs = append(srcs, &demo.SourceId{Id: ulid.Make().String()})
		}

		ss, err := c.QueryServerStream(ctx, &demo.QueryBulkRequest{
			RequestId: ulid.Make().String(),
			SourceId:  srcs,
		})
		if err != nil {
			log.Fatalf("QueryServerStream: %v", err)
		}

		for {
			requestStart := time.Now()
			_, err := ss.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				log.Fatalf("QueryServerStream recv: %v", err)
			}
			// time since call start to each message arrival
			all = append(all, time.Since(requestStart))
		}
		group[i] = time.Since(start)
	}
	return getStats(all), getStats(group)
}

func queryBidiBulkStreamLatency(ctx context.Context, c demo.DemoClient) (stats, stats) {
	all := make([]time.Duration, 0, numberOfRequests) // RTT per bulk message
	group := make([]time.Duration, numberOfRequests)  // total per "batch" (same as RTT here)

	stream, err := c.QueryStreamBulk(ctx)
	if err != nil {
		log.Fatalf("QueryStreamBulk open: %v", err)
	}

	for i := range numberOfRequests {
		srcs := make([]*demo.SourceId, 0, numberOfIdsInRequest)
		for range numberOfIdsInRequest {
			srcs = append(srcs, &demo.SourceId{Id: ulid.Make().String()})
		}

		start := time.Now()

		if err := stream.Send(&demo.QueryBulkRequest{
			RequestId: ulid.Make().String(),
			SourceId:  srcs,
		}); err != nil {
			log.Fatalf("QueryStreamBulk send: %v", err)
		}

		// Receive the paired bulk response
		if _, err := stream.Recv(); err != nil {
			log.Fatalf("QueryStreamBulk recv: %v", err)
		}

		elapsed := time.Since(start)
		all = append(all, elapsed/numberOfIdsInRequest)
		group[i] = elapsed
	}

	if err := stream.CloseSend(); err != nil {
		log.Fatalf("QueryStreamBulk close-send: %v", err)
	}

	return getStats(all), getStats(group)
}

// QueryStream: measure per-message RTT (all) and per-batch total (group)
func queryBidiStreamLatency(ctx context.Context, c demo.DemoClient) (stats, stats) {
	all := make([]time.Duration, 0, numberOfRequests*numberOfIdsInRequest) // per-message RTT
	group := make([]time.Duration, numberOfRequests)                       // per-batch totals

	stream, err := c.QueryStream(ctx)
	if err != nil {
		log.Fatalf("QueryStream open: %v", err)
	}
	for i := range numberOfRequests {

		startBatch := time.Now()
		for range numberOfIdsInRequest {
			start := time.Now()

			if err := stream.Send(&demo.QueryRequest{
				RequestId: ulid.Make().String(),
				SourceId:  &demo.SourceId{Id: ulid.Make().String()},
			}); err != nil {
				log.Fatalf("QueryStream send: %v", err)
			}

			if _, err := stream.Recv(); err != nil {
				log.Fatalf("QueryStream recv: %v", err)
			}

			all = append(all, time.Since(start)) // RTT for this message
		}

		group[i] = time.Since(startBatch) // total time for this batch
	}

	if err := stream.CloseSend(); err != nil {
		log.Fatalf("QueryStream close-send: %v", err)
	}

	return getStats(all), getStats(group)
}

func reportLatencies(all []stats, group []stats, label []string) {
	if len(all) != len(group) || len(all) != len(label) {
		log.Panicf("reportLatencies: length mismatch: all=%d group=%d label=%d\n", len(all), len(group), len(label))
	}
	if len(all) == 0 {
		log.Panicln("reportLatencies: empty input")
	}

	{ // all
		tableData := [][]string{
			{"Server Type", "AVG", "%", "P50", "%", "P95", "%", "P99", "%"},
		}
		for i := range label {
			tableData = append(tableData, []string{
				label[i],
				all[i].avg.String(),
				colorPercent(pctDiff(all[i].avg, all[0].avg)),
				all[i].p50.String(),
				colorPercent(pctDiff(all[i].p50, all[0].p50)),
				all[i].p95.String(),
				colorPercent(pctDiff(all[i].p95, all[0].p95)),
				all[i].p99.String(),
				colorPercent(pctDiff(all[i].p99, all[0].p99)),
			})
		}
		table := tablewriter.NewWriter(os.Stdout)
		table.Header(tableData[0])
		table.Bulk(tableData[1:])
		fmt.Println()
		fmt.Printf("This table measures all %d requests separatly.\n", numberOfRequests*numberOfIdsInRequest)
		fmt.Printf("Percentages are caulated against base/first line.\n")
		table.Render()
	}

	{ // groups
		tableData := [][]string{
			{"Server Type", "AVG", "%", "P50", "%", "P95", "%", "P99", "%"},
		}
		for i := range label {
			tableData = append(tableData, []string{
				label[i],
				group[i].avg.String(),
				colorPercent(pctDiff(group[i].avg, group[0].avg)),
				group[i].p50.String(),
				colorPercent(pctDiff(group[i].p50, group[0].p50)),
				group[i].p95.String(),
				colorPercent(pctDiff(group[i].p95, group[0].p95)),
				group[i].p99.String(),
				colorPercent(pctDiff(group[i].p99, group[0].p99)),
			})
		}
		table := tablewriter.NewWriter(os.Stdout)
		table.Header(tableData[0])
		table.Bulk(tableData[1:])
		fmt.Println()
		fmt.Printf("This table measures %d requests bulk of %d ids per request.\n", numberOfRequests, numberOfIdsInRequest)
		table.Render()
	}

}

func colorPercent(p float64) string {
	s := fmt.Sprintf("%.2f", p)
	if p < 0 {
		return colorGreen(s)
	}
	if p > 0 {
		return colorRed(s)
	}
	return s
}

type stats struct{ avg, p50, p95, p99 time.Duration }

func getStats(data []time.Duration) stats {
	if len(data) == 0 {
		return stats{}
	}
	var sum time.Duration
	for _, d := range data {
		sum += d
	}
	return stats{
		avg: time.Duration(int64(sum) / int64(len(data))),
		p50: percentileDuration(data, 50),
		p95: percentileDuration(data, 95),
		p99: percentileDuration(data, 99),
	}
}

func pctDiff(v, base time.Duration) float64 {
	if base == 0 {
		return 0
	}
	return (float64(v-base) / float64(base)) * 100
}

func percentileDuration(data []time.Duration, p int) time.Duration {
	if len(data) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), data...) // copy for sorting
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })

	// Nearest-rank method
	n := len(cp)
	k := int(math.Ceil(float64(p) / 100 * float64(n)))
	if k < 1 {
		k = 1
	}
	if k > n {
		k = n
	}
	return cp[k-1]
}

const (
	GreenBgWhiteFg = "\033[42;97m"
	RedBgWhiteFg   = "\033[41;97m"
	ColorReset     = "\033[0m"
)

func colorGreen(s string) string {
	return GreenBgWhiteFg + s + ColorReset
}

func colorRed(s string) string {
	return RedBgWhiteFg + s + ColorReset
}
