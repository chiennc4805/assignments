package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type urlResult struct {
	URL        string
	StatusCode int
	Latency    time.Duration
	IsSuccess  bool
	ErrMsg     string
}

type summaryReport struct {
	TotalURLs    int
	TotalSuccess int
	TotalFailure int
	Fastest      *urlResult
	Slowest      *urlResult
}

func loadURLs(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var urls []string
	var tmp []string
	switch filepath.Ext(path) {
	case ".json":
		if err := json.Unmarshal(data, &tmp); err != nil {
			return nil, err
		}
	case ".txt":
		tmp = strings.Split(string(data), "\n")
	}
	for _, u := range tmp {
		if u != "" {
			urls = append(urls, strings.TrimSpace(u))
		}
	}
	return urls, nil
}

func checkURL(ctx context.Context, client *http.Client, timeout time.Duration, url string) urlResult {
	ures := urlResult{URL: url}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		ures.ErrMsg = err.Error()
		return ures
	}

	start := time.Now()
	resp, err := client.Do(req)
	ures.Latency = time.Since(start)

	if err != nil {
		ures.ErrMsg = err.Error()
		return ures
	}
	defer func() {
		// Đọc hết body giúp http.Client tái sử dụng lại TCP connection (Keep-Alive)
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	ures.StatusCode = resp.StatusCode
	ures.IsSuccess = resp.StatusCode >= 200 && resp.StatusCode <= 299
	if !ures.IsSuccess {
		ures.ErrMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	return ures
}

func worker(ctx context.Context, client *http.Client, timeout time.Duration, jobsCh <-chan string, resultsCh chan<- urlResult) {
	for {
		select {
		case <-ctx.Done():
			return
		case url, ok := <-jobsCh:
			if !ok {
				return
			}
			resultsCh <- checkURL(ctx, client, timeout, url)
		}
	}
}

func aggregateResults(resultsCh <-chan urlResult) summaryReport {
	var report summaryReport

	for r := range resultsCh {
		report.TotalURLs++
		if r.IsSuccess {
			report.TotalSuccess++
			fmt.Printf("[OK]   %-45s | status=%d | latency=%v\n", r.URL, r.StatusCode, r.Latency.Round(time.Millisecond))

			rCopy := r
			if report.Fastest == nil || r.Latency < report.Fastest.Latency {
				report.Fastest = &rCopy
			}
			if report.Slowest == nil || r.Latency > report.Slowest.Latency {
				report.Slowest = &rCopy
			}
		} else {
			report.TotalFailure++
			fmt.Printf("[FAIL] %-45s | err=%s | latency=%v\n", r.URL, r.ErrMsg, r.Latency.Round(time.Millisecond))
		}
	}

	return report
}

func printReport(report summaryReport) {
	fmt.Println("\n========== SUMMARY REPORT ==========")
	fmt.Printf("Total URLs : %d\n", report.TotalURLs)
	fmt.Printf("OK         : %d\n", report.TotalSuccess)
	fmt.Printf("Fail       : %d\n", report.TotalFailure)

	if report.Fastest != nil {
		fmt.Printf("Fastest    : %s (%v)\n", report.Fastest.URL, report.Fastest.Latency.Round(time.Millisecond))
	} else {
		fmt.Println("Fastest    : N/A")
	}

	if report.Slowest != nil {
		fmt.Printf("Slowest    : %s (%v)\n", report.Slowest.URL, report.Slowest.Latency.Round(time.Millisecond))
	} else {
		fmt.Println("Slowest    : N/A")
	}
	fmt.Println("====================================")
}

func main() {
	inputPath := flag.String("input", "urls.txt", "Đường dẫn file danh sách URL")
	workers := flag.Int("workers", 5, "Số lượng worker tối đa")
	timeout := flag.Duration("timeout", 3*time.Second, "Timeout cho mỗi request")
	flag.Parse()

	if *workers <= 0 {
		return
	}
	if *timeout <= 0 {
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	urls, err := loadURLs(*inputPath)
	if err != nil {
		return
	}

	client := &http.Client{}
	var wg sync.WaitGroup
	jobsCh := make(chan string, 100)
	resultsCh := make(chan urlResult, 100)

	wg.Go(func() {
		defer close(jobsCh)
		for _, u := range urls {
			select {
			case <-ctx.Done():
				return
			case jobsCh <- u:
			}
		}
	})

	for range *workers {
		wg.Go(func() {
			worker(ctx, client, *timeout, jobsCh, resultsCh)
		})
	}

	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	report := aggregateResults(resultsCh)
	if ctx.Err() != nil {
		fmt.Println("\n[!] Chương trình đã bị hủy bởi người dùng, thống kê kết quả đã chạy được:")
	}
	printReport(report)
}
