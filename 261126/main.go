package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

		for _, u := range tmp {
			u = strings.TrimSpace(u)
			if u != "" {
				urls = append(urls, u)
			}
		}
	case ".txt":
		tmp = strings.Split(string(data), "\n")
		for _, u := range tmp {
			urls = append(urls, strings.TrimSpace(u))
		}
	}
	return urls, nil
}

func checkURL(requset *http.Client, url string) urlResult {
	ures := urlResult{URL: url}

	start := time.Now()
	resp, err := requset.Get(url)
	ures.Latency = time.Since(start)

	if err != nil {
		ures.ErrMsg = err.Error()
		return ures
	}
	defer resp.Body.Close()

	ures.StatusCode = resp.StatusCode
	ures.IsSuccess = resp.StatusCode >= 200 && resp.StatusCode <= 299
	if !ures.IsSuccess {
		ures.ErrMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	return ures
}

func worker(client *http.Client, jobsCh <-chan string, resultsCh chan<- urlResult) {
	for url := range jobsCh {
		resultsCh <- checkURL(client, url)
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

	urls, err := loadURLs(*inputPath)
	if err != nil {
		return
	}

	client := &http.Client{
		Timeout: *timeout,
	}

	jobsCh := make(chan string, 100)
	resultsCh := make(chan urlResult, 100)

	var wg sync.WaitGroup
	wg.Go(func() {
		for _, u := range urls {
			jobsCh <- u
		}
		close(jobsCh)
	})
	for range *workers {
		wg.Go(func() {
			worker(client, jobsCh, resultsCh)
		})
	}

	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	report := aggregateResults(resultsCh)
	printReport(report)
}
