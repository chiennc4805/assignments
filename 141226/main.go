package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type ObjectCache struct {
	mu      sync.RWMutex
	objects map[string]ObjectValue
}

var cache = &ObjectCache{objects: make(map[string]ObjectValue)}

type BodyRequest struct {
	Key         string `json:"key"`
	Value       string `json:"value"`
	Ttl_seconds int    `json:"ttl_seconds"`
}

type ObjectValue struct {
	value   string
	aliveTo time.Time
}

type ResponseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rs *ResponseWriter) WriteHeader(code int) {
	rs.statusCode = code
	rs.ResponseWriter.WriteHeader(code)
}

func (c *ObjectCache) getValue(key string) (string, error) {
	objectValue, isExists := c.objects[key]
	if time.Now().After(objectValue.aliveTo) || !isExists {
		return "", errors.New("Key không tồn tại hoặc đã hết hạn")
	}
	return objectValue.value, nil
}

func (c *ObjectCache) CreateObject(key string, value string, ttl int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.objects[key] = ObjectValue{value: value, aliveTo: time.Now().Add(time.Duration(ttl) * time.Second)}
}

func (c *ObjectCache) ReadObject(key string) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.getValue(key)
}

func (c *ObjectCache) DeleteObject(key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	_, err := c.getValue(key)
	if err != nil {
		return err
	}
	delete(c.objects, key)
	return nil
}

func Create(w http.ResponseWriter, req *http.Request) {
	var bodyRequest BodyRequest
	err := json.NewDecoder(req.Body).Decode(&bodyRequest)
	if err != nil || bodyRequest.Key == "" || bodyRequest.Ttl_seconds <= 0 {
		http.Error(w, "JSON không hợp lệ: "+err.Error(), http.StatusBadRequest)
		return
	}
	cache.CreateObject(bodyRequest.Key, bodyRequest.Value, bodyRequest.Ttl_seconds)
	w.WriteHeader(http.StatusCreated)
}

func Read(w http.ResponseWriter, req *http.Request) {
	key := req.PathValue("key")
	value, err := cache.ReadObject(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.Write([]byte(value))
}

func Delete(w http.ResponseWriter, req *http.Request) {
	key := req.PathValue("key")
	err := cache.DeleteObject(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
	}
}

func (c *ObjectCache) clearExpiredObject() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for k, v := range c.objects {
		if time.Now().After(v.aliveTo) {
			delete(c.objects, k)
		}
	}
}

func Log(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		rw := ResponseWriter{w, 200}

		startTime := time.Now()
		next.ServeHTTP(&rw, req)

		elapsedTime := time.Since(startTime)
		log.Printf("[%s] [%s] [%d] [%s]\n", req.Method, req.URL.Path, rw.statusCode, elapsedTime)
	})
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /keys", Create)
	mux.HandleFunc("GET /keys/{key}", Read)
	mux.HandleFunc("DELETE /keys/{key}", Delete)

	server := http.Server{Addr: ":8080", Handler: Log(mux)}

	go func() {
		server.ListenAndServe()
	}()

	var wg sync.WaitGroup
	ticker := time.NewTicker(1 * time.Second)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	wg.Go(func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cache.clearExpiredObject()
			}
		}
	})

	wg.Wait()
	log.Println("Graceful shutdown")

	backgrounCtx := context.Background()
	timeoutCtx, cancelFunc := context.WithTimeout(backgrounCtx, 5*time.Second)
	defer cancelFunc()
	server.Shutdown(timeoutCtx)

}
