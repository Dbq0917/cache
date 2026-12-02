package cache

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-contrib/cache/persistence"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func TestCache(t *testing.T) {
	// TODO:unit test
}

func TestWrite(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)

	store := persistence.NewInMemoryStore(60 * time.Second)
	writer := newCachedWriter(store, time.Second*3, c.Writer, "mykey")
	c.Writer = writer

	c.Writer.WriteHeader(204)
	c.Writer.WriteHeaderNow()
	_, _ = c.Writer.Write([]byte("foo"))
	assert.Equal(t, 204, c.Writer.Status())
	assert.Equal(t, "foo", w.Body.String())
	assert.True(t, c.Writer.Written())
}

func TestCachePage(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_ping", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.String(200, "pong "+strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_ping", router)
	w2 := performRequest("GET", "/cache_ping", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.Equal(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageExpire(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_ping", CachePage(store, time.Second, func(c *gin.Context) {
		c.String(200, "pong "+strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_ping", router)
	time.Sleep(time.Second * 2)
	w2 := performRequest("GET", "/cache_ping", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageAtomic(t *testing.T) {
	// memoryDelayStore is a wrapper of a InMemoryStore
	// designed to simulate data race (by doing a delayed write)
	store := newDelayStore(60 * time.Second)

	router := gin.New()
	router.GET("/atomic", CachePageAtomic(store, time.Second*5, func(c *gin.Context) {
		c.String(200, "OK")
	}))

	outp := make(chan string, 10)

	for range 5 {
		go func() {
			resp := performRequest("GET", "/atomic", router)
			outp <- resp.Body.String()
		}()
	}
	time.Sleep(time.Millisecond * 500)
	for range 5 {
		go func() {
			resp := performRequest("GET", "/atomic", router)
			outp <- resp.Body.String()
		}()
	}
	time.Sleep(time.Millisecond * 500)

	for range 10 {
		v := <-outp
		assert.Equal(t, "OK", v)
	}
}

func TestCachePageAtomicSameKey(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)
	const (
		requests = 20
		body     = "atomic response"
		status   = http.StatusMultiStatus
	)

	var calls atomic.Int32
	router := gin.New()
	router.GET("/atomic", CachePageAtomic(store, time.Second*5, func(c *gin.Context) {
		calls.Add(1)
		c.String(status, body)
	}))

	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, requests)
	var wg sync.WaitGroup
	wg.Add(requests)
	for range requests {
		go func() {
			defer wg.Done()
			<-start
			responses <- performRequest(http.MethodGet, "/atomic", router)
		}()
	}
	close(start)
	wg.Wait()
	close(responses)

	assert.Equal(t, int32(1), calls.Load())
	for response := range responses {
		assert.Equal(t, status, response.Code)
		assert.Equal(t, body, response.Body.String())
	}
}

func TestCachePageAtomicDifferentKeys(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)
	started := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseAll)

	router := gin.New()
	router.GET("/atomic", CachePageAtomic(store, time.Second*5, func(c *gin.Context) {
		started <- c.Request.URL.RequestURI()
		<-release
		c.String(http.StatusOK, c.Request.URL.RequestURI())
	}))

	const requests = 2
	responses := make(chan *httptest.ResponseRecorder, requests)
	var wg sync.WaitGroup
	wg.Add(requests)
	for _, target := range []string{"/atomic?page=one", "/atomic?page=two"} {
		go func() {
			defer wg.Done()
			responses <- performRequest(http.MethodGet, target, router)
		}()
	}

	for range requests {
		select {
		case <-started:
		case <-time.After(time.Second):
			releaseAll()
			wg.Wait()
			t.Fatal("requests with different cache keys did not run concurrently")
		}
	}
	releaseAll()
	wg.Wait()
	close(responses)

	assert.ElementsMatch(
		t,
		[]string{"/atomic?page=one", "/atomic?page=two"},
		[]string{
			(<-responses).Body.String(),
			(<-responses).Body.String(),
		},
	)
}

func TestCachePageAtomicFailureReleasesWaiters(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)
	var calls atomic.Int32
	originStarted := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	var releaseOnce sync.Once
	releaseOrigin := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseOrigin)

	router := gin.New()
	router.GET("/atomic", CachePageAtomic(store, time.Second*5, func(c *gin.Context) {
		calls.Add(1)
		startedOnce.Do(func() {
			close(originStarted)
		})
		<-release
		c.AbortWithStatus(http.StatusServiceUnavailable)
	}))

	const requests = 8
	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, requests)
	var wg sync.WaitGroup
	wg.Add(requests)
	for range requests {
		go func() {
			defer wg.Done()
			<-start
			responses <- performRequest(http.MethodGet, "/atomic", router)
		}()
	}
	close(start)
	<-originStarted
	time.Sleep(50 * time.Millisecond)
	releaseOrigin()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("waiters were not released after the origin request failed")
	}
	close(responses)

	assert.Equal(t, int32(1), calls.Load())
	for response := range responses {
		assert.Equal(t, http.StatusServiceUnavailable, response.Code)
	}
}

func TestCachePageAtomicWaitsForCompleteOriginResponse(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)
	const (
		body   = "first-second"
		status = http.StatusMultiStatus
	)

	partialWrite := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	router := gin.New()
	router.GET("/atomic", CachePageAtomic(store, time.Second*5, func(c *gin.Context) {
		calls.Add(1)
		c.Writer.WriteHeader(status)
		_, _ = c.Writer.Write([]byte("first-"))
		close(partialWrite)
		<-release
		_, _ = c.Writer.Write([]byte("second"))
	}))

	responses := make(chan *httptest.ResponseRecorder, 2)
	go func() {
		responses <- performRequest(http.MethodGet, "/atomic", router)
	}()
	<-partialWrite
	go func() {
		responses <- performRequest(http.MethodGet, "/atomic", router)
	}()

	close(release)
	first := <-responses
	second := <-responses

	assert.Equal(t, int32(1), calls.Load())
	for _, response := range []*httptest.ResponseRecorder{first, second} {
		assert.Equal(t, status, response.Code)
		assert.Equal(t, body, response.Body.String())
	}
}

func TestCachePageAtomicWriteStringMatchesOrigin(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)
	router := gin.New()
	router.GET("/atomic", CachePageAtomic(store, time.Second*5, func(c *gin.Context) {
		c.Writer.WriteHeader(http.StatusMultiStatus)
		_, _ = c.Writer.WriteString("first-")
		_, _ = c.Writer.WriteString("second")
	}))

	origin := performRequest(http.MethodGet, "/atomic", router)
	hit := performRequest(http.MethodGet, "/atomic", router)

	assert.Equal(t, http.StatusMultiStatus, origin.Code)
	assert.Equal(t, http.StatusMultiStatus, hit.Code)
	assert.Equal(t, origin.Body.String(), hit.Body.String())
}

func TestCachePageWithoutHeader(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_ping", CachePageWithoutHeader(store, time.Second*3, func(c *gin.Context) {
		c.String(200, "pong "+strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_ping", router)
	w2 := performRequest("GET", "/cache_ping", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.NotNil(t, w1.Header()["Content-Type"])
	assert.Nil(t, w2.Header()["Content-Type"])
	assert.Equal(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageWithoutHeaderExpire(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_ping", CachePage(store, time.Second, func(c *gin.Context) {
		c.String(200, "pong "+strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_ping", router)
	time.Sleep(time.Second * 2)
	w2 := performRequest("GET", "/cache_ping", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.NotNil(t, w1.Header()["Content-Type"])
	assert.NotNil(t, w2.Header()["Content-Type"])
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCacheHtmlFile(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.LoadHTMLFiles("_example/template.html")
	router.GET("/cache_html", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.HTML(
			http.StatusOK,
			"template.html",
			gin.H{"values": strconv.FormatInt(time.Now().UnixNano(), 10)},
		)
	}))

	w1 := performRequest("GET", "/cache_html", router)
	w2 := performRequest("GET", "/cache_html", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.Equal(t, w1.Body.String(), w2.Body.String())
}

func TestCacheHtmlFileExpire(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.LoadHTMLFiles("_example/template.html")
	router.GET("/cache_html", CachePage(store, time.Second*1, func(c *gin.Context) {
		c.HTML(
			http.StatusOK,
			"template.html",
			gin.H{"values": strconv.FormatInt(time.Now().UnixNano(), 10)},
		)
	}))

	w1 := performRequest("GET", "/cache_html", router)
	time.Sleep(time.Second * 2)
	w2 := performRequest("GET", "/cache_html", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageAborted(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_aborted", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.AbortWithStatusJSON(200, map[string]int64{"time": time.Now().UnixNano()})
	}))

	w1 := performRequest("GET", "/cache_aborted", router)
	time.Sleep(time.Millisecond * 500)
	w2 := performRequest("GET", "/cache_aborted", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCachePage400(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_400", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.String(400, strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_400", router)
	time.Sleep(time.Millisecond * 500)
	w2 := performRequest("GET", "/cache_400", router)

	assert.Equal(t, 400, w1.Code)
	assert.Equal(t, 400, w2.Code)
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageWithoutHeaderAborted(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_aborted", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.AbortWithStatusJSON(200, map[string]int64{"time": time.Now().UnixNano()})
	}))

	w1 := performRequest("GET", "/cache_aborted", router)
	time.Sleep(time.Millisecond * 500)
	w2 := performRequest("GET", "/cache_aborted", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.NotNil(t, w1.Header()["Content-Type"])
	assert.NotNil(t, w2.Header()["Content-Type"])
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageWithoutHeader400(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_400", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.String(400, strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_400", router)
	time.Sleep(time.Millisecond * 500)
	w2 := performRequest("GET", "/cache_400", router)

	assert.Equal(t, 400, w1.Code)
	assert.Equal(t, 400, w2.Code)
	assert.NotNil(t, w1.Header()["Content-Type"])
	assert.NotNil(t, w2.Header()["Content-Type"])
	assert.NotEqual(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageStatus207(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET("/cache_207", CachePage(store, time.Second*3, func(c *gin.Context) {
		c.String(207, strconv.FormatInt(time.Now().UnixNano(), 10))
	}))

	w1 := performRequest("GET", "/cache_207", router)
	time.Sleep(time.Millisecond * 500)
	w2 := performRequest("GET", "/cache_207", router)

	assert.Equal(t, 207, w1.Code)
	assert.Equal(t, 207, w2.Code)
	assert.Equal(t, w1.Body.String(), w2.Body.String())
}

func TestCachePageWithoutQuery(t *testing.T) {
	store := persistence.NewInMemoryStore(60 * time.Second)

	router := gin.New()
	router.GET(
		"/cache_without_query",
		CachePageWithoutQuery(store, time.Second*3, func(c *gin.Context) {
			c.String(200, "pong "+strconv.FormatInt(time.Now().UnixNano(), 10))
		}),
	)

	w1 := performRequest("GET", "/cache_without_query?foo=1", router)
	w2 := performRequest("GET", "/cache_without_query?foo=2", router)

	assert.Equal(t, 200, w1.Code)
	assert.Equal(t, 200, w2.Code)
	assert.Equal(t, w1.Body.String(), w2.Body.String())
}

func TestRegisterResponseCacheGob(t *testing.T) {
	RegisterResponseCacheGob()
	r := responseCache{Status: 200, Data: []byte("test")}
	mCache := new(bytes.Buffer)
	encCache := gob.NewEncoder(mCache)
	err := encCache.Encode(r)
	require.NoError(t, err)

	var decodedResp responseCache
	pCache := bytes.NewBuffer(mCache.Bytes())
	decCache := gob.NewDecoder(pCache)
	err = decCache.Decode(&decodedResp)
	assert.NoError(t, err)
}

func performRequest(method, target string, router *gin.Engine) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, r)
	return w
}

type memoryDelayStore struct {
	*persistence.InMemoryStore
}

func newDelayStore(defaultExpiration time.Duration) *memoryDelayStore {
	v := &memoryDelayStore{}
	v.InMemoryStore = persistence.NewInMemoryStore(defaultExpiration)
	return v
}

func (c *memoryDelayStore) Set(key string, value any, expires time.Duration) error {
	time.Sleep(time.Millisecond * 3)
	return c.InMemoryStore.Set(key, value, expires)
}

func (c *memoryDelayStore) Add(key string, value any, expires time.Duration) error {
	time.Sleep(time.Millisecond * 3)
	return c.InMemoryStore.Add(key, value, expires)
}

type failingGetStore struct {
	persistence.CacheStore
	err error
}

func (s failingGetStore) Get(string, any) error { return s.err }

func TestCachePageErrorMatching(t *testing.T) {
	originalOutput := log.Writer()
	var output bytes.Buffer
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(originalOutput) })

	decorators := map[string]func(persistence.CacheStore, time.Duration, gin.HandlerFunc) gin.HandlerFunc{
		"page":           CachePage,
		"without_query":  CachePageWithoutQuery,
		"without_header": CachePageWithoutHeader,
	}
	for name, decorate := range decorators {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				err    error
				logged bool
			}{
				{"miss", persistence.ErrCacheMiss, false},
				{"wrapped_miss", fmt.Errorf("lookup: %w", persistence.ErrCacheMiss), false},
				{"failure", errors.New("backend unavailable"), true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					output.Reset()
					store := failingGetStore{persistence.NewInMemoryStore(time.Minute), tc.err}
					router := gin.New()
					router.GET("/", decorate(store, time.Minute, func(c *gin.Context) {
						c.String(http.StatusOK, "fresh response")
					}))
					w := httptest.NewRecorder()
					router.ServeHTTP(
						w,
						httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil),
					)
					assert.Equal(t, http.StatusOK, w.Code)
					assert.Equal(t, "fresh response", w.Body.String())
					if tc.logged {
						assert.Contains(t, output.String(), tc.err.Error())
					} else {
						assert.Empty(t, output.String())
					}
				})
			}
		})
	}
}
