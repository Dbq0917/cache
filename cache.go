/*
Package cache provides middleware and utilities for HTTP response caching in Gin web applications.
It supports pluggable cache stores, cache key generation, and decorators for page and site-level caching.
*/
package cache

import (
	"encoding/gob"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-contrib/cache/persistence"

	"github.com/cespare/xxhash/v2"
	"github.com/gin-gonic/gin"
)

const (
	CACHE_MIDDLEWARE_KEY = "gincontrib.cache" //nolint:staticcheck // ST1003: public const kept for backward compatibility
)

var PageCachePrefix = "gincontrib.page.cache"

/*
responseCache stores the HTTP response status, headers, and body data for caching.
*/
type responseCache struct {
	Status int
	Header http.Header
	Data   []byte
}

/*
RegisterResponseCacheGob registers the responseCache type with the encoding/gob package.
This is required for gob-based cache stores to serialize/deserialize cached responses.
*/
func RegisterResponseCacheGob() {
	gob.Register(responseCache{})
}

/*
cachedWriter is a Gin ResponseWriter wrapper that intercepts writes to cache the response.
It stores the response status, headers, and body, and writes them to the configured cache store.
*/
type cachedWriter struct {
	gin.ResponseWriter
	status  int
	written bool
	store   persistence.CacheStore
	expire  time.Duration
	key     string
	data    []byte
}

var _ gin.ResponseWriter = &cachedWriter{}

/*
CreateKey generates a cache key for the given string using the package-specific prefix.
*/
func CreateKey(u string) string {
	return generateCacheKey(PageCachePrefix, u)
}

/*
pageCacheKey generates the cache key for a page request.
*/
func pageCacheKey(c *gin.Context) string {
	return CreateKey(c.Request.URL.RequestURI())
}

/*
hasherPool is a sync.Pool of xxhash.Digest objects for efficient hash computation.
*/
var hasherPool = sync.Pool{
	New: func() any {
		return xxhash.New()
	},
}

/*
builderPool is a sync.Pool of strings.Builder objects for efficient string concatenation.
*/
var builderPool = sync.Pool{
	New: func() any {
		return &strings.Builder{}
	},
}

/*
generateCacheKey creates a cache key by hashing the input string and prepending the given prefix.
It uses object pools for hashers and string builders to reduce allocations.
*/
func generateCacheKey(prefix, u string) string {
	h := hasherPool.Get().(*xxhash.Digest)
	h.Reset()
	_, _ = io.WriteString(h, u)
	key := hex.EncodeToString(h.Sum(nil))
	hasherPool.Put(h)

	builder := builderPool.Get().(*strings.Builder)
	builder.Reset()
	builder.WriteString(prefix)
	builder.WriteString(":")
	builder.WriteString(key)
	result := builder.String()
	builderPool.Put(builder)
	return result
}

/*
newCachedWriter constructs a new cachedWriter wrapping the given Gin ResponseWriter.
*/
func newCachedWriter(
	store persistence.CacheStore,
	expire time.Duration,
	writer gin.ResponseWriter,
	key string,
) *cachedWriter {
	return &cachedWriter{
		ResponseWriter: writer,
		store:          store,
		expire:         expire,
		key:            key,
	}
}

/*
WriteHeader sets the HTTP status code and marks the response as written.
*/
func (w *cachedWriter) WriteHeader(code int) {
	w.status = code
	w.written = true
	w.ResponseWriter.WriteHeader(code)
}

/*
Status returns the current HTTP status code of the response.
*/
func (w *cachedWriter) Status() int {
	return w.ResponseWriter.Status()
}

/*
Written reports whether the response has been written.
*/
func (w *cachedWriter) Written() bool {
	return w.ResponseWriter.Written()
}

/*
Write writes data to the underlying ResponseWriter and caches the response if status < 300.
If a previous cache entry exists, it appends the new data to the cached data.
*/
func (w *cachedWriter) Write(data []byte) (int, error) {
	ret, err := w.ResponseWriter.Write(data)
	if err == nil {
		w.data = append(w.data, data...)

		store := w.store
		var cache responseCache
		if err := store.Get(w.key, &cache); err == nil {
			data = append(cache.Data, data...)
		}

		// Cache responses with a status code < 300
		if w.Status() < 300 {
			val := responseCache{
				w.Status(),
				w.Header(),
				data,
			}
			err = store.Set(w.key, val, w.expire)
			// if err != nil {
			// 	// need logger
			// }
		}
	}
	return ret, err
}

/*
WriteString writes a string to the underlying ResponseWriter and caches the response if status < 300.
*/
func (w *cachedWriter) WriteString(data string) (n int, err error) {
	return w.Write([]byte(data))
}

/*
snapshot captures the response written through this writer.
*/
func (w *cachedWriter) snapshot() responseCache {
	status := w.ResponseWriter.Status()
	if status == 0 {
		status = w.status
	}
	return responseCache{
		Status: status,
		Header: w.Header().Clone(),
		Data:   append([]byte(nil), w.data...),
	}
}

/*
writeCachedResponse replays a cached response with the same status and body
that were produced by the origin handler.
*/
func writeCachedResponse(w gin.ResponseWriter, cache responseCache, includeHeader bool) {
	w.WriteHeader(cache.Status)
	if includeHeader {
		for k, vals := range cache.Header {
			for _, v := range vals {
				w.Header().Set(k, v)
			}
		}
	}
	_, _ = w.Write(cache.Data)
}

/*
Cache is a Gin middleware that injects the cache store into the request context.
*/
func Cache(store *persistence.CacheStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(CACHE_MIDDLEWARE_KEY, store)
		c.Next()
	}
}

/*
SiteCache is a Gin middleware that caches entire site responses based on the request URI.
If a cached response exists, it is written directly; otherwise, the request proceeds as normal.
*/
func SiteCache(store persistence.CacheStore, expire time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		var cache responseCache
		key := pageCacheKey(c)
		if err := store.Get(key, &cache); err != nil {
			c.Next()
		} else {
			writeCachedResponse(c.Writer, cache, true)
		}
	}
}

// CachePage is a decorator that caches the response of the given handler based on the request URI.
// If a cached response exists, it is served directly. Otherwise, the handler is executed and its response is cached.
// If the context is aborted, the cache entry is deleted.
//
//nolint:revive // exported func name kept for API compatibility
func CachePage(
	store persistence.CacheStore,
	expire time.Duration,
	handle gin.HandlerFunc,
) gin.HandlerFunc {
	return func(c *gin.Context) {
		cachePage(c, store, expire, pageCacheKey(c), handle, true, true)
	}
}

/*
cachePage serves a page from cache or executes the handler using the supplied key.
*/
func cachePage(
	c *gin.Context,
	store persistence.CacheStore,
	expire time.Duration,
	key string,
	handle gin.HandlerFunc,
	includeHeader bool,
	deleteAborted bool,
) responseCache {
	var cache responseCache
	if err := store.Get(key, &cache); err != nil {
		if !errors.Is(err, persistence.ErrCacheMiss) {
			log.Println(err.Error())
		}
		// Replace writer with cachedWriter to intercept response
		writer := newCachedWriter(store, expire, c.Writer, key)
		c.Writer = writer
		handle(c)

		// Drop caches of aborted contexts
		if deleteAborted && c.IsAborted() {
			_ = store.Delete(key)
		}
		return writer.snapshot()
	} else {
		writeCachedResponse(c.Writer, cache, includeHeader)
	}
	return cache
}

// CachePageWithoutQuery is a decorator that caches responses ignoring GET query parameters.
// The cache key is based only on the request path, so all queries to the same path share the cache.
//
//nolint:revive // exported func name kept for API compatibility
func CachePageWithoutQuery(
	store persistence.CacheStore,
	expire time.Duration,
	handle gin.HandlerFunc,
) gin.HandlerFunc {
	return func(c *gin.Context) {
		cachePage(c, store, expire, CreateKey(c.Request.URL.Path), handle, true, false)
	}
}

// CachePageAtomic is a decorator that coalesces concurrent cache misses for the same cache key.
// Requests with the same key wait for the first request to populate the cache, while requests with
// different keys execute concurrently.
//
//nolint:revive // exported func name kept for API compatibility
func CachePageAtomic(
	store persistence.CacheStore,
	expire time.Duration,
	handle gin.HandlerFunc,
) gin.HandlerFunc {
	var group requestGroup
	return func(c *gin.Context) {
		key := pageCacheKey(c)
		for {
			leader, result := group.Do(key, func() responseCache {
				return cachePage(c, store, expire, key, handle, true, true)
			})
			if leader {
				return
			}

			var cache responseCache
			if err := store.Get(key, &cache); err == nil {
				writeCachedResponse(c.Writer, cache, true)
				return
			} else if !errors.Is(err, persistence.ErrCacheMiss) {
				log.Println(err.Error())
			}
			if result.valid {
				writeCachedResponse(c.Writer, result.cache, true)
				return
			}
			// The leading request did not produce a cache entry, for example because
			// the handler returned an error. Try again as the leading request.
		}
	}
}

/*
CachePageWithoutHeader is a decorator that caches responses without restoring headers from the cache.
Only the status and body are restored from the cache.
*/
//nolint:revive // exported func name kept for API compatibility
func CachePageWithoutHeader(
	store persistence.CacheStore,
	expire time.Duration,
	handle gin.HandlerFunc,
) gin.HandlerFunc {
	return func(c *gin.Context) {
		cachePage(c, store, expire, pageCacheKey(c), handle, false, true)
	}
}
