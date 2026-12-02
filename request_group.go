package cache

import "sync"

/*
requestGroup coalesces requests that share a cache key while allowing requests
with different keys to execute concurrently.
*/
type requestGroup struct {
	mu    sync.Mutex
	calls map[string]*requestCall
}

/*
requestCall tracks the request currently responsible for a cache key.
*/
type requestCall struct {
	done   sync.WaitGroup
	result requestResult
}

/*
requestResult carries the response produced by the request that led a cache key.
*/
type requestResult struct {
	cache responseCache
	valid bool
}

/*
Do executes fn only when no request is already running for key. Other callers
wait for the running request to finish and then return false so they can read
the cache.
*/
func (g *requestGroup) Do(key string, fn func() responseCache) (bool, requestResult) {
	g.mu.Lock()
	if call, ok := g.calls[key]; ok {
		g.mu.Unlock()
		call.done.Wait()
		return false, call.result
	}

	call := &requestCall{}
	call.done.Add(1)
	if g.calls == nil {
		g.calls = make(map[string]*requestCall)
	}
	g.calls[key] = call
	g.mu.Unlock()

	result := requestResult{}
	deferred := func() {
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		call.result = result
		call.done.Done()
	}
	defer deferred()

	result = requestResult{
		cache: fn(),
		valid: true,
	}
	return true, result
}
