//go:build unittest

package server

import (
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/trezor/blockbook/api"
)

// TestAPIMethodsAreServedByBothTransports keeps the websocket and REST interfaces in step: every websocket method is
// either an apiMethod, routed for REST too, or listed in wsSeparateMethods with the reason it is not.
func TestAPIMethodsAreServedByBothTransports(t *testing.T) {
	parser, chain := setupChain(t)
	s, dbpath := setupPublicHTTPServer(parser, chain, t, false)
	defer closeAndDestroyPublicServer(t, s, dbpath)
	s.ConnectFullPublicInterface()

	registered := map[string]bool{}
	for _, m := range apiMethods {
		name := m.wsMethod()
		if registered[name] {
			t.Errorf("%s is in apiMethods twice", name)
		}
		registered[name] = true
		if _, ok := wsSeparateMethods[name]; ok {
			t.Errorf("%s is both an apiMethod and in wsSeparateMethods", name)
		}
		if requestHandlers[name] == nil {
			t.Errorf("%s is not served on the websocket", name)
		}
		if len(m.restPaths()) == 0 {
			t.Errorf("%s has no REST route, list it in wsSeparateMethods instead", name)
		}
		for _, path := range m.restPaths() {
			for _, prefix := range []string{"/api/", "/api/v2/"} {
				_, pattern := s.serveMux.Handler(httptest.NewRequest("GET", prefix+path+"x", nil))
				if pattern != prefix+path {
					t.Errorf("%s: REST %s%s is not routed, got pattern %q", name, prefix, path, pattern)
				}
			}
		}
	}
	for name := range requestHandlers {
		if !registered[name] && wsSeparateMethods[name] == "" {
			t.Errorf("websocket method %s is neither in apiMethods nor in wsSeparateMethods", name)
		}
	}
}

// parsesAlike asserts that a websocket request and a REST request of m, asking the same, are read into the same
// request, once declared aligns the fields in which the two transports differ on purpose.
func parsesAlike[P, R any](t *testing.T, s *PublicServer, m *apiMethod[P, R], wsParams string, restPath string, restURL string, declared func(ws *P, rest *P)) {
	t.Helper()
	c := &websocketChannel{getAddressInfoDescriptors: map[string]struct{}{}}
	ws, err := m.parseWS(s.websocket, c, json.RawMessage(wsParams))
	if err != nil {
		t.Fatalf("%s: websocket %s: %v", m.ws, wsParams, err)
	}
	var route *restRoute[P, R]
	for i := range m.rest {
		if m.rest[i].path == restPath {
			route = &m.rest[i]
		}
	}
	if route == nil {
		t.Fatalf("%s has no REST route %s", m.ws, restPath)
	}
	rest, err := route.parse(s, httptest.NewRequest("GET", restURL, nil))
	if err != nil {
		t.Fatalf("%s: REST %s: %v", m.ws, restURL, err)
	}
	if declared != nil {
		declared(&ws, &rest)
	}
	if !reflect.DeepEqual(ws, rest) {
		t.Errorf("%s: websocket %s reads as\n%+v\nREST %s as\n%+v", m.ws, wsParams, ws, restURL, rest)
	}
}

func TestAPIMethodsParseTheSameRequestAlike(t *testing.T) {
	parser, chain := setupChain(t)
	s, dbpath := setupPublicHTTPServer(parser, chain, t, false)
	defer closeAndDestroyPublicServer(t, s, dbpath)

	const xpub = "upub5E1xjDmZ7Hhej6LPpS8duATdKXnRYui7bDYj6ehfFGzWDZtmCmQkZhc3Zb7kgRLtHWd16QFxyP86JKL3ShZEBFX88aciJ3xyocuyhZZ8g6q"
	parsesAlike(t, s, accountInfoMethod,
		`{"descriptor":"`+xpub+`","details":"txs","tokens":"used","page":2,"pageSize":10,"from":100,"to":200,"contractFilter":"c","secondaryCurrency":"USD","gap":5}`,
		"xpub/", "/api/v2/xpub/"+xpub+"?details=txs&tokens=used&page=2&pageSize=10&from=100&to=200&contract=c&secondary=USD&gap=5",
		// the websocket reads a descriptor as an xpub, else an address; REST has a route for each
		func(ws, rest *accountInfoParams) { ws.kind = rest.kind })
	parsesAlike(t, s, accountUtxoMethod, `{"descriptor":"`+xpub+`"}`, "utxo/", "/api/v2/utxo/"+xpub, nil)
	parsesAlike(t, s, balanceHistoryMethod,
		`{"descriptor":"`+xpub+`","from":1,"to":2,"currencies":["usd"],"gap":5,"groupBy":60}`,
		"balancehistory/", "/api/v2/balancehistory/"+xpub+"?from=1&to=2&fiatcurrency=usd&gap=5&groupBy=60",
		// each transport has its own cap of the txs aggregated, and its own metrics
		func(ws, rest *balanceHistoryParams) {
			if ws.maxTxs != s.is.BalanceHistoryMaxTxsWS || ws.transport != api.BalanceHistoryTransportWS {
				t.Errorf("websocket balance history is capped at %d (%s)", ws.maxTxs, ws.transport)
			}
			if rest.maxTxs != s.is.BalanceHistoryMaxTxsREST || rest.transport != api.BalanceHistoryTransportREST {
				t.Errorf("REST balance history is capped at %d (%s)", rest.maxTxs, rest.transport)
			}
			ws.maxTxs, ws.transport = rest.maxTxs, rest.transport
		})
	parsesAlike(t, s, transactionMethod, `{"txid":"abcd"}`, "tx/", "/api/v2/tx/abcd", nil)
	parsesAlike(t, s, transactionSpecificMethod, `{"txid":"abcd"}`, "tx-specific/", "/api/v2/tx-specific/abcd", nil)
	parsesAlike(t, s, blockHashMethod, `{"height":7}`, "block-index/", "/api/v2/block-index/7", nil)
	parsesAlike(t, s, sendTransactionMethod, `{"hex":"0100"}`, "sendtx/", "/api/v2/sendtx/0100", nil)
	parsesAlike(t, s, contractInfoMethod, `{"contract":"c","currency":"USD"}`, "contract/", "/api/v2/contract/c?currency=USD", nil)

	es, edbpath := setupPublicHTTPServer(parser, chain, t, true)
	defer closeAndDestroyPublicServer(t, es, edbpath)
	parsesAlike(t, es, blockMethod, `{"id":"7","page":2,"pageSize":10}`, "block/", "/api/v2/block/7?page=2&pageSize=10", nil)
}
