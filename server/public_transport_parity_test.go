//go:build unittest

package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/golang/glog"
	"github.com/gorilla/websocket"
	"github.com/trezor/blockbook/bchain/coins/eth"
	"github.com/trezor/blockbook/common"
	"github.com/trezor/blockbook/db"
	"github.com/trezor/blockbook/tests/dbtestdata"
)

func getJSON(t *testing.T, url string) interface{} {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %d %s", url, resp.StatusCode, body)
	}
	var v interface{}
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return v
}

func wsData(t *testing.T, ts *httptest.Server, method string, params interface{}) interface{} {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial(strings.Replace(ts.URL, "http://", "ws://", 1)+"/websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.WriteJSON(websocketReq{ID: "1", Method: method, Params: params}); err != nil {
		t.Fatal(err)
	}
	var res struct {
		Data interface{} `json:"data"`
	}
	if err := c.ReadJSON(&res); err != nil {
		t.Fatal(err)
	}
	if m, ok := res.Data.(map[string]interface{}); ok && m["error"] != nil {
		t.Fatalf("websocket %s %v: %v", method, params, m["error"])
	}
	return res.Data
}

// alike fails unless got equals want; with base, also unless the parameter under test changed the answer, so that a
// parameter both transports ignore does not pass.
func alike(t *testing.T, what string, want, got, base interface{}) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Errorf("%s:\nwant %v\ngot  %v", what, want, got)
	}
	if base != nil && reflect.DeepEqual(want, base) {
		t.Errorf("%s: the parameter does not change the answer, the comparison proves nothing", what)
	}
}

// Test_WebsocketAndRESTAnswerAlike_BitcoinType asks the same over both transports, with the parameters each used to
// read only on one side.
func Test_WebsocketAndRESTAnswerAlike_BitcoinType(t *testing.T) {
	parser, chain := setupChain(t)
	s, dbpath := setupPublicHTTPServer(parser, chain, t, false)
	defer closeAndDestroyPublicServer(t, s, dbpath)
	s.ConnectFullPublicInterface()
	ts := httptest.NewServer(s.https.Handler)
	defer ts.Close()

	// confirmed and gap: the fixture has no mempool, so only their reading is compared, not their effect
	alike(t, "getAccountUtxo confirmed, gap",
		getJSON(t, ts.URL+"/api/v2/utxo/"+dbtestdata.Xpub+"?confirmed=true&gap=5"),
		wsData(t, ts, "getAccountUtxo", map[string]interface{}{"descriptor": dbtestdata.Xpub, "confirmed": true, "gap": 5}),
		nil)

	alike(t, "getTransaction spending",
		getJSON(t, ts.URL+"/api/v2/tx/"+dbtestdata.TxidB1T1+"?spending=true"),
		wsData(t, ts, "getTransaction", map[string]interface{}{"txid": dbtestdata.TxidB1T1, "spending": true}),
		wsData(t, ts, "getTransaction", map[string]interface{}{"txid": dbtestdata.TxidB1T1}))

	for _, filter := range []string{"inputs", "outputs", "1"} {
		alike(t, "getAccountInfo filter "+filter,
			getJSON(t, ts.URL+"/api/v2/address/"+dbtestdata.Addr3+"?details=txids&pageSize=25&filter="+filter),
			wsData(t, ts, "getAccountInfo", map[string]interface{}{"descriptor": dbtestdata.Addr3, "details": "txids", "pageSize": 25, "filter": filter}),
			wsData(t, ts, "getAccountInfo", map[string]interface{}{"descriptor": dbtestdata.Addr3, "details": "txids", "pageSize": 25}))
	}
}

// Test_RESTReadsWebsocketParameterNames_BitcoinType asks REST by the websocket's name of a parameter too.
func Test_RESTReadsWebsocketParameterNames_BitcoinType(t *testing.T) {
	parser, chain := setupChain(t)
	// a current rate, for the secondary values
	s, dbpath := setupPublicHTTPServerWithFiatFixture(parser, chain, t, false, func(d *db.RocksDB) error {
		ticker := common.CurrencyRatesTicker{Timestamp: time.Unix(1700000000, 0).UTC(), Rates: map[string]float32{"usd": 2}}
		if err := insertFiatRate(ticker.Timestamp.Format(db.FiatRatesTimeFormat), ticker.Rates, nil, d); err != nil {
			return err
		}
		return d.FiatRatesStoreSpecialTickers("CurrentTickers", &[]common.CurrencyRatesTicker{ticker})
	})
	defer closeAndDestroyPublicServer(t, s, dbpath)
	s.ConnectFullPublicInterface()
	ts := httptest.NewServer(s.https.Handler)
	defer ts.Close()

	for _, path := range []string{"/api/v2/address/" + dbtestdata.Addr1, "/api/v2/xpub/" + dbtestdata.Xpub} {
		alike(t, path+" secondaryCurrency",
			getJSON(t, ts.URL+path+"?secondary=usd"),
			getJSON(t, ts.URL+path+"?secondaryCurrency=usd"),
			getJSON(t, ts.URL+path))
	}
	history := "/api/v2/balancehistory/" + dbtestdata.Addr5
	alike(t, "balancehistory currencies",
		getJSON(t, ts.URL+history+"?fiatcurrency=usd"),
		getJSON(t, ts.URL+history+"?currencies=usd"),
		getJSON(t, ts.URL+history))
	// the websocket asks for several currencies at once
	alike(t, "balancehistory several currencies",
		wsData(t, ts, "getBalanceHistory", map[string]interface{}{"descriptor": dbtestdata.Addr5, "currencies": []string{"usd", "eur"}}),
		getJSON(t, ts.URL+history+"?currencies=usd,eur"),
		getJSON(t, ts.URL+history+"?currencies=usd"))
}

func Test_RESTReadsWebsocketParameterNames_EthereumType(t *testing.T) {
	timeNow = fixedTimeNow
	parser := eth.NewEthereumParser(1, true)
	chain, err := dbtestdata.NewFakeBlockChainEthereumType(parser)
	if err != nil {
		glog.Fatal("fakechain: ", err)
	}
	s, dbpath := setupPublicHTTPServer(parser, chain, t, false)
	defer closeAndDestroyPublicServer(t, s, dbpath)
	s.ConnectFullPublicInterface()
	ts := httptest.NewServer(s.https.Handler)
	defer ts.Close()

	address := ts.URL + "/api/v2/address/" + dbtestdata.EthAddr7b + "?details=txs"
	alike(t, "address contractFilter",
		getJSON(t, address+"&contract=0x"+dbtestdata.EthAddrContract4a),
		getJSON(t, address+"&contractFilter=0x"+dbtestdata.EthAddrContract4a),
		getJSON(t, address))
}
