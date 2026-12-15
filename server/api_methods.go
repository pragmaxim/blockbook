package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/golang/glog"
	"github.com/trezor/blockbook/api"
	"github.com/trezor/blockbook/bchain"
	"github.com/trezor/blockbook/common"
	"github.com/trezor/blockbook/db"
)

// An operation served by both the websocket and the REST interface is described once, as an apiMethod: the one
// request type both transports read into, the one function that answers it, and how each transport reads its request
// and writes its answer. A transport difference is therefore a visible difference between two parsers or two answer
// encoders of the same entry, never a second implementation. Operations each transport serves on its own are listed
// in wsSeparateMethods with the reason.

// apiBackend is what an operation reads, whichever transport asked for it.
type apiBackend struct {
	worker *api.Worker
	chain  bchain.BlockChain
	db     *db.RocksDB
	// view counts a REST view of the operation (ExplorerViews); websocket requests are counted by onRequest.
	view func(action string)
}

func (s *PublicServer) apiBackend() *apiBackend {
	return &apiBackend{worker: s.api, chain: s.chain, db: s.db, view: func(action string) {
		s.metrics.ExplorerViews.With(common.Labels{"action": action}).Inc()
	}}
}

func (s *WebsocketServer) apiBackend() *apiBackend {
	return &apiBackend{worker: s.api, chain: s.chain, db: s.db, view: func(string) {}}
}

// errNoResponse makes a websocket request end without an answer, as when its channel was closed.
var errNoResponse = errors.New("no response")

// apiMethod is one operation both transports serve: P is its request, R its answer.
type apiMethod[P, R any] struct {
	// ws is the websocket method name.
	ws string
	// parseWS reads the websocket params.
	parseWS func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (P, error)
	// wsAnswer writes the answer for the websocket; nil writes it as it is.
	wsAnswer func(R) interface{}
	// rest are its REST routes, each below api/, api/v1/ and api/v2/.
	rest []restRoute[P, R]
	// run answers the request, the same for both transports.
	run func(b *apiBackend, p P) (R, error)
}

// restRoute reads one REST route's request into P and writes R as that route answers it.
type restRoute[P, R any] struct {
	path  string
	parse func(s *PublicServer, r *http.Request) (P, error)
	// answer writes the answer, or maps the error, for apiVersion; nil writes it as it is.
	answer func(s *PublicServer, p P, res R, err error, apiVersion int) (interface{}, error)
}

// apiOperation is an apiMethod of any request and answer types.
type apiOperation interface {
	wsMethod() string
	restPaths() []string
	serveWS(s *WebsocketServer, c *websocketChannel, req *WsReq) (interface{}, error)
}

func (m *apiMethod[P, R]) wsMethod() string { return m.ws }

func (m *apiMethod[P, R]) restPaths() []string {
	paths := make([]string, len(m.rest))
	for i, route := range m.rest {
		paths[i] = route.path
	}
	return paths
}

func (m *apiMethod[P, R]) serveWS(s *WebsocketServer, c *websocketChannel, req *WsReq) (interface{}, error) {
	p, err := m.parseWS(s, c, req.Params)
	if err == errNoResponse {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	res, err := m.run(s.apiBackend(), p)
	if err != nil {
		return nil, err
	}
	if m.wsAnswer != nil {
		return m.wsAnswer(res), nil
	}
	return res, nil
}

// serveREST answers the REST route of m at path.
func serveREST[P, R any](s *PublicServer, m *apiMethod[P, R], path string, r *http.Request, apiVersion int) (interface{}, error) {
	for _, route := range m.rest {
		if route.path != path {
			continue
		}
		p, err := route.parse(s, r)
		if err != nil {
			return nil, err
		}
		res, err := m.run(s.apiBackend(), p)
		if route.answer != nil {
			return route.answer(s, p, res, err, apiVersion)
		}
		return res, err
	}
	panic("server: " + m.ws + " has no REST route " + path)
}

// apiMethods are the operations both transports serve, each registered for the websocket by init and routed for REST
// by ConnectFullPublicInterface; TestAPIMethodsAreServedByBothTransports keeps the two in step.
var apiMethods = []apiOperation{
	accountInfoMethod,
	accountUtxoMethod,
	balanceHistoryMethod,
	transactionMethod,
	transactionSpecificMethod,
	blockHashMethod,
	blockMethod,
	sendTransactionMethod,
	contractInfoMethod,
}

// wsSeparateMethods are the websocket methods that are not an apiMethod, by why.
var wsSeparateMethods = map[string]string{
	"getInfo":                   "REST api/ answers the system info (api.SystemInfo), a different document",
	"estimateFee":               "REST estimatefee/ answers one fee per kB as a decimal string, the websocket fees per unit and per tx of several targets",
	"longTermFeeRate":           "websocket only",
	"getCurrentFiatRates":       "REST tickers/ and multi-tickers/ read their own parameters",
	"getFiatRatesForTimestamps": "REST tickers/ and multi-tickers/ read their own parameters",
	"getFiatRatesTickersList":   "REST tickers-list/ reads its own parameters",
	"getMempoolFilters":         "websocket only",
	"getBlockFilter":            "REST block-filters/ answers a range of blocks",
	"getBlockFiltersBatch":      "REST block-filters/ answers a range of blocks",
	"rpcCall":                   "websocket only",
	"ping":                      "websocket only",
	"subscribeNewBlock":         "a subscription, websocket only",
	"unsubscribeNewBlock":       "a subscription, websocket only",
	"subscribeNewTransaction":   "a subscription, websocket only",
	"unsubscribeNewTransaction": "a subscription, websocket only",
	"subscribeAddresses":        "a subscription, websocket only",
	"unsubscribeAddresses":      "a subscription, websocket only",
	"subscribeFiatRates":        "a subscription, websocket only",
	"unsubscribeFiatRates":      "a subscription, websocket only",
}

func init() {
	for _, m := range apiMethods {
		if _, ok := requestHandlers[m.wsMethod()]; ok {
			panic("server: websocket method " + m.wsMethod() + " is registered twice")
		}
		requestHandlers[m.wsMethod()] = m.serveWS
	}
}

// pathParam is the request path after the last occurrence of marker, empty when there is none.
func pathParam(r *http.Request, marker string) string {
	if i := strings.LastIndex(r.URL.Path, marker); i > 0 {
		return r.URL.Path[i+len(marker):]
	}
	return ""
}

// descriptorKind is what a descriptor of an account request is read as.
type descriptorKind int

const (
	// descriptorAny is an xpub, else an address.
	descriptorAny descriptorKind = iota
	descriptorAddress
	descriptorXpub
)

type accountInfoParams struct {
	descriptor string
	kind       descriptorKind
	page       int
	pageSize   int
	details    api.AccountDetails
	filter     *api.AddressFilter
	gap        int
	secondary  string
}

var accountInfoMethod = &apiMethod[accountInfoParams, *api.Address]{
	ws: "getAccountInfo",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (accountInfoParams, error) {
		r, err := unmarshalGetAccountInfoRequest(params)
		if err != nil {
			return accountInfoParams{}, err
		}
		if s.is.WsGetAccountInfoLimit > 0 {
			c.getAddressInfoDescriptorsMux.Lock()
			c.getAddressInfoDescriptors[r.Descriptor] = struct{}{}
			l := len(c.getAddressInfoDescriptors)
			c.getAddressInfoDescriptorsMux.Unlock()
			if l > s.is.WsGetAccountInfoLimit {
				if s.closeChannel(c, "limit_exceeded") {
					glog.Info("Client ", c.id, " exceeded getAddressInfo limit, ", c.ip)
					s.is.AddWsLimitExceedingIP(c.ip)
				}
				return accountInfoParams{}, errNoResponse
			}
		}
		if err := s.api.ValidateProtocolsForChain(r.Protocols); err != nil {
			return accountInfoParams{}, err
		}
		var details api.AccountDetails
		switch r.Details {
		case "tokens":
			details = api.AccountDetailsTokens
		case "tokenBalances":
			details = api.AccountDetailsTokenBalances
		case "txids":
			details = api.AccountDetailsTxidHistory
		case "txslight":
			details = api.AccountDetailsTxHistoryLight
		case "txs":
			details = api.AccountDetailsTxHistory
		default:
			details = api.AccountDetailsBasic
		}
		var tokensToReturn api.TokensToReturn
		switch r.Tokens {
		case "used":
			tokensToReturn = api.TokensToReturnUsed
		case "nonzero":
			tokensToReturn = api.TokensToReturnNonzeroBalance
		default:
			tokensToReturn = api.TokensToReturnDerived
		}
		page, pageSize := sanitizeAccountPagingParams(r.Page, r.PageSize, txsOnPage, txsInAPI)
		return accountInfoParams{
			descriptor: r.Descriptor,
			kind:       descriptorAny,
			page:       page,
			pageSize:   pageSize,
			details:    details,
			filter: &api.AddressFilter{
				FromHeight:           uint32(r.FromHeight),
				ToHeight:             uint32(r.ToHeight),
				Contract:             r.ContractFilter,
				Vout:                 api.AddressFilterVoutOff,
				TokensToReturn:       tokensToReturn,
				Protocols:            r.Protocols,
				WithConfirmedNonce:   r.ConfirmedNonce,
				PrivatePendingNonces: privatePendingNonces(r.PrivatePending),
			},
			gap:       validateIntValue(r.Gap, 0, 0, maxGapValue),
			secondary: strings.ToLower(r.SecondaryCurrency),
		}, nil
	},
	rest: []restRoute[accountInfoParams, *api.Address]{
		{
			path: "address/",
			parse: func(s *PublicServer, r *http.Request) (accountInfoParams, error) {
				address := pathParam(r, "/")
				if len(address) == 0 {
					return accountInfoParams{}, api.NewAPIError("Missing address", true)
				}
				s.metrics.ExplorerViews.With(common.Labels{"action": "api-address"}).Inc()
				page, pageSize, details, filter, _, _ := s.getAddressQueryParams(r, api.AccountDetailsTxidHistory, txsInAPI)
				if err := s.api.ValidateProtocolsForChain(filter.Protocols); err != nil {
					return accountInfoParams{}, err
				}
				secondary := strings.ToLower(r.URL.Query().Get("secondary"))
				return accountInfoParams{descriptor: address, kind: descriptorAddress, page: page, pageSize: pageSize, details: details, filter: filter, secondary: secondary}, nil
			},
			answer: addressToVersion,
		},
		{
			path: "xpub/",
			parse: func(s *PublicServer, r *http.Request) (accountInfoParams, error) {
				xpub := pathParam(r, "xpub/")
				if len(xpub) == 0 {
					return accountInfoParams{}, api.NewAPIError("Missing xpub", true)
				}
				s.metrics.ExplorerViews.With(common.Labels{"action": "api-xpub"}).Inc()
				page, pageSize, details, filter, _, gap := s.getAddressQueryParams(r, api.AccountDetailsTxidHistory, txsInAPI)
				secondary := strings.ToLower(r.URL.Query().Get("secondary"))
				return accountInfoParams{descriptor: xpub, kind: descriptorXpub, page: page, pageSize: pageSize, details: details, filter: filter, gap: gap, secondary: secondary}, nil
			},
			answer: func(s *PublicServer, p accountInfoParams, address *api.Address, err error, apiVersion int) (interface{}, error) {
				if err == api.ErrUnsupportedXpub {
					err = api.NewAPIError("XPUB functionality is not supported", true)
				}
				return addressToVersion(s, p, address, err, apiVersion)
			},
		},
	},
	run: func(b *apiBackend, p accountInfoParams) (*api.Address, error) {
		switch p.kind {
		case descriptorAddress:
			return b.worker.GetAddress(p.descriptor, p.page, p.pageSize, p.details, p.filter, p.secondary)
		case descriptorXpub:
			return b.worker.GetXpubAddress(p.descriptor, p.page, p.pageSize, p.details, p.filter, p.gap, p.secondary)
		}
		a, err := b.worker.GetXpubAddress(p.descriptor, p.page, p.pageSize, p.details, p.filter, p.gap, p.secondary)
		if err != nil {
			return b.worker.GetAddress(p.descriptor, p.page, p.pageSize, p.details, p.filter, p.secondary)
		}
		return a, nil
	},
}

func addressToVersion(s *PublicServer, _ accountInfoParams, address *api.Address, err error, apiVersion int) (interface{}, error) {
	if err == nil && apiVersion == apiV1 {
		return s.api.AddressToV1(address), nil
	}
	return address, err
}

type accountUtxoParams struct {
	descriptor    string
	onlyConfirmed bool
	gap           int
}

var accountUtxoMethod = &apiMethod[accountUtxoParams, api.Utxos]{
	ws: "getAccountUtxo",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (accountUtxoParams, error) {
		r := WsAccountUtxoReq{}
		err := json.Unmarshal(params, &r)
		return accountUtxoParams{descriptor: r.Descriptor}, err
	},
	rest: []restRoute[accountUtxoParams, api.Utxos]{{
		path: "utxo/",
		parse: func(s *PublicServer, r *http.Request) (accountUtxoParams, error) {
			p := accountUtxoParams{descriptor: pathParam(r, "utxo/")}
			if c := r.URL.Query().Get("confirmed"); len(c) > 0 {
				var err error
				if p.onlyConfirmed, err = strconv.ParseBool(c); err != nil {
					return p, api.NewAPIError("Parameter 'confirmed' cannot be converted to boolean", true)
				}
			}
			p.gap = validateIntParam(r.URL.Query().Get("gap"), 0, 0, maxGapValue)
			return p, nil
		},
		answer: func(s *PublicServer, _ accountUtxoParams, utxo api.Utxos, err error, apiVersion int) (interface{}, error) {
			if err == nil && apiVersion == apiV1 {
				return s.api.AddressUtxoToV1(utxo), nil
			}
			return utxo, err
		},
	}},
	run: func(b *apiBackend, p accountUtxoParams) (api.Utxos, error) {
		utxo, err := b.worker.GetXpubUtxo(p.descriptor, p.onlyConfirmed, p.gap)
		if err == nil {
			b.view("api-xpub-utxo")
			return utxo, nil
		}
		b.view("api-address-utxo")
		return b.worker.GetAddressUtxo(p.descriptor, p.onlyConfirmed)
	},
}

type balanceHistoryParams struct {
	descriptor string
	from, to   int64
	currencies []string
	gap        int
	groupBy    uint32
	maxTxs     int
	transport  string
}

var balanceHistoryMethod = &apiMethod[balanceHistoryParams, api.BalanceHistories]{
	ws: "getBalanceHistory",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (balanceHistoryParams, error) {
		r := WsBalanceHistoryReq{}
		if err := json.Unmarshal(params, &r); err != nil {
			return balanceHistoryParams{}, err
		}
		if r.From <= 0 {
			r.From = 0
		}
		if r.To <= 0 {
			r.To = 0
		}
		if r.GroupBy <= 0 {
			r.GroupBy = 3600
		}
		return balanceHistoryParams{
			descriptor: r.Descriptor, from: r.From, to: r.To, currencies: r.Currencies, gap: r.Gap, groupBy: r.GroupBy,
			maxTxs: s.is.BalanceHistoryMaxTxsWS, transport: api.BalanceHistoryTransportWS,
		}, nil
	},
	rest: []restRoute[balanceHistoryParams, api.BalanceHistories]{{
		path: "balancehistory/",
		parse: func(s *PublicServer, r *http.Request) (balanceHistoryParams, error) {
			p := balanceHistoryParams{descriptor: pathParam(r, "/"), maxTxs: s.is.BalanceHistoryMaxTxsREST, transport: api.BalanceHistoryTransportREST}
			p.gap = validateIntParam(r.URL.Query().Get("gap"), 0, 0, maxGapValue)
			var err error
			if from := r.URL.Query().Get("from"); from != "" {
				if p.from, err = strconv.ParseInt(from, 10, 64); err != nil {
					return p, err
				}
			}
			if to := r.URL.Query().Get("to"); to != "" {
				if p.to, err = strconv.ParseInt(to, 10, 64); err != nil {
					return p, err
				}
			}
			groupBy, err := strconv.ParseUint(r.URL.Query().Get("groupBy"), 10, 32)
			if err != nil || groupBy == 0 {
				groupBy = 3600
			}
			p.groupBy = uint32(groupBy)
			if fiat := r.URL.Query().Get("fiatcurrency"); fiat != "" {
				p.currencies = []string{fiat}
			}
			return p, nil
		},
	}},
	run: func(b *apiBackend, p balanceHistoryParams) (api.BalanceHistories, error) {
		history, err := b.worker.GetXpubBalanceHistory(p.descriptor, p.from, p.to, p.currencies, p.gap, p.groupBy, p.maxTxs, p.transport)
		if err == nil {
			b.view("api-xpub-balancehistory")
			return history, nil
		}
		// a public error of the xpub path (e.g. the range spans too many transactions) is definitive for a valid xpub,
		// retrying it as an address would mask it with an address-parse error
		if apiErr, ok := err.(*api.APIError); ok && apiErr.Public {
			return history, err
		}
		b.view("api-address-balancehistory")
		return b.worker.GetBalanceHistory(p.descriptor, p.from, p.to, p.currencies, p.groupBy, p.maxTxs, p.transport)
	},
}

type transactionParams struct {
	txid     string
	spending bool
}

var transactionMethod = &apiMethod[transactionParams, *api.Tx]{
	ws: "getTransaction",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (transactionParams, error) {
		r := WsTransactionReq{}
		err := json.Unmarshal(params, &r)
		return transactionParams{txid: r.Txid}, err
	},
	rest: []restRoute[transactionParams, *api.Tx]{{
		path: "tx/",
		parse: func(s *PublicServer, r *http.Request) (transactionParams, error) {
			p := transactionParams{txid: pathParam(r, "/")}
			if len(p.txid) == 0 {
				return p, api.NewAPIError("Missing txid", true)
			}
			s.metrics.ExplorerViews.With(common.Labels{"action": "api-tx"}).Inc()
			if spending := r.URL.Query().Get("spending"); len(spending) > 0 {
				var err error
				if p.spending, err = strconv.ParseBool(spending); err != nil {
					return p, api.NewAPIError("Parameter 'spending' cannot be converted to boolean", true)
				}
			}
			return p, nil
		},
		answer: func(s *PublicServer, _ transactionParams, tx *api.Tx, err error, apiVersion int) (interface{}, error) {
			if err == nil && apiVersion == apiV1 {
				return s.api.TxToV1(tx), nil
			}
			return tx, err
		},
	}},
	run: func(b *apiBackend, p transactionParams) (*api.Tx, error) {
		return b.worker.GetTransaction(p.txid, p.spending, false)
	},
}

var transactionSpecificMethod = &apiMethod[string, json.RawMessage]{
	ws: "getTransactionSpecific",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (string, error) {
		r := WsTransactionSpecificReq{}
		err := json.Unmarshal(params, &r)
		return r.Txid, err
	},
	rest: []restRoute[string, json.RawMessage]{{
		path: "tx-specific/",
		parse: func(s *PublicServer, r *http.Request) (string, error) {
			txid := pathParam(r, "/")
			if len(txid) == 0 {
				return txid, api.NewAPIError("Missing txid", true)
			}
			s.metrics.ExplorerViews.With(common.Labels{"action": "api-tx-specific"}).Inc()
			return txid, nil
		},
		answer: func(s *PublicServer, txid string, tx json.RawMessage, err error, apiVersion int) (interface{}, error) {
			if err == bchain.ErrTxNotFound {
				return nil, api.NewAPIError(fmt.Sprintf("Transaction '%v' not found", txid), true)
			}
			return tx, err
		},
	}},
	run: func(b *apiBackend, txid string) (json.RawMessage, error) {
		return b.chain.GetTransactionSpecific(&bchain.Tx{Txid: txid})
	},
}

// blockHashParams asks for the hash of the block at height, or of the best block.
type blockHashParams struct {
	height int
	best   bool
}

var blockHashMethod = &apiMethod[blockHashParams, string]{
	ws: "getBlockHash",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (blockHashParams, error) {
		r := WsBlockHashReq{}
		err := json.Unmarshal(params, &r)
		return blockHashParams{height: r.Height}, err
	},
	wsAnswer: func(hash string) interface{} {
		return &WsBlockHashRes{Hash: hash}
	},
	rest: []restRoute[blockHashParams, string]{{
		path: "block-index/",
		parse: func(s *PublicServer, r *http.Request) (blockHashParams, error) {
			height, err := strconv.Atoi(pathParam(r, "/"))
			if err != nil || height < 0 {
				return blockHashParams{best: true}, nil
			}
			return blockHashParams{height: height}, nil
		},
		answer: func(s *PublicServer, _ blockHashParams, hash string, err error, apiVersion int) (interface{}, error) {
			type resBlockIndex struct {
				BlockHash string `json:"blockHash"`
			}
			if err != nil {
				glog.Error(err)
				return nil, err
			}
			return resBlockIndex{BlockHash: hash}, nil
		},
	}},
	run: func(b *apiBackend, p blockHashParams) (string, error) {
		if p.best {
			_, hash, err := b.db.GetBestBlock()
			return hash, err
		}
		return b.db.GetBlockHash(uint32(p.height))
	},
}

type blockParams struct {
	id       string
	page     int
	pageSize int
}

var blockMethod = &apiMethod[blockParams, *api.Block]{
	ws: "getBlock",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (blockParams, error) {
		if !s.is.ExtendedIndex {
			return blockParams{}, errors.New("Not supported")
		}
		r := WsBlockReq{}
		if err := json.Unmarshal(params, &r); err != nil {
			return blockParams{}, err
		}
		page, pageSize := sanitizePagingParams(r.Page, r.PageSize, maxWebsocketBlockPageSize, maxWebsocketBlockPageSize)
		return blockParams{id: r.Id, page: page, pageSize: pageSize}, nil
	},
	rest: []restRoute[blockParams, *api.Block]{{
		path: "block/",
		parse: func(s *PublicServer, r *http.Request) (blockParams, error) {
			s.metrics.ExplorerViews.With(common.Labels{"action": "api-block"}).Inc()
			// every tx on a page is materialized from the tx cache or the backend, so a caller that only needs a few
			// txs of a busy block (e.g. a sampler) must be able to shrink the page
			return blockParams{
				id:       pathParam(r, "/"),
				page:     validateIntParam(r.URL.Query().Get("page"), 0, 0, maxPageNumber),
				pageSize: validateIntParam(r.URL.Query().Get("pageSize"), txsInAPI, 1, txsInAPI),
			}, nil
		},
		answer: func(s *PublicServer, _ blockParams, block *api.Block, err error, apiVersion int) (interface{}, error) {
			if err == nil && apiVersion == apiV1 {
				return s.api.BlockToV1(block), nil
			}
			return block, err
		},
	}},
	run: func(b *apiBackend, p blockParams) (*api.Block, error) {
		return b.worker.GetBlock(p.id, p.page, p.pageSize)
	},
}

type sendTransactionParams struct {
	hex                   string
	disableAlternativeRPC bool
}

var sendTransactionMethod = &apiMethod[sendTransactionParams, resultSendTransaction]{
	ws: "sendTransaction",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (sendTransactionParams, error) {
		r := WsSendTransactionReq{}
		err := json.Unmarshal(params, &r)
		return sendTransactionParams{hex: r.Hex, disableAlternativeRPC: r.DisableAlternativeRPC}, err
	},
	rest: []restRoute[sendTransactionParams, resultSendTransaction]{{
		path: "sendtx/",
		parse: func(s *PublicServer, r *http.Request) (sendTransactionParams, error) {
			s.metrics.ExplorerViews.With(common.Labels{"action": "api-sendtx"}).Inc()
			var hex string
			if r.Method == http.MethodPost {
				if r.ContentLength > maxSendTxBodyBytes {
					return sendTransactionParams{}, api.NewAPIError("Tx blob too large", true)
				}
				var err error
				if hex, err = readSendTxHexFromBody(r.Body, maxSendTxBodyBytes); err != nil {
					return sendTransactionParams{}, err
				}
			} else {
				hex = pathParam(r, "/")
			}
			if len(hex) == 0 {
				return sendTransactionParams{}, api.NewAPIError("Missing tx blob", true)
			}
			return sendTransactionParams{hex: hex}, nil
		},
		answer: func(s *PublicServer, _ sendTransactionParams, res resultSendTransaction, err error, apiVersion int) (interface{}, error) {
			if err != nil {
				return nil, api.NewAPIError(err.Error(), true)
			}
			return res, nil
		},
	}},
	run: func(b *apiBackend, p sendTransactionParams) (resultSendTransaction, error) {
		txid, err := b.chain.SendRawTransaction(p.hex, p.disableAlternativeRPC)
		return resultSendTransaction{Result: txid}, err
	},
}

type contractInfoParams struct {
	contract  string
	currency  string
	protocols []string
}

var contractInfoMethod = &apiMethod[contractInfoParams, *api.ContractInfoResult]{
	ws: "getContractInfo",
	parseWS: func(s *WebsocketServer, c *websocketChannel, params json.RawMessage) (contractInfoParams, error) {
		r := WsContractInfoReq{}
		err := json.Unmarshal(params, &r)
		return contractInfoParams{contract: r.Contract, currency: strings.ToLower(r.Currency), protocols: r.Protocols}, err
	},
	rest: []restRoute[contractInfoParams, *api.ContractInfoResult]{{
		path: "contract/",
		parse: func(s *PublicServer, r *http.Request) (contractInfoParams, error) {
			contract := pathParam(r, "contract/")
			if len(contract) == 0 {
				return contractInfoParams{}, api.NewAPIError("Missing contract", true)
			}
			s.metrics.ExplorerViews.With(common.Labels{"action": "api-contract"}).Inc()
			return contractInfoParams{
				contract:  contract,
				currency:  strings.ToLower(r.URL.Query().Get("currency")),
				protocols: parseProtocolsQuery(r.URL.Query()["protocols"]),
			}, nil
		},
	}},
	run: func(b *apiBackend, p contractInfoParams) (*api.ContractInfoResult, error) {
		return b.worker.GetContractInfoData(p.contract, p.currency, p.protocols)
	},
}
