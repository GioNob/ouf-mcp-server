package contracts

import (
	_ "embed"
	"encoding/json"
	"errors"
)

//go:embed ouf.codelist-exchange.v1/routes.json
var exchangeMatrix []byte

type ExchangeRoute struct{ From, Method, Path, Scope string }

func MCPExchangeRoutes() (map[string]ExchangeRoute, error) {
	var matrix struct{ Routes map[string]ExchangeRoute }
	if err := json.Unmarshal(exchangeMatrix, &matrix); err != nil {
		return nil, err
	}
	for name, r := range matrix.Routes {
		if r.From != "M" {
			delete(matrix.Routes, name)
		}
	}
	if len(matrix.Routes) == 0 {
		return nil, errors.New("missing MCP exchange routes")
	}
	return matrix.Routes, nil
}
