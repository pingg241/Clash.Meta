package route

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"github.com/metacubex/http"
)

const (
	maxConfigBody  = 16 << 20
	maxControlBody = 1 << 20
)

func decodeJSONBody(r *http.Request, dst any, limit int64) (err error, tooLarge bool) {
	return decodeJSONBodyWithShape(r, dst, limit, false)
}

func decodeJSONObjectBody(r *http.Request, dst any, limit int64) (err error, tooLarge bool) {
	return decodeJSONBodyWithShape(r, dst, limit, true)
}

func decodeJSONBodyWithShape(r *http.Request, dst any, limit int64, objectOnly bool) (err error, tooLarge bool) {
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return err, false
	}
	if int64(len(data)) > limit {
		return errBodyTooLarge, true
	}
	if objectOnly {
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return errExpectedJSONObject, false
		}
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(dst); err != nil {
		return err, false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			err = errTrailingJSONValue
		}
		return err, false
	}
	return nil, false
}

var errBodyTooLarge = errors.New("request body exceeds limit")
var errTrailingJSONValue = errors.New("request body contains multiple JSON values")
var errExpectedJSONObject = errors.New("request body must contain a JSON object")
