package loki

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/e2b-dev/infra/packages/shared/pkg/logs"
)

const (
	ResultTypeStreams = "streams"

	queryRangePath = "loki/api/v1/query_range"
	// Above the callers' request deadline, so that their deadline decides.
	queryTimeout   = 90 * time.Second
	statusSuccess  = "success"
	errorBodyLimit = 512
)

var errEntryShape = errors.New("log entry does not start with a timestamp string and a line string")

type QueryResponse struct {
	ResultType string
	Streams    []Stream
}

type Stream struct {
	Entries []Entry `json:"values"`
}

type Entry struct {
	Timestamp time.Time
	Line      string
}

type queryRangeBody struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
}

func (e *Entry) UnmarshalJSON(data []byte) error {
	var elements []json.RawMessage
	if err := json.Unmarshal(data, &elements); err != nil {
		return fmt.Errorf("%w: %w", errEntryShape, err)
	}

	if len(elements) < 2 {
		return errEntryShape
	}

	var timestamp, line *string
	if err := json.Unmarshal(elements[0], &timestamp); err != nil {
		return fmt.Errorf("%w: %w", errEntryShape, err)
	}

	if err := json.Unmarshal(elements[1], &line); err != nil {
		return fmt.Errorf("%w: %w", errEntryShape, err)
	}

	if timestamp == nil || line == nil {
		return errEntryShape
	}

	nanos, err := strconv.ParseInt(*timestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("log entry timestamp is not an integer: %w", err)
	}

	e.Timestamp = time.Unix(0, nanos)
	e.Line = *line

	return nil
}

type client struct {
	address    string
	username   string
	password   string
	httpClient *http.Client
}

func newClient(address string, username string, password string) *client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Through a proxy from the environment, such as HTTP_PROXY, the query and its credentials would leave the configured address.
	transport.Proxy = nil

	return &client{
		address:  address,
		username: username,
		password: password,
		httpClient: &http.Client{
			Transport:     transport,
			Timeout:       queryTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (c *client) queryRange(ctx context.Context, query string, limit int, start time.Time, end time.Time, direction logs.Direction) (*QueryResponse, error) {
	endpoint, err := url.Parse(c.address)
	if err != nil {
		return nil, fmt.Errorf("invalid loki address: %w", withoutURL(err))
	}

	endpoint = endpoint.JoinPath(queryRangePath)
	endpoint.RawQuery = url.Values{
		"query":     {query},
		"limit":     {strconv.Itoa(limit)},
		"start":     {strconv.FormatInt(start.UnixNano(), 10)},
		"end":       {strconv.FormatInt(end.UnixNano(), 10)},
		"direction": {direction.String()},
	}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create loki query request: %w", withoutURL(err))
	}

	if c.username != "" && c.password != "" {
		req.SetBasicAuth(c.username, c.password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("loki query request failed: %w", withoutURL(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyLimit))

		return nil, fmt.Errorf("loki query returned status %d: %s", resp.StatusCode, body)
	}

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read loki query response: %w", err)
	}

	var body queryRangeBody
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, fmt.Errorf("failed to decode loki query response: %w", err)
	}

	if body.Status != statusSuccess {
		return nil, fmt.Errorf("loki query returned status field %q", body.Status)
	}

	if body.Data.ResultType != ResultTypeStreams {
		return nil, fmt.Errorf("loki query returned result type %q", body.Data.ResultType)
	}

	var streams []Stream
	if err := json.Unmarshal(body.Data.Result, &streams); err != nil {
		return nil, fmt.Errorf("failed to decode loki query streams: %w", err)
	}

	return &QueryResponse{ResultType: body.Data.ResultType, Streams: streams}, nil
}

// url.Error carries the request URL, which can hold credentials.
func withoutURL(err error) error {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		return urlErr.Err
	}

	return err
}
