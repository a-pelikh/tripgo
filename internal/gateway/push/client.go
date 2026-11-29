package push

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type Client struct {
	endpoint  string
	http      *http.Client
	transport *http.Transport
}

func New(baseURL string, timeout time.Duration) (*Client, error) {
	base, err := url.Parse(baseURL)
	if err != nil || base.Host == "" || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, fmt.Errorf("PUSH_HTTP_URL must be an absolute HTTP URL")
	}
	transport := &http.Transport{IdleConnTimeout: 90 * time.Second, Proxy: http.ProxyFromEnvironment}
	return &Client{
		endpoint:  base.JoinPath("api/v1/push").String(),
		transport: transport,
		http: &http.Client{
			Timeout: timeout, Transport: otelhttp.NewTransport(transport),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, tripID domainTrip.ID, driverID domainTrip.DriverID) error {
	message := map[string]any{
		"request_id":   uuid.NewString(),
		"recipient_id": uuid.UUID(driverID).String(),
		"kind":         "REQUEST_POSITION",
		"data":         map[string]string{"trip_id": uuid.UUID(tripID).String()},
	}
	var body bytes.Buffer
	if err := json.NewEncoder(&body).Encode(message); err != nil {
		return fmt.Errorf("encode position request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, &body)
	if err != nil {
		return fmt.Errorf("build position request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("send position request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("push service returned HTTP %d", resp.StatusCode)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func (c *Client) Close() { c.transport.CloseIdleConnections() }
