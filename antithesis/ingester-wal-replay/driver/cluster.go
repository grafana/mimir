// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// cluster talks to the distributor, to the ingesters' HTTP API, and to the supervisor that runs
// Mimir in each ingester container.
type cluster struct {
	distributor    string // Base URL.
	ingesters      []string
	ingesterPort   int
	supervisorPort int
	client         *http.Client
}

func (c *cluster) pushURL() string { return c.distributor + "/api/v1/push" }

func (c *cluster) get(ctx context.Context, rawURL string, timeout time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	return resp.StatusCode, nil
}

func (c *cluster) post(ctx context.Context, rawURL string, timeout time.Duration) (int, string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	resp.Body.Close()
	return resp.StatusCode, strings.TrimSpace(string(body)), nil
}

func (c *cluster) distributorReady(ctx context.Context) error {
	return expectOK(c.get(ctx, c.distributor+"/ready", 2*time.Second))
}

func (c *cluster) ingesterURL(host string) string {
	return fmt.Sprintf("http://%s:%d", host, c.ingesterPort)
}

func (c *cluster) ingesterReady(ctx context.Context, host string) error {
	return expectOK(c.get(ctx, c.ingesterURL(host)+"/ready", 2*time.Second))
}

func (c *cluster) supervisorUp(ctx context.Context, host string) error {
	return expectOK(c.get(ctx, fmt.Sprintf("http://%s:%d/status", host, c.supervisorPort), 2*time.Second))
}

// restart asks the supervisor of host to signal Mimir, and start it again once it exits.
func (c *cluster) restart(ctx context.Context, host, signal string) error {
	status, body, err := c.post(ctx, fmt.Sprintf("http://%s:%d/restart?signal=%s", host, c.supervisorPort, signal), 3*time.Second)
	if err != nil {
		return err
	}
	if status != http.StatusAccepted {
		return fmt.Errorf("status %d: %s", status, body)
	}
	return nil
}

// flush asks host to compact the head of every tenant, or only of tenant, and to ship the blocks.
// It doesn't wait for the compaction.
func (c *cluster) flush(ctx context.Context, host, tenant string) error {
	u := c.ingesterURL(host) + "/ingester/flush"
	if tenant != "" {
		u += "?tenant=" + url.QueryEscape(tenant)
	}
	status, body, err := c.post(ctx, u, 3*time.Second)
	if err != nil {
		return err
	}
	if status/100 != 2 {
		return fmt.Errorf("status %d: %s", status, body)
	}
	return nil
}

func expectOK(status int, err error) error {
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("status %d", status)
	}
	return nil
}
