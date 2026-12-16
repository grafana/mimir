// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl"

	"github.com/grafana/mimir/pkg/storage/ingest"
)

func CreateKafkaClient(kafkaAddress, kafkaClientID string, auth sasl.Mechanism) (*kgo.Client, error) {
	// Cap only ApiVersions, so the tool also works against backends that close the connection on v5.
	maxVersions := kversion.Stable()
	maxVersions.SetMaxKeyVersion(kmsg.ApiVersions.Int16(), ingest.DefaultAPIVersionsMaxVersion)

	options := []kgo.Opt{
		kgo.SeedBrokers(kafkaAddress),
		kgo.ClientID(kafkaClientID),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.DisableIdempotentWrite(),
		kgo.BrokerMaxWriteBytes(268_435_456),
		kgo.MaxBufferedBytes(268_435_456),
		kgo.MaxVersions(maxVersions),
	}

	if auth != nil {
		options = append(options, kgo.SASL(auth))
	}

	return kgo.NewClient(options...)
}

type Printer interface {
	PrintLine(string)
}

type StdoutPrinter struct{}

func (StdoutPrinter) PrintLine(line string) {
	fmt.Println(line)
}

type BufferedPrinter struct {
	mtx   sync.Mutex
	Lines []string
}

func (p *BufferedPrinter) GetLines() []string {
	p.mtx.Lock()
	defer p.mtx.Unlock()
	return p.Lines
}

func (p *BufferedPrinter) Reset() {
	p.mtx.Lock()
	defer p.mtx.Unlock()

	p.Lines = nil
}

func (p *BufferedPrinter) PrintLine(line string) {
	p.mtx.Lock()
	defer p.mtx.Unlock()
	p.Lines = append(p.Lines, line)
}

// safeDiv returns a/b, or 0 if b is 0.
func safeDiv(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b
}
