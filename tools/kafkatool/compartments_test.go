// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/grafana/mimir/pkg/util/testkafka"
)

func TestCompartmentFlags_kafkaConnection(t *testing.T) {
	const (
		address  = "agent-wc-<write-compartment-id>.svc:9092"
		username = "user_wc_<write-compartment-id>"
		password = "pass_wc_<write-compartment-id>"
	)

	tests := map[string]struct {
		flags            compartmentFlags
		address          string
		plainCredentials bool
		expectedAddress  string
		expectedUsername string
		expectedPassword string
		expectedErr      string
	}{
		"no compartment and no placeholders": {
			address:          "localhost:9092",
			plainCredentials: true,
			expectedAddress:  "localhost:9092",
			expectedUsername: "user",
			expectedPassword: "pass",
		},
		"write compartment replaces the placeholders": {
			flags:            compartmentFlags{writeCompartment: "2"},
			address:          address,
			expectedAddress:  "agent-wc-2.svc:9092",
			expectedUsername: "user_wc_2",
			expectedPassword: "pass_wc_2",
		},
		"write compartment 0 uses the placeholders": {
			flags:            compartmentFlags{writeCompartment: "0"},
			address:          address,
			expectedAddress:  "agent-wc-0.svc:9092",
			expectedUsername: "user_wc_0",
			expectedPassword: "pass_wc_0",
		},
		"placeholder without write compartment": {
			address:     address,
			expectedErr: "--write-compartment is required",
		},
		"invalid write compartment": {
			flags:       compartmentFlags{writeCompartment: "-1"},
			address:     address,
			expectedErr: "invalid --write-compartment",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			user, pass := username, password
			if tc.plainCredentials {
				user, pass = "user", "pass"
			}
			gotAddress, gotUsername, gotPassword, err := tc.flags.kafkaConnection(tc.address, user, pass)
			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expectedAddress, gotAddress)
			assert.Equal(t, tc.expectedUsername, gotUsername)
			assert.Equal(t, tc.expectedPassword, gotPassword)
		})
	}
}

func TestCompartmentFlags_resolveTopic(t *testing.T) {
	const topic = "ingest-rc-<read-compartment-id>"

	tests := map[string]struct {
		flags       compartmentFlags
		topic       string
		expected    string
		expectedErr string
	}{
		"no compartment keeps a literal topic": {
			topic:    "ingest",
			expected: "ingest",
		},
		"read compartment replaces the placeholder": {
			flags:    compartmentFlags{readCompartment: "3"},
			topic:    topic,
			expected: "ingest-rc-3",
		},
		"placeholder without read compartment": {
			topic:       topic,
			expectedErr: "--read-compartment is required",
		},
		"invalid read compartment": {
			flags:       compartmentFlags{readCompartment: "abc"},
			topic:       topic,
			expectedErr: "invalid --read-compartment",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := tc.flags.resolveTopic(tc.topic)
			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestCreateTopicCommand_resolvesReadCompartmentTopic(t *testing.T) {
	_, clusterAddr := testkafka.CreateCluster(t, 1, "seed")
	clientProvider, err := createKafkaClientProvider(t, clusterAddr, "")
	require.NoError(t, err)

	flags := compartmentFlags{readCompartment: "2"}
	app := newTestApp()
	cmd, printer := newTestCreateTopicCommand(app, clientProvider)
	cmd.topicResolver = topicResolver{resolver: flags.resolveTopic}

	_, err = app.Parse([]string{"create-topic", "--topic", "ingest-rc-<read-compartment-id>", "--num-partitions", "3"})
	require.NoError(t, err)
	require.Len(t, printer.Lines, 1)
	assert.Equal(t, "Created topic ingest-rc-2 with 3 partitions", printer.Lines[0])

	details, err := getTopicDetails(kadm.NewClient(clientProvider()), "ingest-rc-2")
	require.NoError(t, err)
	assert.Len(t, details.Partitions, 3)
}
