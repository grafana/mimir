// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/alecthomas/kingpin/v2"
	"github.com/grafana/dskit/flagext"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/storage/ingest"
)

// compartmentFlags holds the flags to resolve the Kafka cluster and the topic of a compartment the
// same way Mimir does. The values of --kafka-address, --kafka-sasl-username, --kafka-sasl-password
// and --topic are expected to be the same as the ones set on Mimir, including the compartment ID
// placeholders.
type compartmentFlags struct {
	readCompartment  string
	writeCompartment string
}

func (f *compartmentFlags) register(app *kingpin.Application) {
	app.Flag("read-compartment", "The read compartment ID. It replaces the "+compartments.ReadCompartmentIDPlaceholder+" placeholder in --topic.").
		Default("").
		StringVar(&f.readCompartment)
	app.Flag("write-compartment", "The write compartment ID. It replaces the "+compartments.WriteCompartmentIDPlaceholder+" placeholder in --kafka-address, --kafka-sasl-username and --kafka-sasl-password.").
		Default("").
		StringVar(&f.writeCompartment)
}

// kafkaConnection returns the Kafka address and SASL credentials to connect to, resolved for the
// configured write compartment.
func (f *compartmentFlags) kafkaConnection(address, saslUsername, saslPassword string) (string, string, string, error) {
	if f.writeCompartment == "" {
		for name, value := range map[string]string{"--kafka-address": address, "--kafka-sasl-username": saslUsername, "--kafka-sasl-password": saslPassword} {
			if strings.Contains(value, compartments.WriteCompartmentIDPlaceholder) {
				return "", "", "", fmt.Errorf("%s contains %s, so --write-compartment is required", name, compartments.WriteCompartmentIDPlaceholder)
			}
		}
		return address, saslUsername, saslPassword, nil
	}

	id, err := parseCompartmentID("--write-compartment", f.writeCompartment)
	if err != nil {
		return "", "", "", err
	}

	cfg := ingest.KafkaConfig{
		Address: flagext.StringSliceCSV{address},
		SASL: ingest.KafkaAuthConfig{
			Username: saslUsername,
			Password: flagext.SecretWithValue(saslPassword),
		},
	}

	resolved := cfg.WriteCompartmentConfig(id)
	return strings.Join(resolved.Address, ","), resolved.SASL.Username, resolved.SASL.Password.String(), nil
}

// resolveTopic returns the topic of the configured read compartment.
func (f *compartmentFlags) resolveTopic(topic string) (string, error) {
	if f.readCompartment == "" {
		if strings.Contains(topic, compartments.ReadCompartmentIDPlaceholder) {
			return "", fmt.Errorf("the topic contains %s, so --read-compartment is required", compartments.ReadCompartmentIDPlaceholder)
		}
		return topic, nil
	}

	id, err := parseCompartmentID("--read-compartment", f.readCompartment)
	if err != nil {
		return "", err
	}

	cfg := ingest.KafkaConfig{Topic: topic}
	return cfg.ReadCompartmentTopic(id), nil
}

func parseCompartmentID(flagName, value string) (int, error) {
	id, err := strconv.Atoi(value)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a non-negative integer", flagName, value)
	}
	return id, nil
}

// topicResolver is embedded by the commands that take a --topic, to resolve it for the read
// compartment. Without a resolver, the topic is used as is.
type topicResolver struct {
	resolver func(topic string) (string, error)
}

// resolveTopic replaces *topic with the topic of the configured read compartment.
func (r topicResolver) resolveTopic(topic *string) error {
	if r.resolver == nil {
		return nil
	}
	resolved, err := r.resolver(*topic)
	if err != nil {
		return err
	}
	*topic = resolved
	return nil
}
