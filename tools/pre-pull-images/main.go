// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/grafana/e2e/images"

	"github.com/grafana/mimir/integration"
)

func main() {
	// This little script outputs the required images for the integration tests, which should be preloaded.

	// images from e2e components
	fmt.Println(images.Minio)
	fmt.Println(images.Consul)
	fmt.Println(images.ETCD)
	fmt.Println(images.Memcached)
	fmt.Println(images.Kafka)

	// vault image
	fmt.Println(integration.VaultImage)

	// images from previous releases
	previous := map[string]struct{}{}
	for image := range integration.DefaultPreviousVersionImages {
		previous[image] = struct{}{}
	}
	for image := range integration.DefaultDowngradeVersionImages {
		previous[image] = struct{}{}
	}
	// images added to the downgrade tests by CI, either as a comma separated list or as a JSON object keyed by image
	if extra := os.Getenv("MIMIR_EXTRA_DOWNGRADE_IMAGES"); strings.HasPrefix(strings.TrimSpace(extra), "{") {
		byImage := map[string]json.RawMessage{}
		if err := json.Unmarshal([]byte(extra), &byImage); err != nil {
			fmt.Fprintln(os.Stderr, "invalid MIMIR_EXTRA_DOWNGRADE_IMAGES:", err)
			os.Exit(1)
		}
		for image := range byImage {
			previous[image] = struct{}{}
		}
	} else {
		for image := range strings.SplitSeq(extra, ",") {
			if image = strings.TrimSpace(image); image != "" {
				previous[image] = struct{}{}
			}
		}
	}
	for image := range previous {
		fmt.Println(image)
	}
}
