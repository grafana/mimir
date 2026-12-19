// SPDX-License-Identifier: AGPL-3.0-only

package commands

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/dns"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/kv"
	"github.com/grafana/dskit/kv/memberlist"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/pkg/errors"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/ingester"
	compartmentflag "github.com/grafana/mimir/pkg/mimirtool/commands/compartment"
)

// PartitionRingCommand is the kingpin command for partition ring operations.
type PartitionRingCommand struct{}

// AddPartitionCommand handles the add-partition subcommand.
type AddPartitionCommand struct {
	memberlistJoin            []string
	memberlistClusterLabel    string
	memberlistBindPort        int
	ringKey                   string
	compartment               compartmentflag.Flag
	compartment0WithoutSuffix bool
	partitionIDs              string
	partitionState            string
	derivedTokens             bool
	verbose                   bool
	logger                    log.Logger
	stdin                     io.Reader // For testing; defaults to os.Stdin if nil.
}

// RemovePartitionCommand handles the remove-partition subcommand.
type RemovePartitionCommand struct {
	memberlistJoin            []string
	memberlistClusterLabel    string
	memberlistBindPort        int
	ringKey                   string
	compartment               compartmentflag.Flag
	compartment0WithoutSuffix bool
	partitionIDs              string
	verbose                   bool
	logger                    log.Logger
	stdin                     io.Reader // For testing; defaults to os.Stdin if nil.
}

// AddOwnerCommand handles the add-owner subcommand.
type AddOwnerCommand struct {
	memberlistJoin            []string
	memberlistClusterLabel    string
	memberlistBindPort        int
	ringKey                   string
	compartment               compartmentflag.Flag
	compartment0WithoutSuffix bool
	ownerIDs                  string
	partitionID               string
	verbose                   bool
	logger                    log.Logger
	stdin                     io.Reader // For testing; defaults to os.Stdin if nil.
}

// RemoveOwnerCommand handles the remove-owner subcommand.
type RemoveOwnerCommand struct {
	memberlistJoin            []string
	memberlistClusterLabel    string
	memberlistBindPort        int
	ringKey                   string
	compartment               compartmentflag.Flag
	compartment0WithoutSuffix bool
	ownerIDs                  string
	verbose                   bool
	logger                    log.Logger
	stdin                     io.Reader // For testing; defaults to os.Stdin if nil.
}

// RemoveAllOwnersAndPartitionsCommand handles the remove-all-owners-and-partitions subcommand.
type RemoveAllOwnersAndPartitionsCommand struct {
	memberlistJoin            []string
	memberlistClusterLabel    string
	memberlistBindPort        int
	ringKey                   string
	compartment               compartmentflag.Flag
	compartment0WithoutSuffix bool
	verbose                   bool
	logger                    log.Logger
	stdin                     io.Reader // For testing; defaults to os.Stdin if nil.
}

// Register is used to register the command to a parent command.
func (c *PartitionRingCommand) Register(app *kingpin.Application, _ EnvVarNames, logConfig *LoggerConfig) {
	partitionRingCmd := app.Command("partition-ring", "Commands for managing the ingest storage partition ring.")

	// Register add-partition subcommand.
	addCmd := &AddPartitionCommand{}
	addPartitionCmd := partitionRingCmd.Command("add-partition", "Forcefully add a partition to the ingest storage partition ring.").
		Action(func(_ *kingpin.ParseContext) error {
			if addCmd.verbose {
				addCmd.logger = logConfig.Logger()
			} else {
				addCmd.logger = log.NewNopLogger()
			}
			return addCmd.run()
		})

	addPartitionCmd.Flag("partition.state", "The state of the partition to add. Must be one of: pending, active, inactive.").
		Required().
		StringVar(&addCmd.partitionState)
	addPartitionCmd.Flag("partition.derived-tokens", "Add the partitions with tokens derived from the partition ID instead of storing the tokens in the ring. Experimental. Only supported by the ingester partition ring for now. The partition IDs must be lower than the -ingester.partition-ring.max-derived-token-partitions value set on the components that read the partition ring. Otherwise, these components fail until the partitions are removed from the ring.").
		BoolVar(&addCmd.derivedTokens)

	// Register remove-partition subcommand.
	removeCmd := &RemovePartitionCommand{}
	removePartitionCmd := partitionRingCmd.Command("remove-partition", "Forcefully remove a partition from the ingest storage partition ring.").
		Action(func(_ *kingpin.ParseContext) error {
			if removeCmd.verbose {
				removeCmd.logger = logConfig.Logger()
			} else {
				removeCmd.logger = log.NewNopLogger()
			}
			return removeCmd.run()
		})

	// Register add-owner subcommand.
	addOwnerCmd := &AddOwnerCommand{}
	addOwnerCmdClause := partitionRingCmd.Command("add-owner", "Forcefully add an owner to the ingest storage partition ring.").
		Action(func(_ *kingpin.ParseContext) error {
			if addOwnerCmd.verbose {
				addOwnerCmd.logger = logConfig.Logger()
			} else {
				addOwnerCmd.logger = log.NewNopLogger()
			}
			return addOwnerCmd.run()
		})

	// Register remove-owner subcommand.
	removeOwnerCmd := &RemoveOwnerCommand{}
	removeOwnerCmdClause := partitionRingCmd.Command("remove-owner", "Forcefully remove an owner from the ingest storage partition ring.").
		Action(func(_ *kingpin.ParseContext) error {
			if removeOwnerCmd.verbose {
				removeOwnerCmd.logger = logConfig.Logger()
			} else {
				removeOwnerCmd.logger = log.NewNopLogger()
			}
			return removeOwnerCmd.run()
		})

	// Register remove-all-owners-and-partitions subcommand.
	removeAllCmd := &RemoveAllOwnersAndPartitionsCommand{}
	removeAllCmdClause := partitionRingCmd.Command("remove-all-owners-and-partitions", "Forcefully remove all owners and partitions from the ingest storage partition ring.").
		Action(func(_ *kingpin.ParseContext) error {
			if removeAllCmd.verbose {
				removeAllCmd.logger = logConfig.Logger()
			} else {
				removeAllCmd.logger = log.NewNopLogger()
			}
			return removeAllCmd.run()
		})

	// Register partition.id flag on partition subcommands and add-owner.
	for _, cfg := range []struct {
		cmd          *kingpin.CmdClause
		partitionIDs *string
	}{
		{addPartitionCmd, &addCmd.partitionIDs},
		{removePartitionCmd, &removeCmd.partitionIDs},
		{addOwnerCmdClause, &addOwnerCmd.partitionID},
	} {
		cfg.cmd.Flag("partition.id", "Comma-separated list of partition IDs (must be >= 0).").
			Required().
			StringVar(cfg.partitionIDs)
	}

	// Register owner.id flag on owner subcommands.
	for _, cfg := range []struct {
		cmd      *kingpin.CmdClause
		ownerIDs *string
	}{
		{addOwnerCmdClause, &addOwnerCmd.ownerIDs},
		{removeOwnerCmdClause, &removeOwnerCmd.ownerIDs},
	} {
		cfg.cmd.Flag("owner.id", "Comma-separated list of owner IDs (ingester instance names).").
			Required().
			StringVar(cfg.ownerIDs)
	}

	// Register memberlist and verbose flags on all subcommands.
	for _, cfg := range []struct {
		cmd                       *kingpin.CmdClause
		memberlistJoin            *[]string
		memberlistClusterLabel    *string
		memberlistBindPort        *int
		ringKey                   *string
		compartment               *compartmentflag.Flag
		compartment0WithoutSuffix *bool
		verbose                   *bool
	}{
		{addPartitionCmd, &addCmd.memberlistJoin, &addCmd.memberlistClusterLabel, &addCmd.memberlistBindPort, &addCmd.ringKey, &addCmd.compartment, &addCmd.compartment0WithoutSuffix, &addCmd.verbose},
		{removePartitionCmd, &removeCmd.memberlistJoin, &removeCmd.memberlistClusterLabel, &removeCmd.memberlistBindPort, &removeCmd.ringKey, &removeCmd.compartment, &removeCmd.compartment0WithoutSuffix, &removeCmd.verbose},
		{addOwnerCmdClause, &addOwnerCmd.memberlistJoin, &addOwnerCmd.memberlistClusterLabel, &addOwnerCmd.memberlistBindPort, &addOwnerCmd.ringKey, &addOwnerCmd.compartment, &addOwnerCmd.compartment0WithoutSuffix, &addOwnerCmd.verbose},
		{removeOwnerCmdClause, &removeOwnerCmd.memberlistJoin, &removeOwnerCmd.memberlistClusterLabel, &removeOwnerCmd.memberlistBindPort, &removeOwnerCmd.ringKey, &removeOwnerCmd.compartment, &removeOwnerCmd.compartment0WithoutSuffix, &removeOwnerCmd.verbose},
		{removeAllCmdClause, &removeAllCmd.memberlistJoin, &removeAllCmd.memberlistClusterLabel, &removeAllCmd.memberlistBindPort, &removeAllCmd.ringKey, &removeAllCmd.compartment, &removeAllCmd.compartment0WithoutSuffix, &removeAllCmd.verbose},
	} {
		cfg.cmd.Flag("memberlist.join", "Address of a memberlist node to join. Can be specified multiple times.").
			Required().
			StringsVar(cfg.memberlistJoin)

		cfg.cmd.Flag("memberlist.cluster-label", "The cluster label to use when joining the memberlist cluster.").
			Default("").
			StringVar(cfg.memberlistClusterLabel)

		cfg.cmd.Flag("memberlist.bind-port", "Port to listen on for memberlist gossip messages.").
			Default("7946").
			IntVar(cfg.memberlistBindPort)

		// The ring key defaults to the default (non-compartment) partition ring. With compartments,
		// each compartment has its own partition ring stored under a different key.
		cfg.cmd.Flag("partition-ring.key", "The KV store key under which the partition ring is stored.").
			Default(ingester.PartitionRingKey).
			StringVar(cfg.ringKey)

		cfg.compartment.RegisterKingpin(cfg.cmd, "The read compartment ID whose partition ring to modify. The ring key is derived from the compartment ID, so it can't be combined with --partition-ring.key.")

		cfg.cmd.Flag("compartments.compartment-0-without-suffix", "Set this if the cluster runs with -compartments.compartment-0-without-suffix, so that read compartment 0 uses the ring key without the compartment suffix. Only valid with --compartment.").
			Hidden().
			Default("false").
			BoolVar(cfg.compartment0WithoutSuffix)

		cfg.cmd.Flag("verbose", "Enable verbose logging.").
			Default("false").
			BoolVar(cfg.verbose)
	}
}

func (c *AddPartitionCommand) run() error {
	ringKey, err := resolveRingKey(c.ringKey, &c.compartment, c.compartment0WithoutSuffix)
	if err != nil {
		return err
	}
	c.ringKey = ringKey

	// Parse partition IDs.
	partitionIDs, err := parsePartitionIDs(c.partitionIDs)
	if err != nil {
		return err
	}

	// Parse and validate partition state.
	state, err := parsePartitionState(c.partitionState)
	if err != nil {
		return err
	}

	// Ask for confirmation.
	message := fmt.Sprintf(`WARNING: This is a dangerous operation NOT intended for production systems.
Adding partitions directly to the ring bypasses normal ingester lifecycle.
About to add partition(s) %v with state '%s' to the ring.`, partitionIDs, state.CleanName())
	if err := askForConfirmation(message, c.getStdin()); err != nil {
		return err
	}

	// Use a timeout to avoid hanging indefinitely if memberlist can't join.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Initialize memberlist KV.
	fmt.Fprintln(os.Stderr, "Joining memberlist cluster...")
	kvClient, cleanup, err := initMemberlistKV(ctx, c.memberlistJoin, c.memberlistClusterLabel, c.memberlistBindPort, c.logger)
	if err != nil {
		return errors.Wrap(err, "failed to initialize memberlist KV")
	}
	defer cleanup()
	fmt.Fprintln(os.Stderr, "Successfully joined memberlist cluster.")

	// Perform the CAS operation to add the partitions.
	if err := addPartitions(ctx, kvClient, c.ringKey, partitionIDs, state, c.derivedTokens); err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "Successfully added partition(s) %v with state '%s' to the ring.\n", partitionIDs, state.CleanName())
	return nil
}

func (c *RemovePartitionCommand) run() error {
	ringKey, err := resolveRingKey(c.ringKey, &c.compartment, c.compartment0WithoutSuffix)
	if err != nil {
		return err
	}
	c.ringKey = ringKey

	// Parse partition IDs.
	partitionIDs, err := parsePartitionIDs(c.partitionIDs)
	if err != nil {
		return err
	}

	// Ask for confirmation.
	message := fmt.Sprintf(`WARNING: This is a dangerous operation NOT intended for production systems.
Removing partitions directly from the ring bypasses normal ingester lifecycle.
About to remove partition(s) %v from the ring.`, partitionIDs)
	if err := askForConfirmation(message, c.getStdin()); err != nil {
		return err
	}

	// Use a timeout to avoid hanging indefinitely if memberlist can't join.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Initialize memberlist KV.
	fmt.Fprintln(os.Stderr, "Joining memberlist cluster...")
	kvClient, cleanup, err := initMemberlistKV(ctx, c.memberlistJoin, c.memberlistClusterLabel, c.memberlistBindPort, c.logger)
	if err != nil {
		return errors.Wrap(err, "failed to initialize memberlist KV")
	}
	defer cleanup()
	fmt.Fprintln(os.Stderr, "Successfully joined memberlist cluster.")

	// Perform the CAS operation to remove the partitions.
	if err := removePartitions(ctx, kvClient, c.ringKey, partitionIDs); err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "Successfully removed partition(s) %v from the ring.\n", partitionIDs)
	return nil
}

func parsePartitionState(stateStr string) (ring.PartitionState, error) {
	switch strings.ToLower(stateStr) {
	case "pending":
		return ring.PartitionPending, nil
	case "active":
		return ring.PartitionActive, nil
	case "inactive":
		return ring.PartitionInactive, nil
	default:
		return ring.PartitionUnknown, fmt.Errorf("invalid partition state %q: must be one of pending, active, inactive", stateStr)
	}
}

// parsePartitionIDs parses a comma-separated list of partition IDs.
func parsePartitionIDs(input string) ([]int32, error) {
	seen := map[int32]struct{}{}
	var ids []int32
	for _, s := range strings.Split(input, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		id, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid partition ID %q: %w", s, err)
		}
		if id < 0 {
			return nil, fmt.Errorf("partition ID must be >= 0, got %d", id)
		}
		id32 := int32(id)
		if _, ok := seen[id32]; ok {
			return nil, fmt.Errorf("duplicate partition ID %d", id32)
		}
		seen[id32] = struct{}{}
		ids = append(ids, id32)
	}
	if len(ids) == 0 {
		return nil, errors.New("at least one partition ID is required")
	}
	return ids, nil
}

func (c *AddPartitionCommand) getStdin() io.Reader {
	if c.stdin != nil {
		return c.stdin
	}
	return os.Stdin
}

func (c *RemovePartitionCommand) getStdin() io.Reader {
	if c.stdin != nil {
		return c.stdin
	}
	return os.Stdin
}

func (c *AddOwnerCommand) run() error {
	ringKey, err := resolveRingKey(c.ringKey, &c.compartment, c.compartment0WithoutSuffix)
	if err != nil {
		return err
	}
	c.ringKey = ringKey

	// Parse owner IDs.
	ownerIDs, err := parseOwnerIDs(c.ownerIDs)
	if err != nil {
		return err
	}

	partitionIDs, err := parsePartitionIDs(c.partitionID)
	if err != nil {
		return err
	}
	if len(partitionIDs) != 1 {
		return fmt.Errorf("exactly one partition ID is required, got %d", len(partitionIDs))
	}
	partitionID := partitionIDs[0]

	// Ask for confirmation.
	message := fmt.Sprintf(`WARNING: This is a dangerous operation NOT intended for production systems.
Adding owners directly to the ring bypasses normal ingester lifecycle.
About to add owner(s) %v to partition %d.`, ownerIDs, partitionID)
	if err := askForConfirmation(message, c.getStdin()); err != nil {
		return err
	}

	// Use a timeout to avoid hanging indefinitely if memberlist can't join.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Initialize memberlist KV.
	fmt.Fprintln(os.Stderr, "Joining memberlist cluster...")
	kvClient, cleanup, err := initMemberlistKV(ctx, c.memberlistJoin, c.memberlistClusterLabel, c.memberlistBindPort, c.logger)
	if err != nil {
		return errors.Wrap(err, "failed to initialize memberlist KV")
	}
	defer cleanup()
	fmt.Fprintln(os.Stderr, "Successfully joined memberlist cluster.")

	// Perform the CAS operation to add the owners.
	if err := addOwners(ctx, kvClient, c.ringKey, ownerIDs, ring.OwnerActive, partitionID); err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "Successfully added owner(s) %v to partition %d.\n", ownerIDs, partitionID)
	return nil
}

func (c *AddOwnerCommand) getStdin() io.Reader {
	if c.stdin != nil {
		return c.stdin
	}
	return os.Stdin
}

func (c *RemoveOwnerCommand) run() error {
	ringKey, err := resolveRingKey(c.ringKey, &c.compartment, c.compartment0WithoutSuffix)
	if err != nil {
		return err
	}
	c.ringKey = ringKey

	// Parse owner IDs.
	ownerIDs, err := parseOwnerIDs(c.ownerIDs)
	if err != nil {
		return err
	}

	// Ask for confirmation.
	message := fmt.Sprintf(`WARNING: This is a dangerous operation NOT intended for production systems.
Removing owners directly from the ring bypasses normal ingester lifecycle.
About to remove owner(s) %v from the ring.`, ownerIDs)
	if err := askForConfirmation(message, c.getStdin()); err != nil {
		return err
	}

	// Use a timeout to avoid hanging indefinitely if memberlist can't join.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Initialize memberlist KV.
	fmt.Fprintln(os.Stderr, "Joining memberlist cluster...")
	kvClient, cleanup, err := initMemberlistKV(ctx, c.memberlistJoin, c.memberlistClusterLabel, c.memberlistBindPort, c.logger)
	if err != nil {
		return errors.Wrap(err, "failed to initialize memberlist KV")
	}
	defer cleanup()
	fmt.Fprintln(os.Stderr, "Successfully joined memberlist cluster.")

	// Perform the CAS operation to remove the owners.
	if err := removeOwners(ctx, kvClient, c.ringKey, ownerIDs); err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "Successfully removed owner(s) %v from the ring.\n", ownerIDs)
	return nil
}

func (c *RemoveOwnerCommand) getStdin() io.Reader {
	if c.stdin != nil {
		return c.stdin
	}
	return os.Stdin
}

func (c *RemoveAllOwnersAndPartitionsCommand) run() error {
	ringKey, err := resolveRingKey(c.ringKey, &c.compartment, c.compartment0WithoutSuffix)
	if err != nil {
		return err
	}
	c.ringKey = ringKey

	message := fmt.Sprintf(`WARNING: This is a dangerous operation NOT intended for production systems.
Removing owners and partitions directly from the ring bypasses normal ingester lifecycle.
About to remove ALL partitions and owners from ring %q.`, c.ringKey)
	if err := askForConfirmation(message, c.getStdin()); err != nil {
		return err
	}

	// Use a timeout to avoid hanging indefinitely if memberlist can't join.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	fmt.Fprintln(os.Stderr, "Joining memberlist cluster...")
	kvClient, cleanup, err := initMemberlistKV(ctx, c.memberlistJoin, c.memberlistClusterLabel, c.memberlistBindPort, c.logger)
	if err != nil {
		return errors.Wrap(err, "failed to initialize memberlist KV")
	}
	defer cleanup()
	fmt.Fprintln(os.Stderr, "Successfully joined memberlist cluster.")

	return removeAllOwnersAndPartitions(ctx, kvClient, c.ringKey)
}

func (c *RemoveAllOwnersAndPartitionsCommand) getStdin() io.Reader {
	if c.stdin != nil {
		return c.stdin
	}
	return os.Stdin
}

// askForConfirmation prints the given message to stderr and asks the user to type 'yes' to confirm.
// The message can be multiline and should not include a trailing newline.
func askForConfirmation(message string, stdin io.Reader) error {
	fmt.Fprintln(os.Stderr, message)
	fmt.Fprint(os.Stderr, "Type 'yes' to confirm: ")

	reader := bufio.NewReader(stdin)
	input, err := reader.ReadString('\n')
	if err != nil {
		return errors.Wrap(err, "failed to read user input")
	}

	// Add an extra newline to make the output look nicer.
	fmt.Fprintln(os.Stderr)

	input = strings.TrimSpace(input)
	if input != "yes" {
		return errors.New("operation cancelled by user")
	}

	return nil
}

func initMemberlistKV(ctx context.Context, joinAddrs []string, clusterLabel string, bindPort int, logger log.Logger) (_ kv.Client, _ func(), returnErr error) {
	// Create memberlist config with defaults.
	cfg := memberlist.KVConfig{}
	flagext.DefaultValues(&cfg)

	// Override with user-provided values.
	cfg.TCPTransport.BindPort = bindPort
	cfg.JoinMembers = joinAddrs
	cfg.ClusterLabel = clusterLabel
	cfg.AbortIfJoinFails = true
	cfg.AbortIfFastJoinFails = true

	// Register codecs for the data stored in memberlist.
	cfg.Codecs = append(cfg.Codecs, ring.GetCodec())
	cfg.Codecs = append(cfg.Codecs, ring.GetPartitionRingCodec())

	// Create DNS provider for memberlist.
	dnsProvider := dns.NewProvider(dns.GolangResolverType, 0, logger, nil)

	// Create and start the memberlist KV service.
	memberlistKV := memberlist.NewKVInitService(&cfg, logger, dnsProvider, nil)
	if err := services.StartAndAwaitRunning(ctx, memberlistKV); err != nil {
		return nil, nil, errors.Wrap(err, "failed to start memberlist KV service")
	}

	cleanup := func() {
		if err := services.StopAndAwaitTerminated(context.Background(), memberlistKV); err != nil {
			level.Warn(logger).Log("msg", "failed to stop memberlist KV service", "err", err)
		}
	}

	// Stop the memberlist KV service if we return with an error.
	defer func() {
		if returnErr != nil {
			cleanup()
		}
	}()

	// Get the memberlist KV.
	mlKV, err := memberlistKV.GetMemberlistKV()
	if err != nil {
		return nil, nil, errors.Wrap(err, "failed to get memberlist KV")
	}

	// Wait for memberlist KV to be running.
	if err := mlKV.AwaitRunning(ctx); err != nil {
		return nil, nil, errors.Wrap(err, "failed to wait for memberlist KV to be running")
	}

	// Create the KV client.
	kvClient, err := memberlist.NewClient(mlKV, ring.GetPartitionRingCodec())
	if err != nil {
		return nil, nil, errors.Wrap(err, "failed to create memberlist client")
	}

	return kvClient, cleanup, nil
}

func addPartitions(ctx context.Context, kvClient kv.Client, ringKey string, partitionIDs []int32, state ring.PartitionState, derivedTokens bool) error {
	return kvClient.CAS(ctx, ringKey, func(in interface{}) (out interface{}, retry bool, err error) {
		ringDesc := ring.GetOrCreatePartitionRingDesc(in)

		// First pass: validate ALL partitions before making any changes.
		for _, partitionID := range partitionIDs {
			if ringDesc.HasPartition(partitionID) {
				return nil, false, fmt.Errorf("partition %d already exists in the ring", partitionID)
			}
		}

		// Second pass: add all partitions.
		now := time.Now()
		for _, partitionID := range partitionIDs {
			if derivedTokens {
				ringDesc.AddPartitionWithDerivedTokens(partitionID, state, now)
			} else {
				ringDesc.AddPartition(partitionID, state, now)
			}
		}

		return ringDesc, true, nil
	})
}

func removePartitions(ctx context.Context, kvClient kv.Client, ringKey string, partitionIDs []int32) error {
	return kvClient.CAS(ctx, ringKey, func(in interface{}) (out interface{}, retry bool, err error) {
		ringDesc := ring.GetOrCreatePartitionRingDesc(in)

		// First pass: validate ALL partitions before making any changes.
		for _, partitionID := range partitionIDs {
			if !ringDesc.HasPartition(partitionID) {
				return nil, false, fmt.Errorf("partition %d does not exist in the ring", partitionID)
			}
			if count := ringDesc.PartitionOwnersCount(partitionID); count > 0 {
				return nil, false, fmt.Errorf("partition %d has %d owner(s), cannot remove", partitionID, count)
			}
		}

		// Second pass: remove all partitions.
		for _, partitionID := range partitionIDs {
			ringDesc.RemovePartition(partitionID)
		}

		return ringDesc, true, nil
	})
}

func addOwners(ctx context.Context, kvClient kv.Client, ringKey string, ownerIDs []string, state ring.OwnerState, partitionID int32) error {
	return kvClient.CAS(ctx, ringKey, func(in interface{}) (out interface{}, retry bool, err error) {
		ringDesc := ring.GetOrCreatePartitionRingDesc(in)

		// Validate the target partition exists before making any changes.
		if !ringDesc.HasPartition(partitionID) {
			return nil, false, fmt.Errorf("partition %d does not exist in the ring", partitionID)
		}

		// First pass: validate ALL owners before making any changes.
		for _, ownerID := range ownerIDs {
			if ringDesc.HasOwner(ownerID) {
				return nil, false, fmt.Errorf("owner %q already exists in the ring", ownerID)
			}
		}

		// Second pass: add all owners.
		now := time.Now()
		for _, ownerID := range ownerIDs {
			ringDesc.AddOrUpdateOwner(ownerID, state, partitionID, now)
		}

		return ringDesc, true, nil
	})
}

func removeOwners(ctx context.Context, kvClient kv.Client, ringKey string, ownerIDs []string) error {
	return kvClient.CAS(ctx, ringKey, func(in interface{}) (out interface{}, retry bool, err error) {
		ringDesc := ring.GetOrCreatePartitionRingDesc(in)

		// First pass: validate ALL owners before making any changes.
		for _, ownerID := range ownerIDs {
			if !ringDesc.HasOwner(ownerID) {
				return nil, false, fmt.Errorf("owner %q does not exist in the ring", ownerID)
			}
		}

		// Second pass: remove all owners.
		for _, ownerID := range ownerIDs {
			ringDesc.RemoveOwner(ownerID)
		}

		return ringDesc, true, nil
	})
}

func removeAllOwnersAndPartitions(ctx context.Context, kvClient kv.Client, ringKey string) error {
	var removedPartitions []int32
	var removedOwners []string

	err := kvClient.CAS(ctx, ringKey, func(in interface{}) (out interface{}, retry bool, err error) {
		ringDesc := ring.GetOrCreatePartitionRingDesc(in)

		// Reset the accumulators in case the CAS callback is retried.
		removedPartitions = removedPartitions[:0]
		removedOwners = removedOwners[:0]

		for id, partition := range ringDesc.Partitions {
			if partition.State != ring.PartitionDeleted {
				removedPartitions = append(removedPartitions, id)
			}
		}
		for id, owner := range ringDesc.Owners {
			if owner.State != ring.OwnerDeleted {
				removedOwners = append(removedOwners, id)
			}
		}

		if len(removedPartitions) == 0 && len(removedOwners) == 0 {
			return nil, false, nil
		}

		for _, id := range removedPartitions {
			ringDesc.RemovePartition(id)
		}
		for _, id := range removedOwners {
			ringDesc.RemoveOwner(id)
		}

		return ringDesc, true, nil
	})
	if err != nil {
		return err
	}

	slices.Sort(removedPartitions)
	slices.Sort(removedOwners)

	if len(removedPartitions) == 0 && len(removedOwners) == 0 {
		fmt.Fprintf(os.Stderr, "Ring %q is already empty, nothing to remove.\n", ringKey)
		return nil
	}

	fmt.Fprintf(os.Stderr, "Successfully removed partition(s) %v and owner(s) %v from ring %q.\n", removedPartitions, removedOwners, ringKey)
	return nil
}

// parseOwnerIDs parses a comma-separated list of owner IDs.
func parseOwnerIDs(input string) ([]string, error) {
	seen := map[string]struct{}{}
	var ids []string
	for _, s := range strings.Split(input, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			return nil, fmt.Errorf("duplicate owner ID %q", s)
		}
		seen[s] = struct{}{}
		ids = append(ids, s)
	}
	if len(ids) == 0 {
		return nil, errors.New("at least one owner ID is required")
	}
	return ids, nil
}

// resolveRingKey returns the KV store key of the partition ring to modify. If compartment is empty,
// ringKey is returned as is. Otherwise the key is derived from the ingester partition ring key and
// the read compartment ID, the same way the ingesters derive it.
func resolveRingKey(ringKey string, compartment *compartmentflag.Flag, compartment0WithoutSuffix bool) (string, error) {
	id, set, err := compartment.ID()
	if err != nil {
		return "", err
	}
	if !set {
		if compartment0WithoutSuffix {
			return "", errors.New("--compartments.compartment-0-without-suffix requires --compartment")
		}
		return ringKey, nil
	}
	if ringKey != ingester.PartitionRingKey {
		return "", errors.New("--compartment can't be combined with --partition-ring.key")
	}
	return compartments.Config{Compartment0WithoutSuffix: compartment0WithoutSuffix}.ReadCompartmentName(ingester.PartitionRingKey, id), nil
}
