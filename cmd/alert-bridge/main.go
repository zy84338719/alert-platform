// Command alert-bridge is a one-shot evaluator for upstream vendors that ship
// alert policies without an evaluation engine (DeepFlow CE and the Kylin
// Insights fork both do). It reads the vendor's alarm_policy rows, translates
// their query_params into ClickHouse SQL, applies thresholds, writes the
// transitions back into the vendor's alert_event table and pushes them to the
// platform as Alertmanager webhooks.
//
// It is meant to run from a CronJob (one tick per invocation, state in a
// persistent file) or manually with -dry-run to inspect what it would emit.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/example/alert-platform/internal/application/upstreambridge"
)

var version = "dev"

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	var (
		mysqlDSN    = flag.String("mysql-dsn", envOr("BRIDGE_MYSQL_DSN", ""), "vendor metadata DSN, e.g. user:pass@tcp(host:3306)/insights")
		policyTable = flag.String("policy-table", envOr("BRIDGE_POLICY_TABLE", "insights.alarm_policy"), "fully qualified alarm_policy table")
		chURL       = flag.String("ch-url", envOr("BRIDGE_CH_URL", "http://127.0.0.1:8123"), "ClickHouse HTTP endpoint")
		chUser      = flag.String("ch-user", envOr("BRIDGE_CH_USER", ""), "ClickHouse user (optional)")
		chPass      = flag.String("ch-pass", envOr("BRIDGE_CH_PASS", ""), "ClickHouse password (optional)")
		chDB        = flag.String("ch-db", envOr("BRIDGE_CH_DB", "kylin_insights_tenant"), "database holding the ext-metrics table")
		chTable     = flag.String("ch-table", envOr("BRIDGE_CH_TABLE", "kylin_insights_collector_local"), "physical ext-metrics table")
		chPod       = flag.String("ch-pod", envOr("BRIDGE_CH_POD", ""), "run queries via kubectl exec into this pod (vendor user config often rejects host HTTP)")
		chContainer = flag.String("ch-container", envOr("BRIDGE_CH_CONTAINER", "clickhouse"), "container name inside ch-pod")
		chNamespace = flag.String("ch-namespace", envOr("BRIDGE_CH_NAMESPACE", "kylin-insights"), "namespace of ch-pod")
		alertTable  = flag.String("alert-event-table", envOr("BRIDGE_ALERT_TABLE", "event.alert_event"), "vendor alert_event table for write-back (empty disables)")
		flowTagDB   = flag.String("flowtag-db", envOr("BRIDGE_FLOWTAG_DB", "flow_tag"), "flow_tag database")
		flowTagPfx  = flag.String("flowtag-prefix", envOr("BRIDGE_FLOWTAG_PREFIX", "alert_event"), "flow_tag table prefix for the native UI index (empty disables)")
		platformURL = flag.String("platform-url", envOr("BRIDGE_PLATFORM_URL", ""), "platform base URL (empty disables the push)")
		platformTok = flag.String("platform-token", envOr("BRIDGE_PLATFORM_TOKEN", ""), "source credential for /ingest/external/alertmanager/v1/events")
		clusterID   = flag.String("cluster-id", envOr("BRIDGE_CLUSTER_ID", ""), "cluster label for pushed alerts")
		namespace   = flag.String("namespace", envOr("BRIDGE_NAMESPACE", "kylin-insights"), "namespace label for pushed alerts")
		source      = flag.String("source", envOr("BRIDGE_SOURCE", "kylin-insights-server"), "source label for pushed alerts")
		stateFile   = flag.String("state-file", envOr("BRIDGE_STATE", "/var/lib/alert-bridge/state.json"), "state file path")
		dryRun      = flag.Bool("dry-run", false, "evaluate and report without writing or pushing")
		recover     = flag.Int("recover-after", 2, "consecutive normal ticks before a recovery is emitted")
		rearm       = flag.Int("rearm-ticks", 3, "ticks to suppress a re-fire after a recovery")
		tick        = flag.Int("tick-seconds", 60, "expected seconds between runs (used for cooldown)")
		printVer    = flag.Bool("version", false, "print version and exit")
	)
	flag.Parse()
	if *printVer {
		fmt.Println(version)
		return
	}
	if *mysqlDSN == "" {
		fmt.Fprintln(os.Stderr, "alert-bridge: -mysql-dsn (or BRIDGE_MYSQL_DSN) is required")
		os.Exit(2)
	}
	cfg := &upstreambridge.Config{
		MySQLPolicyDSN:  *mysqlDSN,
		PolicyTable:     *policyTable,
		CHURL:           *chURL,
		CHUser:          *chUser,
		CHPassword:      *chPass,
		CHDatabase:      *chDB,
		CHTable:         *chTable,
		CHPod:           *chPod,
		CHContainer:     *chContainer,
		CHNamespace:     *chNamespace,
		AlertEventTable: *alertTable,
		FlowTagDatabase: *flowTagDB,
		FlowTagPrefix:   *flowTagPfx,
		PlatformURL:     *platformURL,
		PlatformToken:   *platformTok,
		ClusterID:       *clusterID,
		Namespace:       *namespace,
		Source:          *source,
		StatePath:       *stateFile,
		DryRun:          *dryRun,
		RecoverAfter:    *recover,
		RearmTicks:      *rearm,
		TickSeconds:     *tick,
		Now:             time.Now,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	res, err := upstreambridge.Run(ctx, cfg)
	out, _ := json.Marshal(res)
	fmt.Println(string(out))
	if err != nil {
		fmt.Fprintln(os.Stderr, "alert-bridge: "+err.Error())
		os.Exit(1)
	}
}
