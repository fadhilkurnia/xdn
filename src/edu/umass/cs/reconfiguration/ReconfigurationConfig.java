/* Copyright (c) 2015 University of Massachusetts
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 *
 * Initial developer(s): V. Arun */
package edu.umass.cs.reconfiguration;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.json.JSONException;
import org.json.JSONObject;

import edu.umass.cs.gigapaxos.PaxosConfig;
import edu.umass.cs.gigapaxos.PaxosConfig.PC;
import edu.umass.cs.gigapaxos.interfaces.ClientRequest;
import edu.umass.cs.gigapaxos.interfaces.Replicable;
import edu.umass.cs.nio.NIOTransport;
import edu.umass.cs.nio.SSLDataProcessingWorker;
import edu.umass.cs.nio.SSLDataProcessingWorker.SSL_MODES;
import edu.umass.cs.reconfiguration.reconfigurationpackets.CreateServiceName;
import edu.umass.cs.reconfiguration.reconfigurationpackets.RCRecordRequest;
import edu.umass.cs.reconfiguration.reconfigurationutils.ConsistentHashing;
import edu.umass.cs.reconfiguration.reconfigurationutils.ConsistentReconfigurableNodeConfig;
import edu.umass.cs.utils.Config;
import edu.umass.cs.utils.Util;

/**
 * @author arun
 * <p>
 * Reconfiguration configuration parameters. These parameters are
 * expected to be statically set at JVM initiation time and should not
 * be changed subsequently. A static code block can be used to read
 * parameters from a file and set them using methods here.
 * Reconfiguration parameters that can be dynamically changed after
 * initiation are generally supported using get/set methods in their
 * respective classes.
 */
public class ReconfigurationConfig {
    static final Logger log = Logger.getLogger(ReconfigurationConfig.class
            .getName());

    /**
     *
     */
    public static void load() {
        /* Both gigapaxos and reconfiguration take parameters from the same
         * properties file (default "gigapaxos.properties"). */
        PaxosConfig.load();
        PaxosConfig.load(ReconfigurationConfig.RC.class);
    }

    static {
        load();
    }

    /**
     * The default demand profile type is DemandProfile.class. This will
     * reconfigure once per request, so you probably want to use something else.
     */
    private static Class<?> demandProfileType = getDemandProfile(); // DEFAULT_DEMAND_PROFILE_TYPE;

    private static Class<?> getClassSuppressExceptions(String className) {
        Class<?> clazz = null;
        try {
            if (className != null && !"null".equals(className)) {
                clazz = Class.forName(className);
            }
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
        return clazz;
    }

    /**
     *
     */
    public static final Class<?> application = getClassSuppressExceptions(Config
            .getGlobalString(RC.APPLICATION));

    /**
     * @return Initial state of default service name that is replicated at all
     * active replicas.
     */
    public static final String getDefaultServiceNameInitialState() {
        try {
            return new JSONObject().put(PaxosConfig.getDefaultServiceName(),
                            Config.getGlobalString(PC.DEFAULT_NAME_INITIAL_STATE))
                    .toString();
        } catch (JSONException e) {
            e.printStackTrace();
            return null;
        }
    }

    /**
     * @return Logger used by all of the reconfiguration package.
     */
    public static final Logger getLogger() {
        return log;
    }

    private static final boolean IS_AGGREGATED_MERGE_SPLIT = true;

    /**
     * Default true now for an improved merge/split implementation. Doing merges
     * in the old way potentially violates RSM safety. True effectively disables
     * the use of {@link RCRecordRequest.RequestTypes#RECONFIGURATION_MERGE}.
     */
    protected static final boolean isAggregatedMergeSplit() {
        return IS_AGGREGATED_MERGE_SPLIT;
    }

    /**
     * Reconfiguration config parameters.
     */
    public static enum RC implements Config.ConfigurableEnum {
        /**
         *
         */
        APPLICATION(
                "edu.umass.cs.reconfiguration.examples.noopsimple.NoopApp"),
        /**
         * Demand profile class name. iOS client requires that this name be specified as a string
         * as opposed to using class.getName()
         */
        DEMAND_PROFILE_TYPE("edu.umass.cs.reconfiguration.reconfigurationutils.DemandProfile"),

        /**
         * Directory where reconfiguration DB is maintained when an embedded DB
         * is used. Can not be changed via properties file.
         */
        RECONFIGURATION_DB_DIR("reconfiguration_DB"),

        /**
         * Prefix of the reconfiguration DB's name. The whole name is obtained
         * as this prefix concatenated with the node ID.
         */
        RECONFIGURATION_DB_PREFIX("reconfiguration_DB"),

        /**
         * {@link edu.umass.cs.gigapaxos.paxosutil.SQL.SQLType} type. Currently,
         * the only other alternative is "MYSQL". Note that this enum has the
         * same name as {@link edu.umass.cs.gigapaxos.PaxosConfig.PC#SQL_TYPE},
         * so the two are currently forced to use the same DB type.
         */
        SQL_TYPE("EMBEDDED_DERBY"),

        /**
         * Selects the reconfigurator DB implementation. "SQL" (default) uses the
         * JDBC-based {@link edu.umass.cs.reconfiguration.SQLReconfiguratorDB};
         * "ROCKSDB" uses the embedded key-value RocksDBReconfiguratorDB.
         */
        RECONFIGURATOR_DB("SQL"),

        /**
         * Whether to use C3P0 connection pooling for the reconfigurator DB's
         * SQL data source. When false, a lightweight non-pooling data source is
         * used (a fresh connection per operation, no idle connections or pool
         * helper threads), reducing the memory/thread footprint. Should
         * generally be false for the single-writer EMBEDDED_SQLITE engine.
         */
        CONNECTION_POOLING(true),

        /**
         * Maximum number of concurrently outstanding DB connections when using
         * the non-pooling (SimpleDataSource) path. 0 means unbounded; 1 means a
         * single serialized connection ("single writer"), which avoids SQLite
         * WAL SQLITE_BUSY_SNAPSHOT conflicts. Ignored when CONNECTION_POOLING is
         * true.
         */
        DB_MAX_CONNECTIONS(0),

        /**
         * Whether reconfigurations should be performed even though
         * AbstractDemandProfile returned a set of active replicas that are
         * identical to the current one. Useful for testing, but should be false
         * in production.
         */
        RECONFIGURE_IN_PLACE(false),
        /**
         * Default TLS authentication mode for client-server communication.
         * Here, "client" means an end-client, not the (more general) initiator
         * of communication. An end-client generally also is the initiator of
         * communication, but the converse is not true. We generally want this
         * to either be CLEAR or SERVER_AUTH, not MUTUAL_AUTH, as it is not
         * generally meaningful for a server to authenticate an end-client for
         * TLS purposes (as opposed to application-level authentication).
         */
        CLIENT_SSL_MODE(SSLDataProcessingWorker.SSL_MODES.CLEAR),
        /**
         * Default TLS authentication mode for server-server communication. We
         * generally want this to be MUTUAL_AUTH as both parties need to
         * authenticate each other.
         */
        SERVER_SSL_MODE(SSLDataProcessingWorker.SSL_MODES.CLEAR),
        /**
         * The default offset added to the active replica or reconfigurator port
         * number in order to get the client-facing port for client-facing
         * request types (CREATE_SERVICE_NAME, DELETE_SERVICE_NAME,
         * REQUEST_ACTIVE_REPLICAS at reconfigurators) and all app request types
         * at active replicas. In general, we need the port for client-facing
         * requests to be different because the TLS authentication mode for
         * client-server and server-server communication may be different.
         */
        CLIENT_PORT_OFFSET(100),

        /**
         *
         */
        CLIENT_PORT_SSL_OFFSET(200),

        /**
         * True if deletes are completed based on probing all actives.
         * <p>
         * Assumption for safety: Safe only if the set of actives does not
         * change or is consistent across reconfigurators (not true by default).
         * This option should only be false in production runs.
         */
        AGGRESSIVE_DELETIONS(true),
        /**
         * True if further reconfigurations can progress without waiting for the
         * previous epoch final state to be dropped cleanly.
         */
        AGGRESSIVE_RECONFIGURATIONS(true),

        /**
         * Default retransmission timeout for coordinated requests in the
         * reconfiguration protocol.
         */
        COMMIT_WORKER_RESTART_PERIOD(2000),

        /**
         * Default restart period for the stop epoch task. All other restart
         * periods are multiples of this time.
         */
        STOP_TASK_RESTART_PERIOD(2000),

        /**
         * Maximum string length of a demand profile message.
         */
        MAX_DEMAND_PROFILE_SIZE(4096),

        /**
         * Whether most recent demand report should be combined with historic
         * demand stats.
         */
        COMBINE_DEMAND_STATS(false),

        /**
         * If true, reconfiguration consists of committing an intent and then a
         * complete both via paxos. If false, reconfiguration for non-RC-group
         * names can proceed with just a single paxos round to commit an intent
         * while using a simple broadcast for the complete. Avoiding the second
         * paxos round is more efficient but has the downside that if the
         * complete message for a name gets lost, some replicas may not be able
         * to initiate further reconfigurations for the name. Using paxos does
         * not guarantee liveness either, but its in-built mechanisms allowing
         * laggard replicas to catch up combined with the CommitWorker mechanism
         * to try to commit the complete until successful ensures that (1) the
         * complete does indeed get eventually committed, and (2) all replicas
         * apply *all* state changes in the same order. The latter property may
         * not hold if TWO_PAXOS_RC is false but is not necessary for safety
         * anyway.
         * <p>
         * We don't allow RC group name or NODE_CONFIG changes to proceed with a
         * single paxos round because reconfigurations can get stuck if a
         * complete arrives a replica before the creation of the new paxos
         * group. The inefficiency of two paxos rounds hardly matters given the
         * high inherent overhead of RC group reconfigurations.
         */
        TWO_PAXOS_RC(true),

        /**
         *
         */
        USE_DISK_MAP_RCDB(true),

        /**
         * This parameter specifies the number of active replicas for a name
         * at upon creation of the name. This parameter is irrelevant if
         * {@link #REPLICATE_ALL} is true and is irrelevant after name creation
         * as the number of replicas thereafter is controlled by the
         * reconfiguration policy.
         */
        DEFAULT_NUM_REPLICAS(3),

        /**
         * True means that a name upon creation will be replicated at all
         * current active replicas; else it will be replicated at at most
         * {@link #DEFAULT_NUM_REPLICAS} randomly chosen active replicas. Note
         * that this parameter is irrelevant after name creation as the number
         * of replicas thereafter is controlled by the reconfiguration policy.
         */
        REPLICATE_ALL(true),

        /**
         * Demand aggregation window for the geo-demand profiler
         * ({@code edu.umass.cs.xdn.XdnGeoDemandProfiler}), in MINUTES. {@code -1} means
         * CUMULATIVE: demand never decays (all-time totals; the historical default). A
         * positive value {@code N} keeps only demand observed in the last {@code N} minutes
         * (a rolling window), so the heatmap and placement reflect CURRENT load rather than
         * all-time totals. Evaluated on the reconfigurator side (where reports are combined).
         */
        XDN_DEMAND_WINDOW_MINUTES(-1),

        /**
         * Period of a recurring demand (a day), in MILLISECONDS, for the geo-demand profiler
         * ({@code edu.umass.cs.xdn.XdnGeoDemandProfiler}). {@code 0} (default) turns the
         * forecast off: placement prices the demand of the last {@code
         * XDN_DEMAND_WINDOW_MINUTES}. A positive value makes placement price the demand that
         * was observed one period ago over the NEXT window, that is from {@code now - period}
         * to {@code now - period + window}: reacting to the last hours of a daily cycle
         * places replicas where the demand is leaving. Until one period has been observed,
         * placement prices all demand observed so far. Needs a positive window.
         */
        XDN_DEMAND_PERIOD_MS(0L),

        /**
         * Upper bound on how many replicas a single demand-driven reconfiguration may
         * swap (default 1 = rolling relocation). Moving one member per epoch keeps a
         * majority of a self-clustering service (Raft, Paxos) alive throughout a
         * multi-member relocation; the next demand report continues the move.
         */
        XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH(1),

        /**
         * Minimum time between two demand-driven placement changes of the same
         * service, so the previous joiner is live before the next member moves.
         */
        XDN_PLACEMENT_COOLDOWN_MS(30_000L),

        /**
         * A demand-driven placement step is held until every current member of the service
         * reports (through replica-info) that it has been serving locally for at least this
         * long and all members are at the same epoch. The cooldown above is a floor; this is
         * the readiness signal that actually gates the next move, since the reconfigurator
         * declares an epoch ready on the survivors' majority before a joiner has pulled its
         * state.
         */
        XDN_PLACEMENT_SETTLE_MS(15_000L),

        /**
         * After a relocated/joined cluster member starts answering on its entry port, its
         * frontend keeps proxying clients to live replicas for this long, so requests do
         * not hit a member that is still re-establishing contact with the cluster leader.
         */
        XDN_CLUSTER_JOINER_GRACE_MS(5_000L),

        /**
         * Demand-driven placement makes no decision until this long after the first demand
         * sample for a service, so that reports from every region have had a chance to
         * arrive (ARs report at most every 10 s) and the first hop is not decided on one
         * region's traffic alone.
         */
        XDN_PLACEMENT_WARMUP_MS(25_000L),

        /**
         * gzip the cluster-member state archive during a relocation handoff. Off by default:
         * on a LAN the transfer is cheap while compressing hundreds of MB on a small AR is
         * the dominant part of the member's downtime. Turn on for WAN relocations.
         */
        XDN_CLUSTER_HANDOFF_GZIP(false),

        /**
         * Leader-aware rolling relocation for cluster-mode services: infer the cluster's
         * coordinator (the member whose coordination traffic fans out to every peer, from the
         * bandwidth profiler's per-peer edges) and retire it last, so a full migration causes
         * exactly one leader election instead of one per hop.
         */
        XDN_PLACEMENT_COORDINATOR_LAST(true),

        /**
         * Gather-then-spread relocation for cluster-mode services with an elected anchor
         * (leader, primary): the reconfigurator never asks the blackbox to transfer
         * leadership. To put the anchor at the site the placement search chose, it first
         * moves every other member to that site (several active replicas must share the
         * site's geolocation), then retires the current anchor last, so the election the
         * move forces can only pick a member at that site; it then moves the non-anchor
         * members, one per epoch, to their target sites and never moves the anchor. With
         * this on, the search runs over sites (one member per site) and prices every set
         * with its best anchor site. It applies only to services whose inference found an
         * anchor, and only while the anchor site has enough nodes to hold the group
         * (group size minus one); otherwise, and when this is off, the rolling move of
         * {@code XDN_PLACEMENT_COORDINATOR_LAST} is used.
         */
        XDN_PLACEMENT_GATHER_THEN_SPREAD(true),

        /**
         * With gather-then-spread: run the coordination inference while the group is
         * gathered on one site. A service without a confident inference is first gathered
         * at a provisional anchor site (the best one if it were a majority-quorum service
         * with a leader), probed there, and then spread. With every member on one site the
         * anchor's peer round trips are equal, so the probe needs only
         * {@code XDN_INFERENCE_GATHERED_DELTA_MS} instead of a delay above twice their
         * spread, and clients see a correspondingly smaller latency excursion. Applies only
         * when some site has as many nodes as the group has members.
         */
        XDN_INFERENCE_GATHER_FIRST(true),

        /** One-way probe delay (ms) while the group is gathered on one site. */
        XDN_INFERENCE_GATHERED_DELTA_MS(20),

        /**
         * One-way delay (ms) the reconfigurator-driven threshold probe adds to the anchor's
         * peer links ({@code XdnCoordinationInference}). The probe calls a round shifted when
         * the write median rises by delta/2, so delta must exceed twice the spread of the
         * anchor's peer round-trip times, or delaying the near peers (which hands the wait to
         * the far ones) and delaying the far peers (which changes nothing) look like
         * non-interchangeable peers. 50 ms suits a metro or regional group; a US-wide group
         * with peers 25 to 80 ms away needs about 150 ms. Keep it below the service's
         * failure-detector timeout (etcd elects after 1 s).
         */
        XDN_INFERENCE_DELTA_MS(50),

        /**
         * Smallest relative saving in the modeled mean latency per request that justifies
         * a demand-driven move (0.10 = 10%). A move costs the departing replica's clients a
         * restart of the service, and two placements of nearly equal cost would otherwise
         * flip-flop every cooldown (seen with Redis on 2026-11-09: six moves in nine minutes
         * between sets that differed by one near-tie member).
         */
        XDN_PLACEMENT_MIN_GAIN(0.10),

        /**
         * Tie-break among placements whose modeled mean latency per request differs by less
         * than {@code XDN_PLACEMENT_MIN_GAIN}: the one whose modeled write median is lower by
         * at least this fraction wins (0.10 = 10%). The mean is dominated by the majority
         * operation, so with 80% reads two leader sites can tie on it while one of them is
         * clearly faster for every write (rqlite and etcd, 2026-12-18: leader kept at CHI,
         * 8 ms above the write median with the leader at IAD). 0 or less disables it.
         */
        XDN_PLACEMENT_TIE_WRITE_GAIN(0.10),

        /**
         * Coordination-aware placement for cluster-mode services: place as many members as
         * a write waits for (measured by coordination inference, which the reconfigurator
         * then triggers by itself) near the demand that writes, and the remaining members
         * near the demand that reads. Off, or while no confident measurement exists, every
         * member follows the centroid of all demand. Needs XDN_CLUSTER_PERTURB_ENABLED on
         * the ActiveReplicas for the inference to run.
         */
        XDN_PLACEMENT_COORDINATION_AWARE(false),

        /**
         * On relocation, re-attach the moved cluster member to the overlay with the SAME IP
         * address it had at the departing node (docker network connect --ip). Keeps identity
         * for protocols that identify members by address rather than by name (Cassandra-style
         * gossip rings) and lets peers' cached connections re-establish to the same endpoint.
         * Falls back to a dynamic address if the old one is not yet released.
         */
        XDN_CLUSTER_HANDOFF_PIN_IP(true),

        /**
         *
         */
        MAX_BATCH_SIZE(10000),

        /**
         * Requesting actives returns a random active replica for this name.
         */
        SPECIAL_NAME("*"),

        /**
         * True if delay profiling is enabled at various places.
         */
        ENABLE_INSTRUMENTATION(false),

        /**
         *
         */
        STAMP_SENDER_ADDRESS_JSON(false),

        /**
         *
         */
        BROADCAST_NAME("**"),

        /**
         * If true, a client actively probes active replicas in order to
         * determine which active replicas are closest to it.
         */
        ORIENT_CLIENT(true),

        /**
         * The maximum number of actives that will be sent to a client when it
         * bootstraps to probe them in order to orient itself
         */
        ORIENT_LIMIT(8),

        /**
         * The closest K servers to a given client IP address.
         */
        CLOSEST_K(3),

        /**
         *
         */
        SEND_CLOSEST_TO_RECONFIGURATORS(true),

        /**
         * A flag to stop even all reporting.
         */
        DISABLE_RECONFIGURATION(false),

        /**
         * True means clients can create or delete names. False means
         * only active replicas can create or delete names provided
         * MUTUAL_AUTH is used between servers.
         */
        ALLOW_CLIENT_TO_CREATE_DELETE(true),

        /**
         * True if app request types are allowed on the server port. False means
         * that only app coordination request types will be allowed.
         */
        ALLOW_APP_TYPES_ON_SERVER_PORT(true),

        /**
         * True means that request IDs will be automatically transformed by
         * {@link ReconfigurableAppClientAsync} if it receives two unequal
         * requests with identical IDs.
         */
        ENABLE_ID_TRANSFORM(false),

        /**
         * True means that the demand profile implementation is tested at bootstrap
         * time to sanity check that its implementation meets the specification.
         */
        TEST_DEMAND_PROFILE(true),

        /**
         * HTTP server port offset relative to reconfigurator port.
         */
        HTTP_PORT_OFFSET(300),

        /**
         * HTTP server port offset relative to reconfigurator port.
         */
        HTTP_PORT_SSL_OFFSET(400),

        /**
         * Enable DnsReconfigurator, which needs admin privilege to bind to port 53
         */
        ENABLE_RECONFIGURATOR_DNS(false),

        /**
         * The default ttl value used by DnsReconfigurator
         */
        DEFAULT_DNS_TTL(30),

        /**
         * The default traffic policy class used by DnsReconfigurator
         */
        DEFAULT_DNS_TRAFFIC_POLICY_CLASS("edu.umass.cs.reconfiguration.dns.NoopDnsTrafficPolicy"),

        /**
         * Enable the HTTP server for reconfigurators.
         */
        ENABLE_RECONFIGURATOR_HTTP(true),

        /**
         * If true, the Reconfigurator HTTP server terminates TLS itself (in
         * Netty) on its existing HTTP port, so an HTTPS client -- e.g. a
         * browser-based dashboard served from GitHub Pages -- can reach the
         * control plane without mixed-content blocking. Uses the PEM cert chain +
         * key at {@link #RECONFIGURATOR_TLS_CERT_CHAIN} /
         * {@link #RECONFIGURATOR_TLS_PRIVATE_KEY} when set, otherwise an ephemeral
         * self-signed cert (untrusted by browsers).
         */
        ENABLE_RECONFIGURATOR_HTTPS(false),

        /**
         * Filesystem path to the PEM certificate chain (fullchain) used for TLS
         * when {@link #ENABLE_RECONFIGURATOR_HTTPS} is true. Empty -> self-signed.
         */
        RECONFIGURATOR_TLS_CERT_CHAIN(""),

        /**
         * Filesystem path to the PEM private key used for TLS when
         * {@link #ENABLE_RECONFIGURATOR_HTTPS} is true.
         */
        RECONFIGURATOR_TLS_PRIVATE_KEY(""),

        /**
         * Enable the HTTP server for active replicas
         */
        ENABLE_ACTIVE_REPLICA_HTTP(false),

        /**
         * HTTP active replica name
         */
        HTTP_ACTIVE_REPLICA_NAME("edu.umass.cs.reconfiguration.http.HttpActiveReplica"),

        /**
         * Enable HttpActiveReplica to listen at port 80, ignoring the offset specified in
         * {@link ReconfigurationConfig#HTTP_PORT_OFFSET}.
         */
        ENABLE_ACTIVE_REPLICA_HTTP_PORT_80(false),

        /**
         * If true, the ActiveReplica HTTP frontend terminates TLS itself (in
         * Netty) instead of relying on an external reverse proxy, removing a
         * data-plane hop. Uses the PEM cert chain + key at
         * {@link #ACTIVE_REPLICA_TLS_CERT_CHAIN} / {@link #ACTIVE_REPLICA_TLS_PRIVATE_KEY}
         * when set, otherwise an ephemeral self-signed cert. When enabled, the
         * frontend binds {@link #ACTIVE_REPLICA_HTTPS_PORT} (default 443).
         */
        ENABLE_ACTIVE_REPLICA_HTTPS(false),

        /**
         * Port the ActiveReplica HTTP frontend binds when
         * {@link #ENABLE_ACTIVE_REPLICA_HTTPS} is true.
         */
        ACTIVE_REPLICA_HTTPS_PORT(443),

        /**
         * Filesystem path to the PEM certificate chain (fullchain) used for TLS
         * when {@link #ENABLE_ACTIVE_REPLICA_HTTPS} is true. Empty -> self-signed.
         */
        ACTIVE_REPLICA_TLS_CERT_CHAIN(""),

        /**
         * Filesystem path to the PEM private key used for TLS when
         * {@link #ENABLE_ACTIVE_REPLICA_HTTPS} is true.
         */
        ACTIVE_REPLICA_TLS_PRIVATE_KEY(""),

        /**
         * When {@link #ENABLE_ACTIVE_REPLICA_HTTPS} is true, also run a tiny
         * plaintext listener on :80 that 308-redirects to the https:// URL. This
         * is not a data-plane hop (it only bounces http-first clients, which then
         * connect directly to the TLS frontend on {@link #ACTIVE_REPLICA_HTTPS_PORT}).
         */
        ENABLE_ACTIVE_REPLICA_HTTPS_REDIRECT(true),

        /**
         * If true, transactions are enabled; else disabled.
         */
        ENABLE_TRANSACTIONS(false),

        /**
         * Enable {@HelloRequest} for an active running behind NAT
         * to be able to communicate to the other replicas
         */
        ENABLE_NAT(false),

        /**
         * The name of the class used to wrap the application's default
         * coordinator.
         */
        COORDINATOR_WRAPPER("edu.umass.cs.txn.DistTransactor"),

        /**
         *
         */
        TX_GROUP_NAME("_TXGROUP_"),

        /**
         * Used to set @link {@link edu.umass.cs.gigapaxos.PaxosManager#setOutOfOrderLimit(int)}.
         */
        OUT_OF_ORDER_LIMIT(100),

        /**
         * Default coordinator: {@link edu.umass.cs.reconfiguration.PaxosReplicaCoordinator}
         */
        REPLICA_COORDINATOR_CLASS("edu.umass.cs.reconfiguration.PaxosReplicaCoordinator"),

        /**
         * Used in the {@link Reconfigurator} to validate the initialState during service or
         * replica group creation. The default empty string indicates no validation is needed.
         */
        INITIAL_STATE_VALIDATOR_CLASS(""),

        /**
         * Optional hook used by the {@link Reconfigurator} to extract a per-service
         * replica-count override from the initial state. Implementations must implement
         * {@link edu.umass.cs.reconfiguration.interfaces.InitialStateNumReplicasExtractor}.
         * The default empty string disables the override so the global DEFAULT_NUM_REPLICAS
         * is used for every new service.
         */
        INITIAL_STATE_NUM_REPLICAS_EXTRACTOR_CLASS(""),

        /**
         * Type of state-diff recorder used in the (@link XdnGigapaxosApp}
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_PB_STATEDIFF_RECORDER_TYPE("FUSELOG"),

        /**
         * How the primary seeds the backups with its non-deterministic INITIAL state.
         *   RSYNC    : out-of-band rsync bulk-copy of the primary's container state to each backup,
         *              then drain the recorder's diff buffer. Legacy; correct only if writes are
         *              quiesced for the whole rsync (otherwise a write concurrent with the smeared
         *              rsync is neither baselined nor shipped -> silently lost). Needs inter-node SSH.
         *   RECORDER : capture the initial state with the configured XDN_PB_STATEDIFF_RECORDER_TYPE
         *              and ship it IN-BAND as the first ordered ApplyStateDiff (atomic capture -> no
         *              rsync seam, no inter-node SSH). Backups are set up via a paxos-ordered
         *              InitBackup so they apply the init diff after their apply mount is ready.
         *              LIMITATION: the whole init state travels in-band through the JVM/paxos
         *              pipeline (held several times over: packet byte[], ReplicableClientRequest,
         *              protobuf ByteString, journal entry), so a LARGE initial state OOMs small-heap
         *              ARs -- validated to OOM a 256MB (even 512MB) heap at ~64MB, while a few MB is
         *              fine. RSYNC streams bytes filesystem-to-filesystem out-of-band with no such
         *              limit; use RSYNC for services with large non-deterministic initial state.
         * Default RSYNC until RECORDER is proven out.
         */
        XDN_PB_INIT_SYNC_MODE("RSYNC"),

        /**
         * Enable mechanism to sync non-deterministic state in primary-backup during
         * initialization. This is generally needed for application that generates
         * non-deterministic safety-critical state, such as apps that use MongoDB, MySQL, etc.
         * Currently, we use rsync that may require ssh-key for the synchronization.
         * It is still experimental, so we suggest to disable it.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_PB_ENABLE_NON_DETERMINISTIC_INIT(true),

        /**
         * Skip a Paxos proposal when a capture is provably empty and its requests can wait for
         * the previous proposal that already contains their effects. If no proposal is still in
         * flight, an empty proposal is sent as a fresh quorum barrier. Disabled by default.
         */
        XDN_PB_SKIP_EMPTY_STATEDIFF_PROPOSAL(false),

        /**
         * The working directory for Fuselog, used to bind the state directory
         * of the replicated stateful services.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_FUSELOG_BASE_DIR("/tmp/xdn/state/fuselog/"),

        /**
         * Anti-entropy round period (ms) for the eventual-consistency
         * LazyReplicaCoordinator: every period, replicas exchange vector clocks and
         * state digests, and a frontier replica ships its checkpoint to lagging peers.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_EVENTUAL_ANTI_ENTROPY_INTERVAL_MS(5000L),

        /**
         * Maximum checkpoint size (bytes) shipped inline inside a LazyCheckpointPacket;
         * larger checkpoints use an out-of-band LargeCheckpointer handle. Must stay
         * below NIO_MAX_PAYLOAD_SIZE with headroom.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_EVENTUAL_CHECKPOINT_INLINE_MAX_BYTES(8_000_000L),

        /**
         * Enables per-replica bandwidth profiling for cluster-mode services: a tiny probe
         * sidecar joins each cluster member's network namespace and the ActiveReplica
         * periodically reads kernel TCP byte counters through it, building directed
         * per-peer traffic edges exposed via the replica-info endpoint.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_BW_TRACER_ENABLED(true),

        /**
         * Container image for the bandwidth probe sidecar (see services/bw-probe/).
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_BW_PROBE_IMAGE("fadhilkurnia/xdn-bw-probe"),

        /**
         * Poll period (ms) for reading TCP byte counters through the bandwidth probe.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_BW_POLL_INTERVAL_MS(1000L),

        /**
         * Trailing window (ms) over which the bandwidth profiler also reports per-edge byte
         * counts (txWindowBytes/rxWindowBytes). The reconfigurator infers a cluster's
         * coordinator from these, not from the lifetime totals, so the answer follows a
         * leader change or a relocation within one window.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_BW_WINDOW_MS(15_000L),

        /**
         * Enables the ActiveReplica's latency-perturbation endpoint
         * (/api/v2/services/{name}/replica/perturb), which delays a cluster member's outbound
         * packets toward chosen peers for coordination inference. Off by default: the
         * endpoint is unauthenticated and slows a live service, so enable it only where the
         * ActiveReplicas' HTTP frontends are reachable by trusted callers alone.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_PERTURB_ENABLED(false),

        /**
         * Upper bound (ms) on the one-way delay a perturbation may inject. Keep it well
         * below the failure-detection/election timeout of the services being probed.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_PERTURB_MAX_DELAY_MS(200L),

        /**
         * Upper bound (ms) on a perturbation's time-to-live; the ActiveReplica removes the
         * delay by itself once it lapses, whether or not the caller comes back.
         * TODO: this should be specific to XDN, and not Gigapaxos config.
         */
        XDN_CLUSTER_PERTURB_MAX_TTL_MS(60_000L),

        /**
         * A flag to enable/disable batching in HttpActiveReplica.
         */
        HTTP_AR_FRONTEND_BATCH_ENABLED(false),

        /**
         * Timeout for frontend request execution in HttpActiveReplica (milliseconds).
         */
        HTTP_AR_FRONTEND_REQUEST_TIMEOUT_MS(120_000L),

        /**
         * Enable reporting demand profile into the Reconfigurators (i.e. Control Plane)
         * upon executing HTTP request in the HttpActiveReplica.
         */
        HTTP_ACTIVE_REPLICA_ENABLE_DEMAND_PROFILER(false),

        /**
         * Number of Netty boss group threads (accepting connections) in HttpActiveReplica.
         * 0 means use Netty default (2 * availableProcessors).
         */
        HTTP_AR_BOSS_THREADS(0),

        /**
         * Number of Netty worker group threads (I/O handling) in HttpActiveReplica.
         * 0 means use Netty default (2 * availableProcessors).
         */
        HTTP_AR_WORKER_THREADS(0),

        /**
         * Multiplier for the write pool size relative to available processors.
         * writePool = max(4, availableProcessors) * this value.
         * 0 means use default (4).
         */
        HTTP_AR_WRITE_POOL_MULTIPLIER(4),

        /**
         * Use Netty's native epoll transport (Linux only) for the HttpActiveReplica frontend
         * and the container-facing forwarder client instead of the JDK NIO transport.
         * Required for HTTP_AR_BUSY_POLL_US; falls back to NIO if the native library is
         * unavailable.
         */
        HTTP_AR_EPOLL(false),

        /**
         * SO_BUSY_POLL timeout in microseconds applied to every accepted frontend socket and
         * every forwarder socket when HTTP_AR_EPOLL is on. The kernel then busy-polls the NIC
         * queue for up to this long inside epoll_wait instead of sleeping for an interrupt,
         * which removes the interrupt and wake-up latency of each network hop at the cost of a
         * spinning event-loop thread. 0 disables it.
         */
        HTTP_AR_BUSY_POLL_US(0)

        ;

        final Object defaultValue;

        RC(Object defaultValue) {
            this.defaultValue = defaultValue;
        }

        @Override
        public Object getDefaultValue() {
            return this.defaultValue;
        }

        @Override
        public String getDefaultConfigFile() {
            return PaxosConfig.DEFAULT_GIGAPAXOS_CONFIG_FILE;
        }

        @Override
        public String getConfigFileKey() {
            return PaxosConfig.GIGAPAXOS_CONFIG_FILE_KEY;
        }
    }

    private static boolean reconfigureInPlace = Config
            .getGlobalBoolean(RC.RECONFIGURE_IN_PLACE);

    private static SSLDataProcessingWorker.SSL_MODES clientSSLMode = SSLDataProcessingWorker.SSL_MODES
            .valueOf(Config.getGlobal(RC.CLIENT_SSL_MODE).toString());

    private static SSLDataProcessingWorker.SSL_MODES serverSSLMode = SSLDataProcessingWorker.SSL_MODES
            .valueOf(Config.getGlobal(RC.SERVER_SSL_MODE).toString());

    private static int clientPortClearOffset = Config
            .getGlobalInt(RC.CLIENT_PORT_OFFSET);

    private static int clientPortSSLOffset = Config
            .getGlobalInt(RC.CLIENT_PORT_SSL_OFFSET);

    private static int httpPortClearOffset = Config
            .getGlobalInt(RC.HTTP_PORT_OFFSET);

    private static int httpPortSSLOffset = Config
            .getGlobalInt(RC.HTTP_PORT_SSL_OFFSET);

    private static boolean aggressiveDeletions = Config
            .getGlobalBoolean(RC.AGGRESSIVE_DELETIONS);

    private static boolean aggressiveReconfigurations = Config
            .getGlobalBoolean(RC.AGGRESSIVE_RECONFIGURATIONS);

    /**
     * Necessary to ensure safety under name re-creations (see
     * {@link #getDelayedDeleteWaitDuration()} below). We also use this timeout
     * for garbage collecting remote checkpoints transferred using the file
     * system.
     *
     * @return The value of MAX_FINAL_STATE_AGE used by paxos. This is the time
     * after which paxos' epoch final state can be safely deleted.
     */
    public static final long getMaxFinalStateAge() {
        return Config.getGlobalInt(PC.MAX_FINAL_STATE_AGE);
    }

    /**
     * The time for which we must wait before finally deleting a name's
     * reconfiguration record (i.e., all memory of that name is lost) must be at
     * least as high as paxos' MAX_FINAL_STATE_AGE, otherwise it can cause the
     * creation of a name or addition of a reconfigurator to stall for
     * arbitrarily long, or worse, violate safety by using incorrect state from
     * previous incarnations.
     *
     * @return The time for which deleted records should be left waiting so that
     * they don't get recreated subsequently with un-garbage-collected
     * copies of epoch final state from previous incarnations.
     */
    public static final long getDelayedDeleteWaitDuration() {
        return getMaxFinalStateAge();
    }

    /**
     * @param newDP
     * @return Old DemandProfile class.
     */
    public static Class<?> setDemandProfile(Class<?> newDP) {
        Class<?> oldDP = demandProfileType;
        demandProfileType = newDP;
        return oldDP;
    }

    /**
     * @return DemandProfile class.
     */
    public static Class<?> getDemandProfile() {
        if (demandProfileType == null) {
            demandProfileType = getClassSuppressExceptions(Config
                    .getGlobalString(RC.DEMAND_PROFILE_TYPE));
        }
        return demandProfileType;
    }

    /**
     * @return True means in-place reconfigurations will still be conducted.
     */
    public static boolean shouldReconfigureInPlace() {
        return reconfigureInPlace;
    }

    /**
     * @return Default ReconfigureUponActivesChange policy.
     */
    public static ReconfigureUponActivesChange getDefaultReconfigureUponActivesChangePolicy() {
        return
                Config.getGlobalBoolean(RC.REPLICATE_ALL) ? ReconfigureUponActivesChange.REPLICATE_ALL :
                        ReconfigureUponActivesChange.DEFAULT;
    }

    /**
     * @param sslMode
     */
    @Deprecated
    public static void setClientSSLMode(
            SSLDataProcessingWorker.SSL_MODES sslMode) {
        clientSSLMode = sslMode;
    }

    /**
     * @return The default SSL mode for client-server communication.
     */
    public static SSLDataProcessingWorker.SSL_MODES getClientSSLMode() {
        return clientSSLMode;
    }

    /**
     * @param sslMode
     */
    @Deprecated
    public static void setServerSSLMode(
            SSLDataProcessingWorker.SSL_MODES sslMode) {
        serverSSLMode = sslMode;
    }

    /**
     * @return The default SSL mode for server-server communication.
     */
    public static SSLDataProcessingWorker.SSL_MODES getServerSSLMode() {
        return serverSSLMode;
    }

    /**
     * @return True if mutual authentication between servers is enabled.
     */
    public static boolean isTLSEnabled() {
        return getServerSSLMode().equals(
                SSLDataProcessingWorker.SSL_MODES.MUTUAL_AUTH);
    }

    /**
     * @return The client port offset, i.e., the port number that is to be added
     * to the standard port in order to get the client-facing port. A
     * nonzero offset is needed to support transport layer security
     * between servers.
     */
    public static int getClientPortOffset() {
        return getClientSSLMode() == SSL_MODES.CLEAR ? Config
                .getGlobalInt(RC.CLIENT_PORT_OFFSET) : Config
                .getGlobalInt(RC.CLIENT_PORT_SSL_OFFSET);
    }

    /**
     * @param port
     * @return Translates port to corresponding client facing port.
     */
    public static int getClientFacingPort(int port) {
        return port + getClientPortOffset();
    }

    /**
     * @param port
     * @return Translates port to corresponding client facing port.
     */
    public static int getClientFacingClearPort(int port) {
        return port + getClientPortClearOffset();
    }

    /**
     * @param port
     * @return Translates port to corresponding client facing port.
     */
    public static int getHTTPPort(int port) {
        return port + getHTTPPortClearOffset();
    }

    /**
     * @param port
     * @return Translates port to corresponding client facing port.
     */
    public static int getHTTPSPort(int port) {
        return port + getHTTPPortSSLOffset();
    }

    /**
     * The port an ActiveReplica's HTTP frontend actually binds, mirroring the
     * precedence in {@link edu.umass.cs.reconfiguration.http.HttpActiveReplica}:
     * HTTPS (443 by default) overrides port 80, which overrides the cleartext
     * offset port. Used when the reconfigurator advertises {@code HTTP_ADDRESS}
     * so the placement reports the port clients can actually reach, not just the
     * offset-derived one.
     *
     * @param consensusPort the node's consensus (TCP listener) port
     * @return the effective HTTP frontend port
     */
    public static int getAdvertisedHTTPPort(int consensusPort) {
        if (Config.getGlobalBoolean(RC.ENABLE_ACTIVE_REPLICA_HTTPS)) {
            return Config.getGlobalInt(RC.ACTIVE_REPLICA_HTTPS_PORT);
        }
        if (Config.getGlobalBoolean(RC.ENABLE_ACTIVE_REPLICA_HTTP_PORT_80)) {
            return 80;
        }
        return getHTTPPort(consensusPort);
    }

    /**
     * @param port
     * @return Translates port to corresponding client facing port.
     */
    public static int getClientFacingSSLPort(int port) {
        return port + getClientPortSSLOffset();
    }

    /**
     * @return The client port SSL offset, i.e., the port number that is to be added
     * to the standard port in order to get the client-facing SSL port. A
     * nonzero offset is needed to separate client-client communication from
     * server-server communication and to support transport layer security
     * between servers.
     */
    public static int getClientPortSSLOffset() {
        return clientPortSSLOffset;
    }

    /**
     * @return The client port  offset, i.e., the port number that is to be added
     * to the standard port in order to get the client-facing port. A
     * nonzero offset is needed to separate client-client communication from
     * server-server communication and to support transport layer security
     * between servers.
     */
    public static int getClientPortClearOffset() {
        return clientPortClearOffset;
    }

    /**
     * @return The client port HTTTPS offset, i.e., the port number that is to be added
     * to the standard port in order to get the client-facing HTTPS port. A
     * nonzero offset is needed to separate client-client communication from
     * server-server communication and to support transport layer security
     * between servers.
     */
    public static int getHTTPPortSSLOffset() {
        return httpPortSSLOffset;
    }

    /**
     * @return The client port HTTTP offset, i.e., the port number that is to be added
     * to the standard port in order to get the client-facing HTTP port. A
     * nonzero offset is needed to separate client-client communication from
     * server-server communication and to support transport layer security
     * between servers.
     */
    public static int getHTTPPortClearOffset() {
        return httpPortClearOffset;
    }


    /**
     * @return True is aggressive recreations allowed.
     */
    public static boolean aggressiveDeletionsAllowed() {
        return aggressiveDeletions;
    }

    /**
     * @return True is aggressive reconfigurations are allowed.
     */
    public static boolean aggressiveReconfigurationsAllowed() {
        return aggressiveReconfigurations;
    }

    protected static String DEFAULT_RECONFIGURATOR_PREFIX = "reconfigurator.";

    /**
     * @return A map of names and socket addresses corresponding to servers
     * hosting paxos replicas.
     */
    public static Map<String, InetSocketAddress> getReconfigurators() {
        Map<String, InetSocketAddress> map = new HashMap<String, InetSocketAddress>();
        // Config config = Config.getConfig(PC.class);
        Properties config = PaxosConfig.getAsProperties();

        Set<String> keys = config.stringPropertyNames();
        String reconfiguratorServerKeyRegexPattern =
                String.format("^%s[a-zA-Z0-9\\-_]*$", DEFAULT_RECONFIGURATOR_PREFIX);
        for (String key : keys) {
            if (key.trim().startsWith(DEFAULT_RECONFIGURATOR_PREFIX) &&
                    key.matches(reconfiguratorServerKeyRegexPattern)) {
                map.put(key.replaceFirst(DEFAULT_RECONFIGURATOR_PREFIX, ""),
                        Util.getInetSocketAddressFromString(config
                                .getProperty(key)));
            }
        }
        if (map.isEmpty())
            throw new RuntimeException(
                    "Unable to find any reconfigurators "
                            + (!new File(
                            PaxosConfig.DEFAULT_GIGAPAXOS_CONFIG_FILE)
                            .exists()
                            && (System
                            .getProperty(PaxosConfig.GIGAPAXOS_CONFIG_FILE_KEY) == null || !new File(
                            System.getProperty(PaxosConfig.GIGAPAXOS_CONFIG_FILE_KEY))
                            .exists()) ? "because no gigapaxos properties file was found"
                            + " either at the default location \""
                            + PaxosConfig.DEFAULT_GIGAPAXOS_CONFIG_FILE
                            + "\" (relative to the current directory "
                            + new File(".").getAbsolutePath().replaceFirst(".$", "")
                            + ") or at a custom location specified as -D"
                            + PaxosConfig.GIGAPAXOS_CONFIG_FILE_KEY
                            + "="
                            : ""));
        return map;
    }

    /**
     * @return Returns only reconfigurator addresses.
     */
    public static Set<InetSocketAddress> getReconfiguratorAddresses() {
        return new HashSet<InetSocketAddress>(getReconfigurators().values());
    }

    /**
     * @return Gets only reconfigurator String IDs.
     */
    public static Set<String> getReconfiguratorIDs() {
        return new HashSet<String>(getReconfigurators().keySet());
    }

    /**
     * @param args
     * @return Replicable app created via reflection.
     */
    protected static Replicable createApp(String[] args) {
        if (ReconfigurationConfig.application != null) {
            // get the App's constructors
            boolean hasStringArrConstructor = false;
            boolean hasDefaultConstructor = false;
            for (Constructor<?> c : ReconfigurationConfig.application.getConstructors()) {
                if (c.getParameterCount() == 1 && c.getParameterTypes()[0].equals(String[].class)) {
                    hasStringArrConstructor = true;
                }
                if (c.getParameterCount() == 0) {
                    hasDefaultConstructor = true;
                }
                if (hasStringArrConstructor && hasDefaultConstructor) {
                    break;
                }
            }

            // validate valid constructors
            if (!hasDefaultConstructor && !hasStringArrConstructor) {
                getLogger()
                        .severe("App "
                                + ReconfigurationConfig.application
                                .getSimpleName()
                                + " must support a constructor with a single String[] argument"
                                + " or the default constructor (with no arguments).");
                System.exit(1);
            }

            try {
                if (hasStringArrConstructor) {
                    return (Replicable) ReconfigurationConfig.application
                            .getConstructor(String[].class).newInstance(
                                    new Object[]{args});
                }

                getLogger().info(
                        ReconfigurationConfig.application
                                + " does not support (String[]) constructor;"
                                + " trying default constructor instead");
                return (Replicable) ReconfigurationConfig.application
                        .getConstructor().newInstance();
            } catch (InstantiationException | IllegalAccessException
                     | IllegalArgumentException | InvocationTargetException
                     | NoSuchMethodException | SecurityException e) {
                getLogger()
                        .severe("App "
                                + ReconfigurationConfig.application
                                .getSimpleName()
                                + " is failed to be initialized. Exception: "
                                + e);
                System.exit(1);
            }
        }
        return null;
    }

    /**
     * @param nameStates
     * @param batchSize
     * @return Array of CreateServiceName objects each of which is a batch
     * create of up to batchSize names and corresponds to the same RC
     * group.
     */
    public static CreateServiceName[] makeCreateNameRequest(
            Map<String, String> nameStates, int batchSize) {
        return makeCreateNameRequest(nameStates, batchSize,
                ReconfigurationConfig.getReconfiguratorIDs());
    }

    /**
     * @param nameStates
     * @param batchSize
     * @param reconfigurators
     * @return Array of CreateServiceName objects each of which is a batch
     * create of up to batchSize names and corresponds to the same RC
     * group.
     */
    public static CreateServiceName[] makeCreateNameRequest(
            Map<String, String> nameStates, int batchSize,
            Set<String> reconfigurators) {
        // each set in batches below corresponds to a different RC group
        Collection<Set<String>> batches = ConsistentReconfigurableNodeConfig
                .splitIntoRCGroups(nameStates.keySet(), reconfigurators);

        Set<CreateServiceName> creates = new HashSet<CreateServiceName>();
        // each nameStatesCur batch is limited to batchSize
        for (Set<String> batch : batches) {
            Map<String, String> nameStatesCur = new HashMap<String, String>();
            for (Iterator<String> nameIter = batch.iterator(); nameIter
                    .hasNext(); ) {
                String name = nameIter.next();
                nameStatesCur.put(name, nameStates.get(name));
                // reached batchSize or last element of set
                if (nameStatesCur.size() == batchSize || !nameIter.hasNext()) {
                    // make a single batched create
                    creates.add(new CreateServiceName(nameStatesCur));
                    nameStatesCur = new HashMap<String, String>();
                }
            }
        }
        return creates.toArray(new CreateServiceName[0]);
    }

    /**
     * Command-line options
     */
    public static enum CommandArgs {
        /**
         *
         */
        START_ALL,

        /**
         *
         */
        start,

        /**
         *
         */
        all,

        /**
         *
         */
        clear,

        /**
         *
         */
        appArgs,
    }

    ;

    /**
     * @param level
     */
    public static void setConsoleHandler(Level level) {
        ConsoleHandler handler = new ConsoleHandler();
        handler.setLevel(level);
        getLogger().setLevel(level);
        getLogger().addHandler(handler);
        getLogger().setUseParentHandlers(false);

        PaxosConfig.getLogger().setLevel(level);
        PaxosConfig.getLogger().addHandler(handler);
        PaxosConfig.getLogger().setUseParentHandlers(false);

        NIOTransport.getLogger().setLevel(level);
        NIOTransport.getLogger().addHandler(handler);
        NIOTransport.getLogger().setUseParentHandlers(false);
    }

    /**
     *
     */
    public static void setConsoleHandler() {
        if (System.getProperty("java.util.logging.config.file") == null)
            setConsoleHandler(Level.INFO);
    }

    protected static CreateServiceName[] testMakeCreateNameRequest(String name,
                                                                   String state, int numRequests, int batchSize) {
        Util.assertAssertionsEnabled();
        Map<String, String> nameStates = new HashMap<String, String>();
        for (int i = 0; i < numRequests; i++)
            nameStates.put(name + i, state);
        CreateServiceName[] creates = makeCreateNameRequest(nameStates,
                batchSize);
        ConsistentHashing<String> ch = new ConsistentHashing<String>(
                ReconfigurationConfig.getReconfiguratorIDs());
        String name0 = null;
        for (CreateServiceName create : creates)
            for (String curName : create.nameStates.keySet())
                assert (ch.getReplicatedServers(curName).equals(ch
                        .getReplicatedServers(name0 == null ? name0 = curName
                                : name0)));
        return creates;
    }

    /**
     * @param request
     * @param stringify
     * @return Stringifiable object if stringify
     */
    public static Object getSummary(ClientRequest request, boolean stringify) {
        if (stringify)
            return getSummary(request);
        return null;
    }

    private static final boolean ENABLE_INSTRUMENTATION = Config
            .getGlobalBoolean(RC.ENABLE_INSTRUMENTATION);

    /**
     * @param n
     * @return Used internally by reconfiguration classes.
     */
    public static boolean instrument(int n) {
        return ENABLE_INSTRUMENTATION && Util.oneIn(n);
    }

    /**
     * @param request
     * @return Stringifiable object.
     */
    public static Object getSummary(ClientRequest request) {
        return request.getSummary();
    }

    /* Methods to use gpServer.sh */
    private static enum DefaultProps {
        GIGAPAXOS_CONFIG("gigapaxosConfig"),

        KEYSTORE("javax.net.ssl.keyStore"),

        KEYSTORE_PASSWORD("javax.net.ssl.keyStorePassword"),

        TRUSTSTORE("javax.net.ssl.trustStore"),

        TRUSTSTORE_PASSWORD("javax.net.ssl.trustStorePassword"),

        LOGGING_PROPERTIES("java.util.logging.config.file"),

        ;

        final String key;

        DefaultProps(String key) {
            this.key = key;
        }

        static String getProperties() {
            String s = "", val = null;
            for (DefaultProps prop : DefaultProps.values())
                s += ((val = System.getProperty(prop.key)) != null ? " -D"
                        + prop.key + "=" + val : "");
            return s;
        }
    }


    private static String getFullCommand(String gpServerScriptFile,
                                         String gigapaxosPropertiesFile, String otherSystemProperties,
                                         String command) {
        return gpServerScriptFile
                + (gigapaxosPropertiesFile != null ? " -DgigapaxosConfig="
                + gigapaxosPropertiesFile
                : (System
                .getProperty(DefaultProps.GIGAPAXOS_CONFIG.key)) != null ? " -DgigapaxosConfig="
                + System.getProperty(DefaultProps.GIGAPAXOS_CONFIG.key)
                : "") + " " + DefaultProps.getProperties()
                + " "
                + (otherSystemProperties != null ? otherSystemProperties : "")
                + " " + command;
    }

    private static String homePath(String path) {
        return System.getProperty("user.home") + "/" + path;
    }

    /**
     * @param args
     */
    public static void main(String[] args) {
        System.out.println(getFullCommand(
                homePath("gigapaxos/bin/gpServer.sh"),
                homePath("gigapaxos/conf/gigapaxos.properties"), null,
                "start all"));
        System.out.println(ReconfigurationConfig.getReconfiguratorAddresses());
    }

    /**
     * This enum specifies the reconfiguration behavior when active replicas are
     * added or removed.
     */
    public static enum ReconfigureUponActivesChange {
        /**
         * Do nothing when the set of active replicas changes.
         */
        DEFAULT(0),

        /**
         * Reconfigure to the current set of all active replicas.
         */
        REPLICATE_ALL(1),

        /**
         * Invoke app policy that specifies whether/how to reconfigure.
         */
        CUSTOM(2);

        final int number;

        ReconfigureUponActivesChange(int n) {
            this.number = n;
        }
    }
}
