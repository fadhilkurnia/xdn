package edu.umass.cs.bluegreenprimarybackup;

import edu.umass.cs.bluegreenprimarybackup.packets.*;
import edu.umass.cs.gigapaxos.PaxosConfig;
import edu.umass.cs.gigapaxos.PaxosManager;
import edu.umass.cs.gigapaxos.interfaces.ExecutedCallback;
import edu.umass.cs.gigapaxos.interfaces.Replicable;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.nio.GenericMessagingTask;
import edu.umass.cs.nio.interfaces.IntegerPacketType;
import edu.umass.cs.nio.interfaces.Messenger;
import edu.umass.cs.nio.interfaces.NodeConfig;
import edu.umass.cs.nio.interfaces.Stringifiable;
import edu.umass.cs.reconfiguration.reconfigurationutils.AbstractDemandProfile;
import edu.umass.cs.reconfiguration.reconfigurationutils.RequestParseException;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.XdnApp;
import edu.umass.cs.xdn.recorder.AbstractStateDiffRecorder;
import edu.umass.cs.xdn.recorder.AbstractStateDiffRecorder.LiveDirType;
import edu.umass.cs.xdn.request.XdnHttpRequest;
import edu.umass.cs.xdn.request.XdnHttpRequestBatch;
import edu.umass.cs.xdn.request.XdnStopRequest;
import edu.umass.cs.xdn.service.ConsistencyModel;
import edu.umass.cs.xdn.service.ServiceInstance;
import edu.umass.cs.xdn.service.ServiceProperty;
import edu.umass.cs.xdn.utils.Shell;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.*;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * BlueGreenPrimaryBackupManager implements the xdn primary-backup event/action protocol designed
 * across the prior conversation. This is a from-scratch implementation, independent of
 * edu.umass.cs.primarybackup.PrimaryBackupManager.
 *
 * <p>This is a BOILERPLATE / starting point. Event handler bodies follow the pseudocode exactly as
 * designed, with container/recorder integration left as TODO stubs pointing at SandboxManager /
 * AbstractStateDiffRecorder, since the exact ServiceInstance construction wasn't traced in this
 * pass.
 *
 * <p>Known deliberate gaps (per design discussion, left for the fuzzer/tester to surface before
 * hardening): - Any single missed/reordered ApplyStateDiff aggressively triggers this node to
 * attempt to become primary (no distinction between "primary is actually dead" and "one packet got
 * dropped"). - No drain-before-stop when switching blue/green backup containers. - No explicit
 * handling of duplicate/stale (difference &lt;= 0) state diffs beyond falling through as a no-op. -
 * Possible unsynchronized race between createReplicaGroup()'s own coordinator-nudge retry loop and
 * the background startPollingForCoordinatorStatus() poller, both of which may call
 * tryToBePaxosCoordinator()/getPaxosCoordinator() concurrently.
 *
 * @param <NodeIDType> the type used to identify nodes in the system.
 */
public class BlueGreenPrimaryBackupManager<NodeIDType> {

  private enum Role {
    BACKUP,
    PRIMARY_CANDIDATE,
    PRIMARY,
    STOPPED
  }

  private final NodeIDType myNodeID;
  private final Stringifiable<NodeIDType> unstringer;
  private final XdnApp app;
  private final PaxosManager<NodeIDType> paxosManager;
  private final Messenger<NodeIDType, JSONObject> messenger;
  private final ConcurrentHashMap<Long, RequestAndCallback> forwardedRequests =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, AbstractStateDiffRecorder.LiveDirType>
      currentLiveDirType = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ReentrantLock> snpDiffApplyLocks =
      new ConcurrentHashMap<>();

  private record RequestAndCallback(
      Request request, ExecutedCallback callback, long forwardStartNanos, boolean isWriteRequest) {}

  private final Logger logger =
      Logger.getLogger(BlueGreenPrimaryBackupManager.class.getSimpleName());

  // -------------------------------------------------------------------------
  // Per-service protocol state, keyed by serviceName.
  // -------------------------------------------------------------------------
  /** Keep track of the nodes in the replica group */
  private final ConcurrentHashMap<String, Set<NodeIDType>> replicaGroups =
      new ConcurrentHashMap<>();

  /** Placement epoch currently known for this service (set of nodes hosting it). */
  private final ConcurrentHashMap<String, Integer> currPlacement = new ConcurrentHashMap<>();

  /** Node ID of the current primary for this service. */
  private final ConcurrentHashMap<String, NodeIDType> currPrimaryID = new ConcurrentHashMap<>();

  /** This node's current role for the service. */
  private final ConcurrentHashMap<String, Role> currentRole = new ConcurrentHashMap<>();

  /** Epoch of the current primary within the current placement. */
  private final ConcurrentHashMap<String, Integer> currPrimaryEpoch = new ConcurrentHashMap<>();

  // Count of state diffs commited so far, used for gap detection.
  private final ConcurrentHashMap<String, Integer> cmtStateDiffCount = new ConcurrentHashMap<>();
  // Count of state diffs applied to `snp/` from `cmtDiff/`
  private final ConcurrentHashMap<String, Integer> snpStateDiffCount = new ConcurrentHashMap<>();
  // stateDiffCount at the time the backup last switched live containers (blue/green).
  private final ConcurrentHashMap<String, Integer> liveStateDiffCount = new ConcurrentHashMap<>();

  // -------------------------------------------------------------------------
  // Event action protocol state
  // -------------------------------------------------------------------------

  private final ConcurrentHashMap<String, BlockingQueue<Object>> eventQueues =
          new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Thread> dispatcherThreads = new ConcurrentHashMap<>();

  private final ConcurrentHashMap<String, BlockingQueue<SnpApplyItem>> snpApplyQueues =
          new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Future<?>> snpApplyLoops = new ConcurrentHashMap<>();

  // Writes that ran on the primary and are not committed yet, one counter per primary term.
  private final ConcurrentHashMap<String, AtomicInteger> uncommittedWrites =
          new ConcurrentHashMap<>();

  private final ConcurrentHashMap<String, BlockingQueue<PendingWrite>> doneQueues =
          new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Future<?>> captureLoops = new ConcurrentHashMap<>();

  /** Diffs handed to Paxos whose client callbacks have not been answered yet, per service. */
  private final ConcurrentHashMap<String, Set<InFlightDiff>> inFlightDiffs =
          new ConcurrentHashMap<>();

  /** Stop bookkeeping per service. Created by the first stop request or the first stop event. */
  private final ConcurrentHashMap<String, StopState> stopStates = new ConcurrentHashMap<>();

  /**
   * The newest placement this node created for the service. Set by the create event, so unlike
   * currPlacement it is ahead as soon as the create is done. A drop for an older placement is
   * ignored.
   */
  private final ConcurrentHashMap<String, Integer> createdPlacement = new ConcurrentHashMap<>();

  private final ConcurrentHashMap<String, ScheduledFuture<?>> coordinatorStatusPollers =
          new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ScheduledFuture<?>> refreshTimers =
          new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ExecutorService> refreshBackupExecutors =
          new ConcurrentHashMap<>();

  private final ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(2);

  {
    scheduler.setRemoveOnCancelPolicy(true);
  }

  private static final class CreateReplicaGroupEvent<N> {
    final int placement;
    final String initialState;
    final Set<N> nodes;
    final String placementMetadata;
    final CompletableFuture<Boolean> result = new CompletableFuture<>();

    CreateReplicaGroupEvent(
            int placement, String initialState, Set<N> nodes, String placementMetadata) {
      this.placement = placement;
      this.initialState = initialState;
      this.nodes = nodes;
      this.placementMetadata = placementMetadata;
    }
  }

  private static final class CoordinatorStatusPolledEvent<N> {
    final N coordinator;
    final Integer placement;

    CoordinatorStatusPolledEvent(N coordinator, Integer placement) {
      this.coordinator = coordinator;
      this.placement = placement;
    }
  }

  private static final class RefreshBackupStartEvent {
    final LiveDirType liveDir;
    int stateDiffCount; // set by the dispatcher, under the snp apply lock

    RefreshBackupStartEvent(LiveDirType liveDir) {
      this.liveDir = liveDir;
    }
  }

  private static final class RefreshBackupCompleteEvent {
    final int stateDiffCount;
    final LiveDirType liveDir;

    RefreshBackupCompleteEvent(int stateDiffCount, LiveDirType liveDir) {
      this.stateDiffCount = stateDiffCount;
      this.liveDir = liveDir;
    }
  }

  /** The executor could not bring up the refreshed backup. The dispatcher retries later. */
  static final class RefreshBackupFailedEvent {
    final LiveDirType liveDir;

    RefreshBackupFailedEvent(LiveDirType liveDir) {
      this.liveDir = liveDir;
    }
  }

  private record DiffCommittedEvent(
          int placement, int pEpoch, int count, boolean handled, ExecutedCallback callback) {}

  /** `uncommitted` is the counter this entry raised. It is null for reads. */
  private record PendingWrite(
          Request request,
          ExecutedCallback callback,
          int placement,
          int pEpoch,
          AtomicInteger uncommitted) {
    boolean sameEpochAs(PendingWrite p) {
      return (placement == p.placement) && (pEpoch == p.pEpoch);
    }
  }

  private record SnpApplyItem(String filename, int count, boolean isLargeDiff, byte[] diff, String primaryID) {}

  /** A committed stop request, queued for the dispatcher thread. */
  private record StopEvent(XdnStopRequest stop) {}

  /** Asks the dispatcher to forget the service. The future completes when the teardown is done. */
  private record DropEvent(int epoch, CompletableFuture<Boolean> result) {}

  /** The ActiveReplica callback of one stop request, answered once the stop work is finished. */
  private record PendingStopCallback(XdnStopRequest stop, ExecutedCallback callback) {}

  /** Guarded by its own monitor. `done` and `pending` must only change under it. */
  private static final class StopState {
    boolean done = false;
    final List<PendingStopCallback> pending = new ArrayList<>();
  }

  /** One proposed diff. Its clients are answered at most once, whoever gets there first. */
  private static final class InFlightDiff {
    final Thread owner; // the capture loop thread that proposed it
    private final ExecutedCallback callback;
    private final AtomicBoolean answered = new AtomicBoolean(false);

    InFlightDiff(Thread owner, ExecutedCallback callback) {
      this.owner = owner;
      this.callback = callback;
    }

    void answer(Request request, boolean handled) {
      if (answered.compareAndSet(false, true)) {
        callback.executed(request, handled);
      }
    }
  }

  private ConsistencyModel getConsistencyModel(String serviceName) {
    ServiceInstance instance = this.app.getServiceInstance(serviceName);
    if (instance == null) throw new RuntimeException(serviceName + " instance does not exist");
    return instance.property.getConsistencyModel();
  }

  // LINEARIZABLE and LINEARIZABILITY both mean linearizable.
  private boolean isLinearizable(String serviceName) {
    ConsistencyModel model = getConsistencyModel(serviceName);
    return model == ConsistencyModel.LINEARIZABLE || model == ConsistencyModel.LINEARIZABILITY;
  }

  private boolean isSequential(String serviceName) {
    return getConsistencyModel(serviceName) == ConsistencyModel.SEQUENTIAL;
  }

  /** The cookie that carries "<placement>.<count>" of the client's latest write. */
  private static String stateDiffCookieName(String serviceName) {
    return "XDN-PB-SC-" + serviceName;
  }

  /** Parses "<placement>.<count>". Returns null unless both parts are non-negative integers. */
  private static int[] parseStateDiffCookie(String raw) {
    int dot = raw.indexOf('.');
    if (dot <= 0 || dot == raw.length() - 1) return null;
    try {
      int placement = Integer.parseInt(raw.substring(0, dot));
      int count = Integer.parseInt(raw.substring(dot + 1));
      if (placement < 0 || count < 0) return null;
      return new int[] {placement, count};
    } catch (NumberFormatException e) {
      return null;
    }
  }

  // -------------------------------------------------------------------------
  // Dispatcher loop. One thread per service, started by createReplicaGroup().
  // -------------------------------------------------------------------------

  private void runDispatcherLoop(String serviceName, BlockingQueue<Object> queue) {
    // Initialize the replica's service state
    currPlacement.put(serviceName, -1);
    currPrimaryEpoch.put(serviceName, -1);
    cmtStateDiffCount.put(serviceName, -1);
    snpStateDiffCount.put(serviceName, -1);
    liveStateDiffCount.put(serviceName, -1);
    currentRole.put(serviceName, Role.BACKUP);

    startPollingForCoordinatorStatus(serviceName);

    while (true) {
      Object event;
      try {
        event = queue.take(); // Blocks until an event enters the queue
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }

      try {
        if (event instanceof CreateReplicaGroupEvent<?> e) {
          boolean success = handleCreateReplicaGroupEvent(serviceName, e);
          e.result.complete(success);
        } else if (event instanceof CoordinatorStatusPolledEvent<?> e) {
          handleCoordinatorStatusPolledEvent(serviceName, e);
        } else if (event instanceof StartEpochPacket p) {
          // Blocking. Stops and starts containers.
          handleStartEpochPacket(serviceName, p);
        } else if (event instanceof ApplyStateDiffPacket p) {
          handleApplyStateDiffPacket(serviceName, p);
        } else if (event instanceof RefreshBackupStartEvent e) {
          Role roleNow = currentRole.get(serviceName);
          if (roleNow == Role.PRIMARY_CANDIDATE) {
            // Might lose the race and stay a backup. Keep the timer alive and look again later.
            scheduleRefresh(serviceName, e.liveDir);
            continue;
          }
          if (roleNow != Role.BACKUP) {
            continue;
          }

          ReentrantLock lock = snpDiffApplyLocks.get(serviceName);
          lock.lock();
          try {
            // Read the count and copy snp/ under one lock, so an apply cannot slip in between
            e.stateDiffCount = snpStateDiffCount.get(serviceName);
            if (currentLiveDirType.get(serviceName) != null
                    && e.stateDiffCount <= liveStateDiffCount.get(serviceName)) {
              // Nothing new. Try again later.
              scheduleRefresh(serviceName, e.liveDir);
              continue;
            }
            this.app.initializeLiveDirectory(serviceName, e.liveDir);
          } finally {
            lock.unlock();
          }
          // Non-blocking. Hands the slow part to the refresh executor.
          handleRefreshBackupStartEvent(serviceName, e);
        } else if (event instanceof RefreshBackupCompleteEvent e) {
          handleRefreshBackupCompleteEvent(serviceName, e);
        } else if (event instanceof RefreshBackupFailedEvent e) {
          handleRefreshBackupFailedEvent(serviceName, e);
        } else if (event instanceof DiffCommittedEvent e) {
          handleDiffCommittedEvent(serviceName, e);
        } else if (event instanceof StopEvent e) {
          // Blocking. Stops containers.
          handleStopEvent(serviceName, e);
        } else if (event instanceof DropEvent e) {
          // Blocking. Forgets the service. This thread ends right after.
          if (handleDropEvent(serviceName, queue, e)) {
            return;
          }
        } else {
          throw new RuntimeException(
                  "Unknown Dispatcher Event: " + event.getClass().getSimpleName());
        }
      } catch (Throwable t) {
        logger.log(Level.SEVERE, myNodeID + ":PBM event failed for " + serviceName, t);
        if (event instanceof CreateReplicaGroupEvent<?> e) {
          e.result.complete(false);
        } else if (event instanceof RefreshBackupStartEvent e) {
          scheduleRefresh(serviceName, e.liveDir);
        } else if (event instanceof DropEvent e) {
          e.result().complete(false);
        }
      }
    }
  }

  // -------------------------------------------------------------------------
  // Dispatcher handlers
  // -------------------------------------------------------------------------

  private boolean handleCreateReplicaGroupEvent(
          String serviceName, CreateReplicaGroupEvent<?> event) {
    // Early return for stale placement epochs
    if (event.placement < currPlacement.get(serviceName)) {
      return true;
    }

    @SuppressWarnings("unchecked")
    Set<NodeIDType> nodes = (Set<NodeIDType>) event.nodes;

    // Passes "xdn:init..." or "xdn:final..." to createServiceInstance(). No container started yet.
    paxosManager.createPaxosInstanceForcibly(
            serviceName, event.placement, nodes, app, event.initialState, 0L);
    replicaGroups.put(serviceName, nodes);
    createdPlacement.put(serviceName, event.placement);

    // A node that stays in the new placement is still STOPPED from the old one. Bring it back as a
    // backup. handleStartEpochPacket then sees a newer placement and resets the counts, the lock
    // and the apply thread. Runs on the dispatcher thread, so no poll event can slip in between.
    if (currentRole.get(serviceName) == Role.STOPPED
            && event.placement > currPlacement.get(serviceName)) {
      stopStates.remove(serviceName); // else the next stop is treated as a duplicate
      currentRole.put(serviceName, Role.BACKUP);
      startPollingForCoordinatorStatus(serviceName); // the stop cancelled it
    }

    // If the client names a preferred node as the primary, *try* to make that node the paxos
    // coordinator (the coordinator automatically becomes the primary).
    NodeIDType preferredCoordinator = null;
    if (event.placementMetadata != null) {
      try {
        JSONObject json = new JSONObject(event.placementMetadata);
        String preferredCoordinatorNodeId =
                json.getString(AbstractDemandProfile.Keys.PREFERRED_COORDINATOR.toString());
        preferredCoordinator = unstringer.valueOf(preferredCoordinatorNodeId);
      } catch (JSONException e) {
        logger.log(
                Level.WARNING,
                "{0}:PBM failed to parse preferred coordinator in placement metadata: {1}",
                new Object[] {myNodeID, e});
      }
    }

    if (preferredCoordinator != null && preferredCoordinator.equals(myNodeID)) {
      paxosManager.tryToBePaxosCoordinator(serviceName);
    }

    return true;
  }

  private boolean handleCoordinatorStatusPolledEvent(
          String serviceName, CoordinatorStatusPolledEvent<?> event) {
    if (currentRole.get(serviceName) == Role.STOPPED)
      return true; // a poll queued before the stop must not bring the service back

    if (event.coordinator == null || event.placement == null)
      return true;

    // StartEpochPacket is only proposed by the node designated as the primary
    if (!myNodeID.equals(event.coordinator))
      return true;

    int curPlacement = currPlacement.get(serviceName);
    if (event.placement < curPlacement)
      return true; // stale

    int nextPrimaryEpoch;
    if (curPlacement < event.placement) {
      nextPrimaryEpoch = 0;
    } else {
      if (myNodeID.equals(currPrimaryID.get(serviceName))) {
        return true;
      }
      nextPrimaryEpoch = currPrimaryEpoch.get(serviceName) + 1;
    }

    currentRole.put(serviceName, Role.PRIMARY_CANDIDATE);
    StartEpochPacket packet =
            new StartEpochPacket(serviceName, event.placement, nextPrimaryEpoch, myNodeID.toString());
    paxosManager.propose(serviceName, packet, (r, handled) -> {});
    return true;
  }

  private boolean handleApplyStateDiffPacket(String serviceName, ApplyStateDiffPacket p) {
    if (currentRole.get(serviceName) == Role.STOPPED)
      return true;

    // A diff from an old placement or an old primary epoch is stale. Drop it.
    if (p.getPlacement() != currPlacement.get(serviceName)
            || p.getPrimaryEpoch() != currPrimaryEpoch.get(serviceName)) {
      logger.log(
              Level.WARNING,
              "{0}:PBM dropping stale diff for {1}",
              new Object[] {myNodeID, serviceName});
      return true;
    }

    int count = p.getStateDiffCount();
    int difference = count - cmtStateDiffCount.get(serviceName);
    if (difference == 1) {
      snpApplyQueues
              .get(serviceName)
              .add(new SnpApplyItem(
                      p.getDiffFilename(), count, p.isLargeDiff(), p.getStateDiff(), p.getPrimaryID()));
      cmtStateDiffCount.put(serviceName, count);
    } else if (difference > 1) {
      // A diff was lost. Try to become the primary. One proposal is enough while one is pending.
      if (currentRole.get(serviceName) != Role.PRIMARY_CANDIDATE) {
        currentRole.put(serviceName, Role.PRIMARY_CANDIDATE);
        paxosManager.propose(
                serviceName,
                new StartEpochPacket(
                        serviceName,
                        currPlacement.get(serviceName),
                        currPrimaryEpoch.get(serviceName) + 1,
                        myNodeID.toString()),
                (r, handled) -> {});
      }
    }
    // difference <= 0 is a duplicate, ignore it.
    return true;
  }

  // -------------------------------------------------------------------------
  // Apply thread. Applies committed diffs to snp/ in order, one per service.
  // -------------------------------------------------------------------------

  private static final int FETCH_RETRY_MS = 5_000;

  // Services whose apply thread is transferring a large diff right now
  private final Set<String> fetching = ConcurrentHashMap.newKeySet();

  private enum FetchResult {
    FETCHED,
    MISSING,
    UNREACHABLE
  }

  private void startApplyThread(String serviceName) {
    stopApplyThread(serviceName);
    BlockingQueue<SnpApplyItem> queue = new LinkedBlockingQueue<>();
    snpApplyQueues.put(serviceName, queue);
    snpApplyLoops.put(
            serviceName, backgroundThreadPool.submit(() -> applyLoop(serviceName, queue)));
  }

  private void stopApplyThread(String serviceName) {
    Future<?> loop = snpApplyLoops.remove(serviceName);
    if (loop != null) loop.cancel(true);
    snpApplyQueues.remove(serviceName);
  }

  private void applyLoop(String serviceName, BlockingQueue<SnpApplyItem> queue) {
    try {
      while (true) {
        SnpApplyItem item = queue.take(); // sleeps until a committed diff arrives
        try {
          // 1. Put the diff file into the stateDiff directory.
          if (!item.isLargeDiff()) {
            if (!app.saveStatediff(serviceName, item.diff(), item.filename())) {
              throw new IllegalStateException("failed to save " + item.filename());
            }
          } else {
            String prpPath = app.getPrpDiffFilePath(serviceName, item.filename());
            if (!new File(prpPath).exists()) {
              fetchDiff(serviceName, item.primaryID(), item.filename(), prpPath);
            }
            if (!app.linkPrpDiffToCmtDiff(serviceName, item.filename())) {
              throw new IllegalStateException("failed to link " + item.filename());
            }
          }

          // 2. Apply it to snp/ under the lock, then publish the new count.
          ReentrantLock lock = snpDiffApplyLocks.get(serviceName);
          lock.lock();
          try {
            if (!app.applySnpDiff(serviceName, item.filename())) {
              throw new IllegalStateException("failed to apply " + item.filename());
            }
            snpStateDiffCount.put(serviceName, item.count());
          } finally {
            lock.unlock();
          }

          // 3. The diff is in snp/ now, so the file is no longer needed.
          try {
            app.deleteStateDiff(serviceName, item.filename());
          } catch (Throwable t) {
            logger.log(
                    Level.WARNING, myNodeID + ":PBM could not delete " + item.filename(), t);
          }
        } catch (Throwable t) {
          if (Thread.currentThread().isInterrupted()
                  || t instanceof InterruptedException
                  || t.getCause() instanceof InterruptedException) {
            throw new InterruptedException(); // Shell wraps the interrupt and clears the flag
          }
          // A hole in snp/ means later diffs cannot be applied on top of it. Fail the process.
          logger.log(
                  Level.SEVERE,
                  myNodeID + ":PBM snp apply failed for " + serviceName + ", exiting",
                  t);
          System.exit(1);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Gets a committed large diff from another replica, the proposer first. Retries while any replica
   * is unreachable. Throws when every other replica answers that it does not have the file.
   */
  private void fetchDiff(String serviceName, String primaryID, String filename, String destPath)
          throws InterruptedException {
    // A push from the primary may still finish while this is retrying
    while (!new File(destPath).exists()) {
      List<NodeIDType> sources = new ArrayList<>();
      for (NodeIDType node : replicaGroups.getOrDefault(serviceName, Set.of())) {
        if (node.equals(myNodeID)) continue;
        if (node.toString().equals(primaryID)) sources.add(0, node);
        else sources.add(node);
      }

      boolean unreachable = false;
      for (NodeIDType source : sources) {
        FetchResult result = fetchFrom(serviceName, source, filename, destPath);
        if (result == FetchResult.FETCHED) return;
        if (result == FetchResult.UNREACHABLE) unreachable = true;
      }

      if (!unreachable && !new File(destPath).exists()) {
        throw new IllegalStateException("no replica has " + filename);
      }
      logger.log(Level.WARNING, "{0}:PBM retrying the fetch of {1}", new Object[] {myNodeID, filename});
      Thread.sleep(FETCH_RETRY_MS);
    }
  }

  private FetchResult fetchFrom(
          String serviceName, NodeIDType source, String filename, String destPath) {
    @SuppressWarnings("unchecked")
    NodeConfig<NodeIDType> nodeConfig = (NodeConfig<NodeIDType>) unstringer;
    String ip = nodeConfig.getNodeAddress(source).getHostAddress();
    String srcPath =
            app.getPrpDiffFilePath(source.toString().toLowerCase(), serviceName, filename);
    boolean local = isLocal(ip);
    String ssh = sshCommand();

    if (local) {
      if (!new File(srcPath).exists()) return FetchResult.MISSING;
    } else {
      List<String> check = new ArrayList<>(List.of(ssh.split(" ")));
      check.addAll(List.of(ip, "test", "-f", srcPath));
      int code = Shell.runCommand(check);
      if (code == 1) return FetchResult.MISSING;
      if (code != 0) return FetchResult.UNREACHABLE;
    }

    List<String> copy = new ArrayList<>(List.of("rsync", "--fsync", "--mkpath"));
    if (local) {
      copy.addAll(List.of(srcPath, destPath));
    } else {
      copy.addAll(List.of("-e", ssh, ip + ":" + srcPath, destPath));
    }
    String destDir = destPath.substring(0, destPath.lastIndexOf('/') + 1);

    fetching.add(serviceName);
    try {
      if (Shell.runCommand(copy) != 0 || Shell.runCommand(List.of("sync", destDir)) != 0) {
        return FetchResult.UNREACHABLE;
      }
      logger.log(
              Level.WARNING,
              "{0}:PBM fetched {1} from {2}",
              new Object[] {myNodeID, filename, source});
      return FetchResult.FETCHED;
    } finally {
      fetching.remove(serviceName);
    }
  }

  private static final long BACKUP_REFRESH_INTERVAL_MS = 30_000;

  /** Starts the refreshed backup container off the dispatcher thread. */
  private void handleRefreshBackupStartEvent(String serviceName, RefreshBackupStartEvent event) {
    refreshBackupExecutors
            .computeIfAbsent(serviceName, k -> Executors.newSingleThreadExecutor())
            .submit(
                    () -> {
                      try {
                        String startPrefix =
                                (event.liveDir == LiveDirType.BACKUP1)
                                        ? ServiceProperty.NON_DETERMINISTIC_START_BACKUP1_PREFIX
                                        : ServiceProperty.NON_DETERMINISTIC_START_BACKUP2_PREFIX;

                        if (!this.app.restore(serviceName, startPrefix)) {
                          throw new IllegalStateException("restore failed for " + event.liveDir);
                        }
                        if (!this.app.waitUntilReady(serviceName, event.liveDir)) {
                          throw new IllegalStateException("backup not ready for " + event.liveDir);
                        }
                        eventQueues
                                .get(serviceName)
                                .add(new RefreshBackupCompleteEvent(event.stateDiffCount, event.liveDir));
                      } catch (Throwable t) {
                        logger.log(
                                Level.SEVERE,
                                myNodeID + ":backup refresh failed for " + serviceName + " " + event.liveDir,
                                t);
                        BlockingQueue<Object> queue = eventQueues.get(serviceName);
                        if (queue != null) {
                          queue.add(new RefreshBackupFailedEvent(event.liveDir));
                        }
                      }
                    });
  }

  private void handleRefreshBackupCompleteEvent(
          String serviceName, RefreshBackupCompleteEvent event) {
    Role role = currentRole.get(serviceName);
    if (role != Role.BACKUP) {
      // The role changed while the refresh was starting. Remove the container it just started.
      this.app.stopBackupContainer(serviceName, event.liveDir);
      if (role == Role.PRIMARY_CANDIDATE) {
        scheduleRefresh(serviceName, event.liveDir); // may stay a backup, so keep the timer alive
      }
      return;
    }

    LiveDirType prevLiveDir = currentLiveDirType.get(serviceName);
    LiveDirType currLiveDir = event.liveDir;
    LiveDirType nextLiveDir =
            (currLiveDir == LiveDirType.BACKUP1) ? LiveDirType.BACKUP2 : LiveDirType.BACKUP1;

    // Update currentLiveDirType before liveStateDiffCount is trusted by readers
    currentLiveDirType.put(serviceName, currLiveDir);
    liveStateDiffCount.put(serviceName, event.stateDiffCount);
    logSwitchover(serviceName, currLiveDir, event.stateDiffCount);
    if (prevLiveDir != null) {
      this.app.stopBackupContainer(serviceName, prevLiveDir);
    }

    scheduleRefresh(serviceName, nextLiveDir);
  }

  /** Appends one line per backup switch to switchovers.log. A failed write is only a warning. */
  private void logSwitchover(String serviceName, LiveDirType liveDir, int snpStateDiffCount) {
    String switchoverLog = app.getServiceBaseDir(serviceName) + "switchovers.log";
    String logLine =
            System.currentTimeMillis()
                    + " "
                    + myNodeID.toString()
                    + " "
                    + liveDir.name().toLowerCase()
                    + " "
                    + snpStateDiffCount
                    + "\n";
    try {
      Files.writeString(
              java.nio.file.Path.of(switchoverLog),
              logLine,
              java.nio.file.StandardOpenOption.CREATE,
              java.nio.file.StandardOpenOption.APPEND);
    } catch (IOException e) {
      logger.log(
              Level.WARNING,
              "{0}:PBM failed to write switchover log for {1}: {2}",
              new Object[] {myNodeID, serviceName, e.getMessage()});
    }
  }

  private void handleRefreshBackupFailedEvent(String serviceName, RefreshBackupFailedEvent event) {
    // Remove whatever the failed start left behind. This is not the live container.
    try {
      this.app.stopBackupContainer(serviceName, event.liveDir);
    } catch (Throwable t) {
      logger.log(Level.WARNING, myNodeID + ":could not stop failed backup " + event.liveDir, t);
    }

    Role role = currentRole.get(serviceName);
    if (role == Role.BACKUP || role == Role.PRIMARY_CANDIDATE) {
      scheduleRefresh(serviceName, event.liveDir); // retry on the normal timer
    }
  }

  /** Must be called from the dispatcher thread. A new timer replaces the previous one. */
  private void scheduleRefresh(String serviceName, LiveDirType liveDir) {
    ScheduledFuture<?> next =
            scheduler.schedule(
                    () -> {
                      BlockingQueue<Object> queue = eventQueues.get(serviceName);
                      if (queue != null) {
                        queue.add(new RefreshBackupStartEvent(liveDir));
                      }
                    },
                    BACKUP_REFRESH_INTERVAL_MS,
                    TimeUnit.MILLISECONDS);

    ScheduledFuture<?> old = refreshTimers.put(serviceName, next);
    if (old != null) {
      old.cancel(false);
    }
  }

  private static final long CAPTURE_POLL_TIMEOUT_MS = 100;
  private static final int MAX_INLINE_DIFF_BYTES = 500 * 1024;

  /** One callback that answers every client in the group. The bootstrap entry has no callback. */
  private ExecutedCallback release(Collection<PendingWrite> writes) {
    return (ignored, handled) ->
            writes.forEach(
                    w -> {
                      if (w.callback() == null) return;
                      try {
                        w.callback().executed(w.request(), handled);
                      } catch (Throwable t) {
                        logger.log(Level.WARNING, myNodeID + ":PBM callback failed for one client", t);
                      }
                    });
  }

  /**
   * Like release(), but a replicated request in a SEQUENTIAL service also gets the cookie that
   * names the diff it is in. A failure to stamp never blocks the client's answer.
   */
  private ExecutedCallback releaseWithMark(
          Collection<PendingWrite> writes, String serviceName, int placement, int count) {
    ExecutedCallback plain = release(writes);
    return (ignored, handled) -> {
      if (handled) {
        // Lowered before the clients are answered, so their next read sees it
        for (PendingWrite w : writes) {
          if (w.uncommitted() != null) w.uncommitted().decrementAndGet();
        }
        try {
          if (isSequential(serviceName)) {
            String value = placement + "." + count;
            for (PendingWrite w : writes) {
              stampStateDiffCookie(w.request(), stateDiffCookieName(serviceName), value);
            }
          }
        } catch (Throwable t) {
          logger.log(Level.WARNING, myNodeID + ":PBM could not stamp cookie for " + serviceName, t);
        }
      }
      plain.executed(ignored, handled);
    };
  }

  /** Stamps every request inside the request. The bootstrap entry has no request and is skipped. */
  private void stampStateDiffCookie(Request request, String name, String value) {
    if (request instanceof XdnHttpRequest xdnHttpRequest) {
      if (xdnHttpRequest.getHttpResponse() == null) {
        logger.log(
                Level.WARNING,
                "{0}:PBM request has no response to stamp for {1}",
                new Object[] {myNodeID, xdnHttpRequest.getServiceName()});
        return;
      }
      xdnHttpRequest.setResponseCookie(name, value);
    } else if (request instanceof XdnHttpRequestBatch batch) {
      for (XdnHttpRequest inner : batch.getRequestList()) {
        stampStateDiffCookie(inner, name, value);
      }
    }
  }

  /**
   * Wraps the callback of a read served by a backup container. Under SEQUENTIAL the response gets
   * the cookie that names the state this backup serves. The placement and the count are read after
   * the container answered, so the cookie is not older than what the client saw. A count below 0
   * means no diff has reached snp/ yet, so no cookie is set.
   */
  private ExecutedCallback stampLiveCountOnRead(String serviceName, ExecutedCallback callback) {
    if (!isSequential(serviceName)) return callback;
    return (executed, handled) -> {
      if (handled) {
        try {
          // Placement first, then count, the same order as readNeedsPrimary
          Integer placement = currPlacement.get(serviceName);
          Integer liveCount = liveStateDiffCount.get(serviceName);
          if (placement != null && placement >= 0 && liveCount != null && liveCount >= 0) {
            stampStateDiffCookie(
                    executed, stateDiffCookieName(serviceName), placement + "." + liveCount);
          }
        } catch (Throwable t) {
          logger.log(Level.WARNING, myNodeID + ":PBM could not stamp read for " + serviceName, t);
        }
      }
      callback.executed(executed, handled);
    };
  }

  private void startCaptureLoop(String serviceName, int placement, int pEpoch) {
    stopCaptureLoop(serviceName);
    BlockingQueue<PendingWrite> queue =
            doneQueues.computeIfAbsent(serviceName, k -> new LinkedBlockingQueue<>());
    // Bootstrap entry. Forces the first diff to be proposed even when it is empty.
    // Starts at 1 for the bootstrap diff, so no read is answered early before it commits
    AtomicInteger uncommitted = new AtomicInteger(1);
    uncommittedWrites.put(serviceName, uncommitted);
    // Bootstrap entry. Forces the first diff to be proposed even when it is empty.
    queue.add(new PendingWrite(null, null, placement, pEpoch, uncommitted));
    captureLoops.put(
            serviceName,
            backgroundThreadPool.submit(() -> captureLoop(serviceName, placement, pEpoch, queue)));
  }

  private void stopCaptureLoop(String serviceName) {
    Future<?> loop = captureLoops.remove(serviceName);
    if (loop != null) loop.cancel(true);
    BlockingQueue<PendingWrite> queue = doneQueues.get(serviceName);
    if (queue != null) {
      List<PendingWrite> left = new ArrayList<>();
      queue.drainTo(left);
      release(left).executed(null, false); // no longer primary, these writes are not replicated
    }
    // Diffs already handed to Paxos may never be decided, so answer their clients too
    releaseInFlightDiffs(serviceName, null);
  }

  /**
   * Answers in-flight diffs as not handled. A null owner answers every in-flight diff of the
   * service, otherwise only the ones proposed by that capture loop thread.
   */
  private void releaseInFlightDiffs(String serviceName, Thread owner) {
    Set<InFlightDiff> inFlight = inFlightDiffs.get(serviceName);
    if (inFlight == null) return;
    int released = 0;
    for (InFlightDiff diff : inFlight) {
      if (owner != null && diff.owner != owner) continue;
      if (!inFlight.remove(diff)) continue;
      released++;
      try {
        diff.answer(null, false);
      } catch (Throwable t) {
        logger.log(Level.WARNING, myNodeID + ":PBM callback failed for one in-flight diff", t);
      }
    }
    if (released > 0) {
      logger.log(
              Level.WARNING,
              "{0}:PBM released {1} in-flight diff(s) as not handled for {2}",
              new Object[] {myNodeID, released, serviceName});
    }
  }

  private void captureLoop(
          String serviceName, int placement, int pEpoch, BlockingQueue<PendingWrite> queue) {
    Deque<PendingWrite> pending = new ArrayDeque<>();
    int count = cmtStateDiffCount.get(serviceName) + 1;
    try {
      while (!Thread.currentThread().isInterrupted()) {
        // Sleeps here until a write completes or 100 ms pass.
        if (pending.isEmpty()) {
          PendingWrite first = queue.poll(CAPTURE_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
          if (first != null) pending.add(first);
        }
        queue.drainTo(pending);

        // One batch holds the writes of one (placement, pEpoch). The rest wait for the next round.
        List<PendingWrite> batch = new ArrayList<>();
        while (!pending.isEmpty()
                && (batch.isEmpty() || batch.get(0).sameEpochAs(pending.peek()))) {
          batch.add(pending.poll());
        }
        int bPlacement = batch.isEmpty() ? placement : batch.get(0).placement();
        int bPEpoch = batch.isEmpty() ? pEpoch : batch.get(0).pEpoch();

        try {
          // An empty batch is the idle capture. It proposes only when the diff is not empty.
          if (captureAndProposeStateDiff(
                  serviceName,
                  bPlacement,
                  bPEpoch,
                  count,
                  releaseWithMark(batch, serviceName, bPlacement, count),
                  batch.isEmpty())) {
            count++;
          }
        } catch (Throwable t) {
          // The capture may have drained the diff already, so burn the count. Backups see the gap.
          eventQueues
                  .get(serviceName)
                  .add(new DiffCommittedEvent(bPlacement, bPEpoch, count++, false, release(batch)));
          if (t instanceof InterruptedException || t.getCause() instanceof InterruptedException) {
            throw new InterruptedException(); // Shell wraps the interrupt and clears the flag
          }
          logger.log(Level.SEVERE, myNodeID + ":PBM capture failed for " + serviceName, t);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      release(pending).executed(null, false);
      // A diff proposed just as the loop was stopped may have missed the stop's own release
      releaseInFlightDiffs(serviceName, Thread.currentThread());
    }
  }

  /** Blocking. Returns false when skipIfEmpty is set and there was nothing to propose. */
  private boolean captureAndProposeStateDiff(
          String serviceName,
          int placement,
          int pEpoch,
          int stateDiffCount,
          ExecutedCallback callback,
          boolean skipIfEmpty)
          throws Exception {
    byte[] diff = this.app.captureStatediff(serviceName);
    byte[] finalDiff = (diff == null) ? new byte[0] : diff;
    if (skipIfEmpty && finalDiff.length == 0) return false;

    ApplyStateDiffPacket packet;
    if (finalDiff.length <= MAX_INLINE_DIFF_BYTES) {
      packet =
              new ApplyStateDiffPacket(
                      serviceName, placement, pEpoch, myNodeID.toString(), stateDiffCount, finalDiff);
    } else {
      String filename = "p" + pEpoch + ":" + myNodeID + ":" + stateDiffCount + ".diff";
      if (!app.writeToPrpDiff(serviceName, filename, finalDiff)) {
        throw new IllegalStateException("failed to write large diff " + filename);
      }

      String localPath = app.getPrpDiffFilePath(serviceName, filename);
      if (!rsyncToBackups(serviceName, localPath, filename)) {
        throw new IllegalStateException("no majority holds " + filename);
      }

      packet =
              new ApplyStateDiffPacket(
                      serviceName, placement, pEpoch, myNodeID.toString(), stateDiffCount);
    }

    // Track the diff until its clients are answered, so a stop can answer it if Paxos never does
    Set<InFlightDiff> inFlightSet =
            inFlightDiffs.computeIfAbsent(serviceName, k -> ConcurrentHashMap.newKeySet());
    InFlightDiff inFlight = new InFlightDiff(Thread.currentThread(), callback);
    ExecutedCallback once =
            (executedRequest, handled) -> {
              inFlightSet.remove(inFlight);
              inFlight.answer(executedRequest, handled);
            };
    inFlightSet.add(inFlight);

    String proposedTo;
    try {
      proposedTo =
              paxosManager.propose(
                      serviceName,
                      packet,
                      (executedRequest, handled) ->
                              eventQueues
                                      .get(serviceName)
                                      .add(
                                              new DiffCommittedEvent(
                                                      placement, pEpoch, stateDiffCount, handled, once)));
    } catch (RuntimeException | Error e) {
      // The caller's catch block answers the clients, so do not leave them in the set
      inFlightSet.remove(inFlight);
      throw e;
    }

    if (proposedTo == null) {
      // No local paxos instance, so the callback was never registered. Answer through the
      // dispatcher, the same way as the capture error path.
      logger.log(
              Level.WARNING,
              "{0}:PBM propose returned null for {1} count={2}, answering its writes as not handled",
              new Object[] {myNodeID, serviceName, stateDiffCount});
      eventQueues
              .get(serviceName)
              .add(new DiffCommittedEvent(placement, pEpoch, stateDiffCount, false, once));
    }
    return true;
  }

  private void handleDiffCommittedEvent(String serviceName, DiffCommittedEvent event) {
    // Paxos may have committed the diff while handleApplyStateDiffPacket dropped it
    // (stale epoch or a gap). Only a diff that was kept counts as replicated.
    boolean applied =
            event.placement() == currPlacement.get(serviceName)
                    && event.pEpoch() == currPrimaryEpoch.get(serviceName)
                    && event.count() <= cmtStateDiffCount.get(serviceName);
    boolean handled = event.handled() && applied;
    if (event.handled() && !applied) {
      logger.log(
              Level.WARNING,
              "{0}:PBM committed diff was not applied for {1} placement={2} pEpoch={3} count={4},"
                      + " answering its writes as not handled",
              new Object[] {
                      myNodeID, serviceName, event.placement(), event.pEpoch(), event.count()
              });
    }
    if (event.callback() != null) {
      event.callback().executed(null, handled);
    }
  }

  private static final long SNP_CATCH_UP_TIMEOUT_MS = 60_000;

  private boolean handleStartEpochPacket(String serviceName, StartEpochPacket p) {
    if (currentRole.get(serviceName) == Role.STOPPED)
      return true;

    boolean isNewService =
            (currPlacement.get(serviceName) == -1)
                    || (currPrimaryEpoch.get(serviceName) == -1)
                    || (currPrimaryID.get(serviceName) == null);
    boolean isNewPlacement = currPlacement.get(serviceName) < p.getNextPlacement();
    NodeIDType nextPrimaryID = unstringer.valueOf(p.getNextPrimaryID());
    boolean isOldPrimary = myNodeID.equals(currPrimaryID.get(serviceName));
    boolean isNewPrimary = myNodeID.equals(nextPrimaryID);

    if (isNewService || isNewPlacement) {
      // New service or new placement epoch
      // Reset the live count before the placement, so a reader never pairs the new placement
      // with the old count.
      liveStateDiffCount.put(serviceName, -1);
      currPlacement.put(serviceName, p.getNextPlacement());
      currPrimaryID.put(serviceName, nextPrimaryID);
      currPrimaryEpoch.put(serviceName, p.getNextPrimaryEpoch());
      cmtStateDiffCount.put(serviceName, -1);
      snpStateDiffCount.put(serviceName, -1);
      snpDiffApplyLocks.put(serviceName, new ReentrantLock());
      startApplyThread(serviceName); // a fresh queue and thread for this placement
    } else {
      // Same placement. Only a higher primary epoch changes anything.
      if (p.getNextPlacement() < currPlacement.get(serviceName)) {
        return true;
      }

      // Lower is stale, equal is a duplicate or a lost race, and the first one committed wins
      if (p.getNextPrimaryEpoch() <= currPrimaryEpoch.get(serviceName)) {
        return true;
      }

      currPrimaryID.put(serviceName, nextPrimaryID);
      currPrimaryEpoch.put(serviceName, p.getNextPrimaryEpoch());

      if (!isOldPrimary && !isNewPrimary) {
        // backup -> backup
        // A lost StartEpoch race leaves the role at PRIMARY_CANDIDATE, so reset it.
        currentRole.put(serviceName, Role.BACKUP);
        return true;
      }

      if (isOldPrimary) {
        // primary -> backup or primary -> primary
        // The live state may hold writes that were never replicated,
        // so tear it down and restart from snp/.
        // Clients get a 503 while the role is PRIMARY_CANDIDATE.
        currentRole.put(serviceName, Role.PRIMARY_CANDIDATE);
        stopCaptureLoop(serviceName);
        stopOldContainer(serviceName, Role.PRIMARY);
      } else {
        // backup -> primary
        stopOldContainer(serviceName, Role.BACKUP);
      }

      // restore() seeds the primary from snp/, so snp/ must have every committed diff first
      if (isNewPrimary) {
        waitForSnpCatchUp(serviceName);
      }
    }

    if (isNewPrimary) {
      currentRole.put(serviceName, Role.PRIMARY_CANDIDATE);
      if (!this.app.restore(serviceName, ServiceProperty.NON_DETERMINISTIC_START_PRIMARY_PREFIX)) {
        throw new IllegalStateException("primary restore failed for " + serviceName);
      }
      if (!this.app.waitUntilReady(serviceName)) {
        throw new IllegalStateException("primary not ready for " + serviceName);
      }

      // Start background thread to captureStateDiff
      startCaptureLoop(serviceName, p.getNextPlacement(), p.getNextPrimaryEpoch());
      currentRole.put(serviceName, Role.PRIMARY); // only now do clients reach the container
    } else {
      currentRole.put(serviceName, Role.BACKUP);
      currentLiveDirType.remove(serviceName); // no live container yet, reads get a 503 until one is ready

      if (isLinearizable(serviceName)) {
        return true; // linearizable backups never serve reads, so they need no container
      }

      // Start backup container
      ReentrantLock lock = snpDiffApplyLocks.get(serviceName);
      lock.lock();
      try {
        this.app.initializeLiveDirectory(serviceName, LiveDirType.BACKUP1);
        liveStateDiffCount.put(serviceName, snpStateDiffCount.get(serviceName)); // read together with the copy
      } finally {
        lock.unlock();
      }

      boolean started =
              this.app.restore(serviceName, ServiceProperty.NON_DETERMINISTIC_START_BACKUP1_PREFIX)
                      && this.app.waitUntilReady(serviceName, LiveDirType.BACKUP1);
      if (!started) {
        logger.log(
                Level.SEVERE,
                "{0}:PBM first backup container failed for {1}, retrying on the refresh timer",
                new Object[] {myNodeID, serviceName});
        this.app.stopBackupContainer(serviceName, LiveDirType.BACKUP1);
        liveStateDiffCount.put(serviceName, -1);
        scheduleRefresh(serviceName, LiveDirType.BACKUP1);
        return true;
      }
      currentLiveDirType.put(serviceName, LiveDirType.BACKUP1);

      // Schedule container refresh
      scheduleRefresh(serviceName, LiveDirType.BACKUP2);
    }
    return true;
  }

  private void waitForSnpCatchUp(String serviceName) {
    // Time spent transferring a missing diff does not count against the timeout
    long left = SNP_CATCH_UP_TIMEOUT_MS;
    long last = System.currentTimeMillis();
    while (snpStateDiffCount.get(serviceName) < cmtStateDiffCount.get(serviceName)) {
      long now = System.currentTimeMillis();
      if (!fetching.contains(serviceName)) left -= now - last;
      last = now;
      if (left < 0) {
        throw new IllegalStateException(
                "snp/ did not catch up to the committed diffs for " + serviceName);
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }

  private void stopOldContainer(String serviceName, Role role) {
    if (role == Role.PRIMARY) {
      if (!app.stopPrimaryContainer(serviceName)) {
        throw new IllegalStateException("failed to stop the primary for " + serviceName);
      }
    } else if (role == Role.BACKUP) {
      boolean b1 = app.stopBackupContainer(serviceName, LiveDirType.BACKUP1);
      boolean b2 = app.stopBackupContainer(serviceName, LiveDirType.BACKUP2);
      if (!b1 || !b2) {
        throw new IllegalStateException("failed to stop the backup for " + serviceName);
      }
    } else {
      throw new RuntimeException("Role: " + role + " is not implemented");
    }
  }

  // TODO: thread pool for coordinator polling / backup polling background
  //  threads. Using a simple cached pool here as a placeholder.
  private final ExecutorService backgroundThreadPool = Executors.newCachedThreadPool();

  public BlueGreenPrimaryBackupManager(
      NodeIDType myNodeID,
      Stringifiable<NodeIDType> unstringer,
      XdnApp app,
      PaxosManager<NodeIDType> paxosManager,
      Messenger<NodeIDType, JSONObject> messenger) {
    this.myNodeID = myNodeID;
    this.unstringer = unstringer;
    this.app = app;
    this.paxosManager = paxosManager;
    this.messenger = messenger;
  }

  // =========================================================================
  // createReplicaGroup(). Starts the dispatcher thread, then waits for its answer.
  // =========================================================================

  public boolean createReplicaGroup(
          String serviceName,
          int placement,
          String initialState,
          Set<NodeIDType> nodes,
          String placementMetadata) {

    // Create the event queue and the dispatcher thread for serviceName, once
    BlockingQueue<Object> queue =
            eventQueues.computeIfAbsent(serviceName, k -> new LinkedBlockingQueue<>());
    dispatcherThreads.computeIfAbsent(
            serviceName,
            k -> {
              Thread t = new Thread(() -> runDispatcherLoop(serviceName, queue));
              t.setDaemon(true);
              t.start();
              return t;
            });

    // Hand the work to the dispatcher thread
    CreateReplicaGroupEvent<NodeIDType> event =
            new CreateReplicaGroupEvent<>(placement, initialState, nodes, placementMetadata);
    queue.add(event);

    try {
      // Blocks THIS caller until the dispatcher has processed the event
      return event.result.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (ExecutionException e) {
      return false;
    }
  }

  // =========================================================================
  // Coordinator status poller
  // =========================================================================

  private static final long COORDINATOR_POLL_INTERVAL_MS = 1000;

  private void startPollingForCoordinatorStatus(String serviceName) {
    coordinatorStatusPollers.computeIfAbsent(
            serviceName,
            name ->
                    scheduler.scheduleWithFixedDelay(
                            () -> {
                              try {
                                NodeIDType coordinator = paxosManager.getPaxosCoordinator(name);
                                Integer placement = paxosManager.getVersion(name);
                                BlockingQueue<Object> queue = eventQueues.get(name);
                                if (queue != null) {
                                  queue.add(new CoordinatorStatusPolledEvent<>(coordinator, placement));
                                }
                              } catch (Throwable t) {
                                // Do not rethrow. An uncaught throw cancels all future runs.
                                logger.log(Level.WARNING, "poll failed for " + name, t);
                              }
                            },
                            0,
                            COORDINATOR_POLL_INTERVAL_MS,
                            TimeUnit.MILLISECONDS));
  }

  private void stopPollingForCoordinatorStatus(String serviceName) {
    ScheduledFuture<?> poller = coordinatorStatusPollers.remove(serviceName);
    if (poller != null) {
      poller.cancel(true);
    }
  }

  // =========================================================================
  // Upon receiving request({clientHeader})
  // =========================================================================

  public boolean handleClientRequest(
          String serviceName,
          Request request,
          boolean isWriteRequest,
          ExecutedCallback callback) {

    Role role = currentRole.get(serviceName);
    if (role == null) {
      replyWithStatus(
              request,
              callback,
              HttpResponseStatus.NOT_FOUND,
              "Service not found: " + serviceName);
      return true;
    }

    if (role == Role.PRIMARY_CANDIDATE) {
      replyWithStatus(
              request,
              callback,
              HttpResponseStatus.SERVICE_UNAVAILABLE,
              "Service unavailable: primary election in progress");
      return true;
    }

    if (role == Role.STOPPED) {
      replyWithStatus(
              request,
              callback,
              HttpResponseStatus.SERVICE_UNAVAILABLE,
              "Service unavailable: service is stopped");
      return true;
    }

    if (role == Role.PRIMARY) {
      // Raised before the write executes, so a read that sees the write also sees the raise
      AtomicInteger uncommitted = isWriteRequest ? uncommittedWrites.get(serviceName) : null;
      if (uncommitted != null) uncommitted.incrementAndGet();
      app.execute(request);

      // Only writes need a diff. Linearizable reads also wait for one, for ordering. Sequential
      // reads wait only when they cannot be answered now, so their cookie names a committed diff.
      if (!isWriteRequest && !isLinearizable(serviceName) && !isSequential(serviceName)) {
        callback.executed(request, true);
        return true;
      }

      if (!isWriteRequest
              && isSequential(serviceName)
              && answerReadNow(serviceName, request, callback)) {
        return true;
      }

      BlockingQueue<PendingWrite> queue = doneQueues.get(serviceName);
      Integer placement = currPlacement.get(serviceName);
      Integer pEpoch = currPrimaryEpoch.get(serviceName);
      if (queue == null || placement == null || pEpoch == null) {
        replyWithStatus(
                request,
                callback,
                HttpResponseStatus.SERVICE_UNAVAILABLE,
                "Service unavailable: primary not ready");
        return true;
      }

      PendingWrite write = new PendingWrite(request, callback, placement, pEpoch, uncommitted);
      queue.add(write);

      // The role may have changed after the check above. If the capture loop was already
      // stopped, nobody will answer this write, so answer it here.
      if (currentRole.get(serviceName) != Role.PRIMARY && queue.remove(write)) {
        callback.executed(request, false);
      }
      return true;
    }

    if (role == Role.BACKUP) {
      // Writes always go to the primary. Under linearizable, reads go there too.
      if (isWriteRequest || isLinearizable(serviceName)) {
        return forwardRequestToPrimary(serviceName, request, callback, isWriteRequest);
      }

      // SEQUENTIAL. A client that wrote must not read older state than its own write.
      // The count is read here, before the container type below, because the writer sets the
      // type first.
      if (isSequential(serviceName) && isCookieAhead(serviceName, request, liveStateDiffCount)) {
        if (currPrimaryID.get(serviceName) == null) {
          replyWithStatus(
                  request,
                  callback,
                  HttpResponseStatus.SERVICE_UNAVAILABLE,
                  "Service unavailable: primary unknown");
          return true;
        }
        return forwardRequestToPrimary(serviceName, request, callback, false);
      }

      // Every other case serves reads from the live backup container
      LiveDirType liveType = currentLiveDirType.get(serviceName);
      if (liveType == null) {
        replyWithStatus(
                request,
                callback,
                HttpResponseStatus.SERVICE_UNAVAILABLE,
                "Service unavailable: backup container not yet ready");
        return true;
      }

      Integer backupPort = app.getActiveBackupPort(serviceName, liveType);
      if (backupPort == null) {
        logger.log(
                Level.SEVERE,
                "{0}:PBM handleClientRequest backup port not found for {1} type={2}",
                new Object[] {myNodeID, serviceName, liveType});
        return forwardRequestToPrimary(serviceName, request, callback, isWriteRequest);
      }

      return app.forwardToBackupContainer(
              serviceName, backupPort, request, stampLiveCountOnRead(serviceName, callback));
    }

    throw new IllegalStateException("Unhandled role " + role + " for service " + serviceName);
  }

  /**
   * Answers a sequential read at the primary without a proposal. Call it after the read executed.
   * Returns false if the read has to wait for a diff.
   */
  private boolean answerReadNow(String serviceName, Request request, ExecutedCallback callback) {
    // Counter first, then count. The count then covers every write the counter has let go.
    AtomicInteger uncommitted = uncommittedWrites.get(serviceName);
    if (uncommitted == null || uncommitted.get() != 0) return false;

    Integer placement = currPlacement.get(serviceName);
    Integer count = cmtStateDiffCount.get(serviceName);
    if (placement == null || count == null || count < 0) return false;

    // A newer cookie means another node has taken over as primary
    if (currentRole.get(serviceName) != Role.PRIMARY
            || isCookieAhead(serviceName, request, cmtStateDiffCount)) {
      return false;
    }

    try {
      stampStateDiffCookie(request, stateDiffCookieName(serviceName), placement + "." + count);
    } catch (Throwable t) {
      logger.log(Level.WARNING, myNodeID + ":PBM could not stamp read for " + serviceName, t);
    }
    callback.executed(request, true);
    return true;
  }

  /** Answers an HTTP request or a batch of them with a plain status and message. */
  private void replyWithStatus(
          Request request, ExecutedCallback callback, HttpResponseStatus status, String message) {
    if (request instanceof XdnHttpRequest xdnHttpRequest) {
      setStatusResponse(xdnHttpRequest, status, message);
      callback.executed(xdnHttpRequest, true);
      return;
    }
    if (request instanceof XdnHttpRequestBatch batch) {
      // Each request in the batch needs its own response object
      for (XdnHttpRequest inner : batch.getRequestList()) {
        setStatusResponse(inner, status, message);
      }
      callback.executed(batch, true);
    }
  }

  private void setStatusResponse(
          XdnHttpRequest request, HttpResponseStatus status, String message) {
    ByteBuf content = Unpooled.copiedBuffer(message.getBytes(StandardCharsets.UTF_8));
    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
    response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());
    request.setHttpResponse(response);
  }

  /** Sets the same status response on one request or on every request of a batch. */
  private void setStatusResponseOn(
          Request request, HttpResponseStatus status, String message) {
    if (request instanceof XdnHttpRequest xdnHttpRequest) {
      setStatusResponse(xdnHttpRequest, status, message);
    } else if (request instanceof XdnHttpRequestBatch batch) {
      for (XdnHttpRequest inner : batch.getRequestList()) {
        setStatusResponse(inner, status, message);
      }
    }
  }

  /**
   * True when a cookie in the request names a newer state than this node's placement and count, or
   * cannot be read. This node then cannot answer the read alone. A batch counts if any request does.
   */
  private boolean isCookieAhead(
          String serviceName, Request request, Map<String, Integer> counts) {
    // Placement first, then count. handleStartEpochPacket resets the count before the placement.
    Integer placement = currPlacement.get(serviceName);
    Integer nodeCount = counts.get(serviceName);
    int curPlacement = (placement == null) ? -1 : placement;
    int curCount = (nodeCount == null) ? -1 : nodeCount;

    List<XdnHttpRequest> requests = new ArrayList<>();
    if (request instanceof XdnHttpRequestBatch batch) {
      requests.addAll(batch.getRequestList());
    } else if (request instanceof XdnHttpRequest single) {
      requests.add(single);
    }

    String cookieName = stateDiffCookieName(serviceName);
    for (XdnHttpRequest r : requests) {
      String raw = r.getCookieValue(cookieName);
      if (raw == null) continue;

      int[] mark = parseStateDiffCookie(raw);
      if (mark == null) {
        logger.log(
                Level.WARNING,
                "{0}:PBM malformed cookie for {1} value={2}, forwarding read to the primary",
                new Object[] {myNodeID, serviceName, raw});
        return true;
      }
      if (mark[0] < curPlacement) continue; // older placement, serve locally
      if (mark[0] > curPlacement || mark[1] > curCount) {
        logger.log(
                Level.INFO,
                "{0}:PBM forwarding read to the primary for {1} cookie={2} livePlacement={3}"
                        + " liveCount={4}",
                new Object[] {myNodeID, serviceName, raw, curPlacement, curCount});
        return true;
      }
    }
    logger.log(
            Level.FINE,
            "{0}:PBM serving read locally for {1} livePlacement={2} liveCount={3}",
            new Object[] {myNodeID, serviceName, curPlacement, curCount});
    return false;
  }

  /**
   * A single request is a write as decided by the service's request matchers. A batch is a
   * write if any request inside it is a write. Anything else is not a write.
   */
  public static boolean isWriteRequest(Request request) {
    if (request instanceof XdnHttpRequest xdnHttpRequest) {
      return xdnHttpRequest.isWrite();
    }
    if (request instanceof XdnHttpRequestBatch batch) {
      for (XdnHttpRequest inner : batch.getRequestList()) {
        if (isWriteRequest(inner)) return true;
      }
    }
    return false;
  }

  // =========================================================================
  // Dispatch entry point -- routes committed packets to the right handler.
  // Called from XdnApp.execute() for Paxos-delivered BlueGreenPrimaryBackupPackets.
  // =========================================================================

  public boolean handleBlueGreenPrimaryBackupPacket(
          PrimaryBackupPacket packet, ExecutedCallback callback) {
    if (packet instanceof StartEpochPacket || packet instanceof ApplyStateDiffPacket) {
      // Committed by Paxos. The service's dispatcher thread handles it, in commit order.
      BlockingQueue<Object> queue = eventQueues.get(packet.getServiceName());
      if (queue == null) {
        // Paxos replays its log before createReplicaGroup() runs, so there may be no queue yet.
        logger.log(
                Level.WARNING,
                "{0}:PBM dropping {1} for {2}, no event queue",
                new Object[] {myNodeID, packet.getClass().getSimpleName(), packet.getServiceName()});
        return true;
      }
      queue.add(packet);
      return true;
    }
    if (packet instanceof ForwardedRequestPacket forwardedRequestPacket) {
      return handleBlueGreenForwardedRequestPacket(forwardedRequestPacket);
    }
    if (packet instanceof ResponsePacket responsePacket) {
      return handleBlueGreenResponsePacket(responsePacket);
    }

    throw new RuntimeException(
        "Unhandled PrimaryBackupPacket type: " + packet.getClass().getSimpleName());
  }

  // =========================================================================
  // Helpers
  // =========================================================================

  private boolean forwardRequestToPrimary(
      String serviceName, Request request, ExecutedCallback callback, boolean isWriteRequest) {
    NodeIDType primaryID = currPrimaryID.get(serviceName);
    if (primaryID == null) {
      logger.log(
          Level.WARNING,
          "{0}:PBM forwardRequestToPrimary unknown primary for {1}",
          new Object[] {myNodeID, serviceName});
      return false;
    }

    byte[] encodedRequest = request.toString().getBytes(StandardCharsets.ISO_8859_1);
    ForwardedRequestPacket forwardPacket =
        new ForwardedRequestPacket(serviceName, myNodeID.toString(), encodedRequest);

    long forwardStartNanos = System.nanoTime();
    forwardedRequests.put(
        forwardPacket.getRequestID(),
        new RequestAndCallback(request, callback, forwardStartNanos, isWriteRequest));

    logger.log(
        Level.INFO,
        "{0}:PBM forwardRequestToPrimary forwarding to {1} for {2}",
        new Object[] {myNodeID, primaryID, serviceName});

    try {
      messenger.send(new GenericMessagingTask<>(primaryID, forwardPacket));
    } catch (IOException | JSONException e) {
      forwardedRequests.remove(forwardPacket.getRequestID());
      throw new RuntimeException(e);
    }
    return true;
  }

  private boolean handleBlueGreenForwardedRequestPacket(ForwardedRequestPacket packet) {
    String serviceName = packet.getServiceName();

    logger.log(
        Level.INFO,
        "{0}:PBM handleBlueGreenForwardedRequestPacket from {1} for {2}",
        new Object[] {myNodeID, packet.getEntryNodeId(), serviceName});

    String encodedRequestStr =
        new String(packet.getEncodedForwardedRequest(), StandardCharsets.ISO_8859_1);

    Request request;
    try {
      request = app.getRequest(encodedRequestStr);
    } catch (RequestParseException e) {
      throw new RuntimeException(e);
    }

    if (request == null) {
      logger.log(
          Level.WARNING,
          "{0}:PBM handleBlueGreenForwardedRequestPacket failed to parse request for {1}",
          new Object[] {myNodeID, serviceName});
      return false;
    }

    long localReqId =
        (request instanceof XdnHttpRequest xdnHttpRequest) ? xdnHttpRequest.getRequestID() : -1L;
    logger.log(
        Level.WARNING,
        "FORWARD_MAP forwardId={0} localReqId={1} service={2}",
        new Object[] {packet.getRequestID(), localReqId, serviceName});

    NodeIDType entryNodeID = unstringer.valueOf(packet.getEntryNodeId());
    long originalRequestId = packet.getRequestID();

    boolean isWriteRequest = isWriteRequest(request);

    return handleClientRequest(
        serviceName,
        request,
        isWriteRequest,
            (executedRequest, handled) -> {
              if (!handled) {
                // The write was not replicated. Do not let the entry node answer it as a success.
                setStatusResponseOn(
                        executedRequest,
                        HttpResponseStatus.SERVICE_UNAVAILABLE,
                        "Service unavailable: write was not replicated");
              }
              byte[] encodedResponse = executedRequest.toString().getBytes(StandardCharsets.ISO_8859_1);

          if (executedRequest instanceof XdnHttpRequest xhr) {
            encodedResponse = xhr.toBytes(true);
          } else if (executedRequest instanceof XdnHttpRequestBatch batch) {
            encodedResponse = batch.toBytes(true);
          }

          ResponsePacket responsePacket =
              new ResponsePacket(serviceName, originalRequestId, encodedResponse);

          try {
            messenger.send(new GenericMessagingTask<>(entryNodeID, responsePacket));
          } catch (IOException | JSONException e) {
            throw new RuntimeException(e);
          }
        });
  }

  private boolean handleBlueGreenResponsePacket(ResponsePacket packet) {
    logger.log(
        Level.INFO,
        "{0}:PBM handleBlueGreenResponsePacket for {1} requestId={2}",
        new Object[] {myNodeID, packet.getServiceName(), packet.getRequestID()});

    RequestAndCallback rc = forwardedRequests.remove(packet.getRequestID());
    if (rc == null) {
      logger.log(
          Level.WARNING,
          "{0}:PBM handleBlueGreenResponsePacket unknown requestId={1} for {2}",
          new Object[] {myNodeID, packet.getRequestID(), packet.getServiceName()});
      return false;
    }

    double forwardRoundTripMs = (System.nanoTime() - rc.forwardStartNanos()) / 1_000_000.0;
    logger.log(
        Level.WARNING,
        "LATENCY_FORWARD forwardId={0} service={1} isWrite={2} forwardRoundTripMs={3}",
        new Object[] {
          packet.getRequestID(), packet.getServiceName(), rc.isWriteRequest(), forwardRoundTripMs
        });

    String encodedResponseStr =
        new String(packet.getEncodedResponse(), StandardCharsets.ISO_8859_1);

    Request response;
    try {
      response = app.getRequest(encodedResponseStr);
      if (response instanceof XdnHttpRequestBatch) {
        // getRequest() may return the cached batch without the primary's responses
        response = XdnHttpRequestBatch.createFromBytes(packet.getEncodedResponse());
      } else if (response instanceof XdnHttpRequest) {
        response = XdnHttpRequest.createFromString(encodedResponseStr);
      }
    } catch (RequestParseException e) {
      throw new RuntimeException(e);
    }

    if (response == null) {
      logger.log(
          Level.WARNING,
          "{0}:PBM handleBlueGreenResponsePacket failed to parse response for {1}",
          new Object[] {myNodeID, packet.getServiceName()});
      return false;
    }

    rc.callback().executed(response, true);
    return true;
  }

  private static final String SSH_OPTS =
          "-o StrictHostKeyChecking=no -o BatchMode=yes -o ConnectTimeout=5"
                  + " -o ServerAliveInterval=5 -o ServerAliveCountMax=3";

  /**
   * Copies a large diff to the backups. Returns true once floor(n/2) of them hold it on disk, which
   * together with the primary's own copy is a majority. The other copies keep running.
   */
  private boolean rsyncToBackups(String serviceName, String localPath, String filename)
          throws InterruptedException {
    Set<NodeIDType> nodes = replicaGroups.get(serviceName);
    if (nodes == null) return false;

    // Cast unstringer to NodeConfig to get IP addresses
    @SuppressWarnings("unchecked")
    NodeConfig<NodeIDType> nodeConfig = (NodeConfig<NodeIDType>) unstringer;

    int needed = nodes.size() / 2;
    int total = 0;
    CompletionService<Boolean> copies = new ExecutorCompletionService<>(backgroundThreadPool);
    for (NodeIDType node : nodes) {
      if (node.equals(myNodeID)) continue; // skip self

      String ip = nodeConfig.getNodeAddress(node).getHostAddress();
      String destPath =
              app.getPrpDiffFilePath(node.toString().toLowerCase(), serviceName, filename);
      copies.submit(() -> copyToBackup(ip, localPath, destPath));
      total++;
    }

    int succeeded = 0;
    int failed = 0;
    while (succeeded < needed) {
      if (total - failed < needed) return false; // a majority can no longer be reached
      try {
        if (copies.take().get()) succeeded++;
        else failed++;
      } catch (ExecutionException e) {
        logger.log(Level.SEVERE, myNodeID + ":PBM copy of " + filename + " failed", e);
        failed++;
      }
    }
    logger.log(Level.WARNING, "{0}:PBM {1} is on a majority", new Object[] {myNodeID, filename});
    return true;
  }

  private static boolean isLocal(String ip) {
    return ip.equals("127.0.0.1") || ip.equals("localhost");
  }

  private static String sshCommand() {
    String sshKey = Config.getGlobalString(PaxosConfig.PC.SSH_KEY_PATH);
    return "ssh " + (sshKey != null && !sshKey.isBlank() ? "-i " + sshKey + " " : "") + SSH_OPTS;
  }

  /** Returns true only if the file and its directory entry are both on the backup's disk. */
  private boolean copyToBackup(String ip, String localPath, String destPath) {
    String destDir = destPath.substring(0, destPath.lastIndexOf('/') + 1);
    boolean local = isLocal(ip);
    String ssh = sshCommand();

    // rsync writes to a temporary file and renames it, so the final name is never half written
    List<String> copy = new ArrayList<>(List.of("rsync", "--fsync", "--mkpath"));
    List<String> syncDir = new ArrayList<>();
    if (local) {
      copy.addAll(List.of(localPath, destPath));
    } else {
      copy.addAll(List.of("-e", ssh, localPath, ip + ":" + destPath));
      syncDir.addAll(List.of(ssh.split(" ")));
      syncDir.add(ip);
    }
    syncDir.addAll(List.of("sync", destDir));

    try {
      for (List<String> cmd : List.of(copy, syncDir)) {
        int code = Shell.runCommand(cmd);
        if (code != 0) {
          logger.log(
                  Level.WARNING,
                  "{0}:PBM copy to backup failed exit={1} cmd={2}",
                  new Object[] {myNodeID, code, String.join(" ", cmd)});
          return false;
        }
      }
      return true;
    } catch (RuntimeException e) {
      logger.log(Level.WARNING, myNodeID + ":PBM copy to " + ip + " failed", e);
      return false;
    }
  }

  // =========================================================================
  // Public Methods
  // =========================================================================

  public Set<NodeIDType> getReplicaGroup(String serviceName) {
    return replicaGroups.get(serviceName);
  }

  public boolean isPrimary(String serviceName) {
    return Role.PRIMARY.equals(currentRole.get(serviceName));
  }

  // =========================================================================
  // Stop (service deletion and, later, reconfiguration)
  // =========================================================================

  /**
   * Called by the coordinator when ActiveReplica asks to stop the service. The callback is kept
   * until the stop work of this node is finished. It fires with `handled=true`, which makes
   * ActiveReplica send AckStopEpoch to the reconfigurator.
   */
  public boolean handleStopRequest(XdnStopRequest stop, ExecutedCallback callback) {
    String serviceName = stop.getServiceName();
    StopState state = stopStates.computeIfAbsent(serviceName, k -> new StopState());

    boolean alreadyDone;
    synchronized (state) {
      alreadyDone = state.done;
      if (!alreadyDone && callback != null) {
        state.pending.add(new PendingStopCallback(stop, callback));
      }
    }
    if (alreadyDone) {
      // A resent StopEpoch for a service this node already stopped
      if (callback != null) callback.executed(stop, true);
      return true;
    }

    // Propose again even if an earlier proposal exists, because that one may have been lost.
    // Paxos gets a no-op callback. The ActiveReplica callback is answered by the stop work.
    String proposedTo =
            paxosManager.proposeStop(serviceName, stop.getEpochNumber(), stop, (r, handled) -> {});
    if (proposedTo == null) {
      logger.log(
              Level.WARNING,
              "{0}:PBM proposeStop returned null for {1} epoch={2}, keeping the callback pending",
              new Object[] {myNodeID, serviceName, stop.getEpochNumber()});
    }
    return true;
  }

  /** Called when the committed stop executes on this node. Only queues the work. */
  public void handleStopExecuted(XdnStopRequest stop) {
    BlockingQueue<Object> queue = eventQueues.get(stop.getServiceName());
    if (queue == null) {
      logger.log(
              Level.WARNING,
              "{0}:PBM stop executed but there is no event queue for {1}",
              new Object[] {myNodeID, stop.getServiceName()});
      return;
    }
    queue.add(new StopEvent(stop));
  }

  /** Called by ActiveReplica after the stop work fired its callback. */
  public boolean deleteReplicaGroup(String serviceName, int epoch) {
    replicaGroups.remove(serviceName); // getReplicaGroup() now returns null
    return true;
  }

  private static final long TEARDOWN_TIMEOUT_SECONDS = 30;

  /**
   * Called from deleteFinalState. Returns true when this node has forgotten the service. Returns
   * false on timeout, so ActiveReplica does not ack the drop and the reconfigurator resends it.
   */
  public boolean tearDown(String serviceName, int epoch) {
    BlockingQueue<Object> queue = eventQueues.get(serviceName);
    if (queue == null) return true; // this node holds nothing for the service
    DropEvent drop = new DropEvent(epoch, new CompletableFuture<>());
    queue.add(drop);
    try {
      return drop.result().get(TEARDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      logger.log(
              Level.WARNING,
              "{0}:PBM teardown of {1} timed out after {2}s",
              new Object[] {myNodeID, serviceName, TEARDOWN_TIMEOUT_SECONDS});
      return false;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (ExecutionException e) {
      return false;
    }
  }

  /**
   * Stop work, on the dispatcher thread. Every step runs on its own, so one failure does not skip
   * the rest. The callbacks fire at the end even if a step failed, because the reconfigurator
   * resends StopEpoch forever until it gets an ack.
   */
  private void handleStopEvent(String serviceName, StopEvent event) {
    StopState state = stopStates.computeIfAbsent(serviceName, k -> new StopState());
    synchronized (state) {
      if (state.done) return; // duplicate
    }
    runStopWork(serviceName);
    completeStop(serviceName, state);
  }

  /** Marks the service STOPPED, then stops the background work and the containers. */
  private void runStopWork(String serviceName) {
    Role previousRole = currentRole.get(serviceName);
    currentRole.put(serviceName, Role.STOPPED); // clients get a 503 from here on
    logger.log(
            Level.INFO,
            "{0}:PBM stopping {1}, previous role={2}",
            new Object[] {myNodeID, serviceName, previousRole});

    // The order matters. The drain needs the capture loop stopped, so the committed count cannot
    // grow, and the apply thread alive, so snp/ can reach it. The capture needs both finished.
    runStopStep(
            serviceName,
            "cancel coordinator poller",
            () -> stopPollingForCoordinatorStatus(serviceName));
    runStopStep(serviceName, "stop capture loop", () -> stopCaptureLoop(serviceName));
    boolean drained = drainSnpBeforeStop(serviceName);
    runStopStep(serviceName, "stop apply thread", () -> stopApplyThread(serviceName));
    runStopStep(serviceName, "cancel backup refresh", () -> cancelBackupRefresh(serviceName));
    if (drained) {
      runStopStep(serviceName, "capture final state", () -> captureFinalStateForStop(serviceName));
    } else {
      logger.log(
              Level.SEVERE,
              "{0}:PBM skipping the final state capture for {1}, the drain did not finish",
              new Object[] {myNodeID, serviceName});
    }
    runStopStep(
            serviceName, "stop containers", () -> stopContainersForStop(serviceName, previousRole));
  }

  /**
   * Waits until snp/ holds every committed diff. A timeout means snp/ is behind diffs that clients
   * were told were committed, so the final state would silently lose writes. This is a prototype,
   * so the node exits instead of acking. The reconfigurator then resends the stop to another node.
   *
   * @return true when snp/ caught up, false when the thread was interrupted
   */
  private boolean drainSnpBeforeStop(String serviceName) {
    logger.log(
            Level.INFO,
            "{0}:PBM drain for {1} starts, snp={2} cmt={3}",
            new Object[] {
                    myNodeID,
                    serviceName,
                    snpStateDiffCount.get(serviceName),
                    cmtStateDiffCount.get(serviceName)
            });
    try {
      waitForSnpCatchUp(serviceName);
    } catch (IllegalStateException e) {
      if (Thread.currentThread().isInterrupted()) {
        logger.log(Level.SEVERE, myNodeID + ":PBM drain interrupted for " + serviceName, e);
        return false;
      }
      logger.log(
              Level.SEVERE,
              myNodeID
                      + ":PBM snp/ did not catch up for "
                      + serviceName
                      + ", snp="
                      + snpStateDiffCount.get(serviceName)
                      + " cmt="
                      + cmtStateDiffCount.get(serviceName)
                      + ", exiting",
              e);
      System.exit(1);
    }
    logger.log(
            Level.INFO,
            "{0}:PBM drain for {1} done, snp={2} cmt={3}",
            new Object[] {
                    myNodeID,
                    serviceName,
                    snpStateDiffCount.get(serviceName),
                    cmtStateDiffCount.get(serviceName)
            });
    return true;
  }

  /**
   * Tars snp/ for the new placement. A failure is not fatal. snp/ is complete and frozen here, so
   * getFinalState() captures it again when a node asks for the state.
   */
  private void captureFinalStateForStop(String serviceName) {
    if (!app.captureFinalState(serviceName)) {
      logger.log(
              Level.SEVERE,
              "{0}:PBM final state capture failed for {1}, getFinalState will retry it",
              new Object[] {myNodeID, serviceName});
    }
  }

  /** Safe to call twice. Every step only removes and cancels what is still registered. */
  private void stopBackgroundWork(String serviceName) {
    runStopStep(
            serviceName,
            "cancel coordinator poller",
            () -> stopPollingForCoordinatorStatus(serviceName));
    runStopStep(serviceName, "stop capture loop", () -> stopCaptureLoop(serviceName));
    runStopStep(serviceName, "stop apply thread", () -> stopApplyThread(serviceName));
    runStopStep(serviceName, "cancel backup refresh", () -> cancelBackupRefresh(serviceName));
  }

  private void cancelBackupRefresh(String serviceName) {
    ScheduledFuture<?> timer = refreshTimers.remove(serviceName);
    if (timer != null) timer.cancel(false);
    ExecutorService executor = refreshBackupExecutors.remove(serviceName);
    if (executor != null) executor.shutdownNow();
  }

  /** Sets done and fires the pending StopEpoch callbacks. */
  private void completeStop(String serviceName, StopState state) {
    List<PendingStopCallback> toFire;
    synchronized (state) {
      state.done = true;
      toFire = new ArrayList<>(state.pending);
      state.pending.clear();
    }
    for (PendingStopCallback pending : toFire) {
      try {
        pending.callback().executed(pending.stop(), true);
      } catch (Throwable t) {
        logger.log(Level.WARNING, myNodeID + ":PBM stop callback failed for " + serviceName, t);
      }
    }
    logger.log(
            Level.INFO,
            "{0}:PBM stop finished for {1}, answered {2} callback(s)",
            new Object[] {myNodeID, serviceName, toFire.size()});
  }

  private void runStopStep(String serviceName, String stepName, Runnable step) {
    try {
      step.run();
    } catch (Throwable t) {
      logger.log(
              Level.SEVERE,
              myNodeID + ":PBM stop step '" + stepName + "' failed for " + serviceName,
              t);
    }
  }

  /**
   * Drop work, on the dispatcher thread. If the stop work has not run on this node yet (a lagging
   * node), it runs here first, so the containers are never deleted under a running stop.
   */
  private boolean handleDropEvent(
          String serviceName, BlockingQueue<Object> queue, DropEvent event) {
    // A staying node already created the next placement. The drop is for the old one, so the
    // service stays. Returns false so the dispatcher thread keeps running.
    Integer created = createdPlacement.get(serviceName);
    if (created != null && created > event.epoch()) {
      logger.log(
              Level.INFO,
              "{0}:PBM ignoring the drop of placement {1} for {2}, placement {3} is live",
              new Object[] {myNodeID, event.epoch(), serviceName, created});
      event.result().complete(true);
      return false;
    }

    boolean ok = true;
    try {
      StopState state = stopStates.computeIfAbsent(serviceName, k -> new StopState());
      boolean stopDone;
      synchronized (state) {
        stopDone = state.done;
      }
      if (!stopDone) {
        logger.log(
                Level.WARNING,
                "{0}:PBM drop arrived before the stop work finished for {1}, running it now",
                new Object[] {myNodeID, serviceName});
        runStopWork(serviceName);
        completeStop(serviceName, state);
      }
      forgetService(serviceName);
    } catch (Throwable t) {
      ok = false;
      logger.log(Level.SEVERE, myNodeID + ":PBM drop failed for " + serviceName, t);
    }

    // Nothing else will read this queue. Answer whatever is left in it.
    Object left;
    while ((left = queue.poll()) != null) {
      if (left instanceof CreateReplicaGroupEvent<?> c) {
        c.result.complete(false);
      } else if (left instanceof DropEvent d) {
        d.result().complete(true);
      }
    }
    event.result().complete(ok);
    logger.log(
            Level.INFO,
            "{0}:PBM drop finished for {1}, ok={2}",
            new Object[] {myNodeID, serviceName, ok});

    return true;
  }

  /** Clears every per-service map, so a later create starts from nothing. */
  private void forgetService(String serviceName) {
    try {
      stopBackgroundWork(serviceName); // in case an earlier step failed
      releaseInFlightDiffs(serviceName, null);

      replicaGroups.remove(serviceName);
      createdPlacement.remove(serviceName);
      currPlacement.remove(serviceName);
      currPrimaryID.remove(serviceName);
      currentRole.remove(serviceName);
      currPrimaryEpoch.remove(serviceName);
      cmtStateDiffCount.remove(serviceName);
      snpStateDiffCount.remove(serviceName);
      liveStateDiffCount.remove(serviceName);
      currentLiveDirType.remove(serviceName);
      snpDiffApplyLocks.remove(serviceName);
      doneQueues.remove(serviceName);
      uncommittedWrites.remove(serviceName);
      inFlightDiffs.remove(serviceName);
      stopStates.remove(serviceName);
    } finally {
      // Last, and always. A later create then builds a fresh queue and a fresh dispatcher thread.
      eventQueues.remove(serviceName);
      dispatcherThreads.remove(serviceName);
    }
  }

  private void stopContainersForStop(String serviceName, Role previousRole) {
    if (previousRole == Role.PRIMARY || previousRole == Role.PRIMARY_CANDIDATE) {
      if (previousRole == Role.PRIMARY_CANDIDATE) {
        logger.log(
                Level.WARNING,
                "{0}:PBM {1} was a primary candidate when the stop ran, trying the primary stop",
                new Object[] {myNodeID, serviceName});
      }
      boolean stopped = app.stopPrimaryContainer(serviceName);
      if (!stopped) {
        logger.log(
                previousRole == Role.PRIMARY ? Level.SEVERE : Level.WARNING,
                "{0}:PBM the primary stop returned false for {1}",
                new Object[] {myNodeID, serviceName});
      }
    } else if (previousRole == Role.BACKUP) {
      for (LiveDirType type : new LiveDirType[] {LiveDirType.BACKUP1, LiveDirType.BACKUP2}) {
        try {
          if (!app.stopBackupContainer(serviceName, type)) {
            logger.log(
                    Level.SEVERE,
                    "{0}:PBM the stop of {2} returned false for {1}",
                    new Object[] {myNodeID, serviceName, type});
          }
        } catch (Throwable t) {
          logger.log(
                  Level.SEVERE, myNodeID + ":PBM failed to stop " + type + " of " + serviceName, t);
        }
      }
    }
  }

  // =========================================================================
  // PrimaryBackupMiddlewareApp — Replicable wrapper passed to PaxosManager.
  // Intercepts committed BlueGreenPrimaryBackupPackets and routes them to the manager.
  // Everything else is passed through to XdnApp.
  // =========================================================================
  public static class PrimaryBackupMiddlewareApp implements Replicable {
    private final XdnApp xdnApp;
    private volatile BlueGreenPrimaryBackupManager<?> manager;
    private final Logger logger =
        Logger.getLogger(BlueGreenPrimaryBackupManager.class.getSimpleName());

    public PrimaryBackupMiddlewareApp(XdnApp xdnApp) {
      this.xdnApp = xdnApp;
    }

    public void setManager(BlueGreenPrimaryBackupManager<?> manager) {
      this.manager = manager;
    }

    @Override
    public boolean execute(Request request) {
      logger.log(
          Level.WARNING,
          "PBM MiddlewareApp.execute() request={0}",
          new Object[] {request.getClass().getSimpleName()});
      return execute(request, true);
    }

    @Override
    public boolean execute(Request request, boolean doNotReplyToClient) {
      if (request == null) return true;

      if (request instanceof PrimaryBackupPacket packet) {
        // Only Blue-Green packets need the manager. Plain requests must not depend on it, because
        // gigapaxos replays its log inside the PaxosManager constructor, before the manager can
        // be wired, and a failing execute() there makes the replay drop the request.
        BlueGreenPrimaryBackupManager<?> m = manager;
        if (m == null) {
          logger.log(
                  Level.WARNING,
                  "PBM MiddlewareApp dropping {0}, manager not wired yet",
                  new Object[] {request.getClass().getSimpleName()});
          return true;
        }
        return m.handleBlueGreenPrimaryBackupPacket(packet, null);
      }

      if (request instanceof XdnStopRequest stop) {
        // The committed stop of a service deletion or a reconfiguration. The manager does the stop
        // work, so the app-level stop execution is not used. Same replay guard as above.
        BlueGreenPrimaryBackupManager<?> m = manager;
        if (m == null) {
          logger.log(
                  Level.WARNING,
                  "PBM MiddlewareApp dropping the stop of {0}, manager not wired yet",
                  new Object[] {stop.getServiceName()});
          return true;
        }
        m.handleStopExecuted(stop);
        return true;
      }

      return xdnApp.execute(request, doNotReplyToClient);
    }

    @Override
    public Request getRequest(String stringified) throws RequestParseException {
      if (stringified == null || stringified.isEmpty()) return null;
      PrimaryBackupPacketType packetType =
          PrimaryBackupPacket.getQuickPacketTypeFromEncodedPacket(
              stringified.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
      if (packetType != null) {
        return PrimaryBackupPacket.createFromBytes(
            stringified.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
      }
      return xdnApp.getRequest(stringified);
    }

    @Override
    public Set<IntegerPacketType> getRequestTypes() {
      Set<IntegerPacketType> types = new HashSet<>(xdnApp.getRequestTypes());
      types.addAll(java.util.Arrays.asList(PrimaryBackupPacketType.values()));
      return types;
    }

    @Override
    public String checkpoint(String name) {
      return xdnApp.checkpoint(name);
    }

    @Override
    public boolean restore(String name, String state) {
      if (state == null) {
        // GigaPaxos calls restore(name, null) from PaxosInstanceStateMachine.kill right after a stop
        // executes, to delete the app state. BlueGreenPrimaryBackupManager owns that lifecycle, so
        // this stays a no-op. Returning true is what ends the retry loop in nullifyAppState.
        return true;
      }

      return xdnApp.restore(name, state);
    }
  }

  // =========================================================================
  // Paxos configuration required for primary-backup correctness.
  // =========================================================================
  public static void setupPaxosConfiguration() {
    String[] args = {
      String.format("%s=%b", PaxosConfig.PC.ENABLE_EMBEDDED_STORE_SHUTDOWN, true),
      String.format("%s=%b", PaxosConfig.PC.ENABLE_STARTUP_LEADER_ELECTION, false),
      String.format("%s=%b", PaxosConfig.PC.FORWARD_PREEMPTED_REQUESTS, false),
      String.format("%s=%d", PaxosConfig.PC.PACKET_DEMULTIPLEXER_THREADS, 0),
      String.format("%s=%b", PaxosConfig.PC.HIBERNATE_OPTION, false),
      String.format("%s=%b", PaxosConfig.PC.BATCHING_ENABLED, true),
    };
    Config.register(args);
  }
}
