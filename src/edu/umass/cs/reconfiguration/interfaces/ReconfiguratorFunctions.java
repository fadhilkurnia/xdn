package edu.umass.cs.reconfiguration.interfaces;

import edu.umass.cs.gigapaxos.async.RequestCallbackFuture;
import edu.umass.cs.gigapaxos.interfaces.Callback;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.reconfiguration.Reconfigurator;

/**
 * @author arun
 * 
 *         A minimal interface defining reconfigurator server functions. This
 *         interface is implemented by {@link Reconfigurator} and must be
 *         implemented by any client or proxy for reconfigurators.
 *
 */
public interface ReconfiguratorFunctions {

	/**
	 * @param request
	 * @param callback
	 * 
	 * @return A {@link RequestCallbackFuture} object that can be used by the
	 *         caller to retrieve the processed response.
	 */
	public RequestCallbackFuture<ReconfiguratorRequest> sendRequest(
			ReconfiguratorRequest request,
			Callback<Request, ReconfiguratorRequest> callback);

	/**
	 * @param request
	 * @return The response to {@code request} that will have the same type as
	 *         the request.
	 */
	public ReconfiguratorRequest sendRequest(ReconfiguratorRequest request);

	/**
	 * Read-only geo-demand for a service, as a JSON array string of
	 * {@code {"lat":<deg>,"lon":<deg>,"count":<int>}} cells, for visualization
	 * (e.g. the dashboard heatmap). Empty array if no demand has been collected or
	 * the active demand profiler has no geographic notion of demand. Must NOT
	 * mutate/reset the profile.
	 *
	 * @param serviceName service name
	 * @return JSON array string of demand cells (e.g. {@code "[]"}).
	 */
	public String getServiceDemandJson(String serviceName);

	/**
	 * All configured node locations (the candidate placement pool) and which are
	 * currently running as active replicas, as a JSON array string of
	 * {@code {"id":<name>,"lat":<deg>,"lon":<deg>,"active":<bool>}}. Candidates are
	 * nodes with a configured geolocation that are not (yet) in the active set,
	 * which is how the dashboard distinguishes potential locations from running
	 * replicas without paying for idle ones.
	 *
	 * @return JSON array string of node locations.
	 */
	public String getNodeLocationsJson();

	/**
	 * Starts a coordination inference of a cluster-mode service (how many
	 * members a write waits for), run in the background against the service's
	 * active replicas.
	 *
	 * @param serviceName service name
	 * @param paramsJson optional JSON object of parameters, may be null or empty
	 * @return the run's initial status as a JSON object string
	 * @throws IllegalArgumentException unknown service or bad parameter
	 * @throws IllegalStateException the service is being reconfigured, or an
	 *         inference is already running
	 */
	public default String startServiceInference(String serviceName, String paramsJson) {
		throw new IllegalStateException("coordination inference is not supported");
	}

	/**
	 * @param serviceName service name
	 * @return status or result of the latest coordination inference of the
	 *         service as a JSON object string, or null if none was run.
	 */
	public default String getServiceInferenceJson(String serviceName) {
		return null;
	}

	/**
	 * Fire-and-forget submit of a server reconfiguration (e.g. an active-node-config
	 * change that adds/removes an ActiveReplica) into the reconfigurator's own
	 * processing pipeline -- the protocol-task path that dispatches the handler AND
	 * sends the resulting coordination (StartEpoch, state transfer). Returns
	 * immediately; the change proceeds asynchronously (poll {@code /api/v2/nodes} or
	 * a service's {@code /placement} for the result). Unlike
	 * {@link #sendRequest(ReconfiguratorRequest)} (which dispatches via the
	 * callback/3-arg handler path), server reconfiguration packets only have the
	 * 2-arg protocol-task handler, which this path uses.
	 *
	 * @param request a {@code ServerReconfigurationPacket}.
	 * @return true if the event was accepted by the pipeline.
	 */
	public boolean submitServerReconfiguration(ReconfiguratorRequest request);

}
