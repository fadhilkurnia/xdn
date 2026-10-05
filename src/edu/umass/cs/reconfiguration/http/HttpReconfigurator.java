package edu.umass.cs.reconfiguration.http;

import edu.umass.cs.nio.JSONPacket;
import edu.umass.cs.nio.MessageNIOTransport;
import edu.umass.cs.nio.nioutils.StringifiableDefault;
import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.reconfiguration.interfaces.ReconfiguratorFunctions;
import edu.umass.cs.reconfiguration.interfaces.ReconfiguratorRequest;
import edu.umass.cs.reconfiguration.reconfigurationpackets.*;
import edu.umass.cs.reconfiguration.reconfigurationpackets.ReconfigurationPacket.PacketType;
import edu.umass.cs.utils.Config;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.cookie.Cookie;
import io.netty.handler.codec.http.cookie.ServerCookieDecoder;
import io.netty.handler.codec.http.cookie.ServerCookieEncoder;
import io.netty.handler.codec.http.cors.CorsConfig;
import io.netty.handler.codec.http.cors.CorsConfigBuilder;
import io.netty.handler.codec.http.cors.CorsHandler;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.util.CharsetUtil;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import javax.net.ssl.SSLException;
import java.io.File;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.cert.CertificateException;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;

/**
 * @author arun
 * <p>
 * An HTTP front-end for a reconfigurator that supports the create,
 * delete, and request active replicas operations.
 * <p>
 * Requests are encoded in URIs using
 * <p>
 * Loosely based on the HTTP Snoop server example from netty
 * documentation pages.
 * <p>
 *         RESTful API under /api/v2 (the legacy GET /?type= API is deprecated):
 *          - GET 		/api/v2/services                        [Unimplemented] list all services.
 *          - POST 		/api/v2/services/{name}                 Create a service (body: {"initial_state": ...})
 *          - GET 		/api/v2/services/{name}                 Get a service (its active replicas)
 *          - DELETE 	/api/v2/services/{name}                 Destroy a service
 *          - GET 		/api/v2/services/{name}/placement       Get the current placement
 *          - PUT 	    /api/v2/services/{name}/placement       Update the replica placement, including coordinator
 *          - GET 		/api/v2/services/{name}/demand          Get the geo-demand heatmap cells
 *          - PUT 		/api/v2/services/{name}/coordinator     Change the coordinator
 *          - GET 		/api/v2/nodes                           List node locations (candidates + active)
 *          - POST 		/api/v2/nodes                           Add an active replica (body: {"id","host","port"})
 *          - DELETE 	/api/v2/nodes/{id}                      Remove an active replica
 */
public class HttpReconfigurator {

    /**
     * String keys for URI keys.
     */
    public static enum HTTPKeys {

        /**
         * The request type that must be present in every request and must be
         * one of the ones specified in {@link HTTPRequestTypes}.
         */
        TYPE(JSONPacket.PACKET_TYPE),

        /**
         * The service name that must be present in every request.
         */
        NAME(BasicReconfigurationPacket.Keys.NAME.toString()),

        /**
         * The initial state used in name creation requests.
         */
        INITIAL_STATE(ClientReconfigurationPacket.Keys.INITIAL_STATE.toString()),

        /**
         * Request ID.
         */
        QID(RequestActiveReplicas.Keys.QID.toString()),

        ;
        /**
         *
         */
        public final String label;

        HTTPKeys(String label) {
            this.label = label;
        }
    }

    /**
     *
     */
    public static enum HTTPRequestTypes {

        /**
         *
         */
        CREATE(ReconfigurationPacket.PacketType.CREATE_SERVICE_NAME),

        /**
         *
         */
        DELETE(ReconfigurationPacket.PacketType.DELETE_SERVICE_NAME),

        /**
         *
         */
        REQ_ACTIVES(ReconfigurationPacket.PacketType.REQUEST_ACTIVE_REPLICAS),

        /**
         *
         */
        CHANGE_ACTIVES(
                ReconfigurationPacket.PacketType.RECONFIGURE_ACTIVE_NODE_CONFIG),

        /**
         *
         */
        CHANGE_RECONFIGURATORS(
                ReconfigurationPacket.PacketType.RECONFIGURE_RC_NODE_CONFIG),

        ;

        final ReconfigurationPacket.PacketType type;

        HTTPRequestTypes(ReconfigurationPacket.PacketType type) {
            this.type = type;
        }

        HTTPRequestTypes() {
            this(null);
        }
    }

    private static final Set<HttpReconfigurator> instances = new HashSet<HttpReconfigurator>();

    private static final Logger log = ReconfigurationConfig.getLogger();

    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;

    private final Channel channel;

    private final String rcf;
    private final String rcNodeId;

    /**
     * @param rcf
     * @param sockAddr
     * @param ssl
     * @throws CertificateException
     * @throws SSLException
     * @throws InterruptedException
     */
    public HttpReconfigurator(ReconfiguratorFunctions rcf,
                              InetSocketAddress sockAddr, boolean ssl)
            throws CertificateException, SSLException, InterruptedException {

        this.rcf = rcf == null ? "" : rcf.toString();
        this.rcNodeId = this.rcf.substring(3);

        // Configure SSL. When enabled, terminate TLS in Netty using the configured
        // PEM cert chain + key (e.g. the wildcard *.xdnapp.com cert the RC pulls
        // from S3) so an HTTPS client like the browser dashboard can reach the
        // control plane without mixed-content blocking; fall back to an (untrusted)
        // self-signed cert if none is configured. Mirrors HttpActiveReplica.
        final SslContext sslCtx;
        if (ssl) {
            String certChainPath = Config.getGlobalString(
                    ReconfigurationConfig.RC.RECONFIGURATOR_TLS_CERT_CHAIN);
            String privateKeyPath = Config.getGlobalString(
                    ReconfigurationConfig.RC.RECONFIGURATOR_TLS_PRIVATE_KEY);
            SslContextBuilder sslBuilder;
            // Require the PEM files to actually exist: the RC boots before the
            // cert is issued (issuance needs the RC's coredns), so on a cold start
            // the configured paths may not be on disk yet. Fall back to self-signed
            // rather than crash; the cert-pull timer restarts the RC once the real
            // cert lands, and this branch then picks it up.
            if (certChainPath != null && !certChainPath.isEmpty()
                    && privateKeyPath != null && !privateKeyPath.isEmpty()
                    && new File(certChainPath).exists()
                    && new File(privateKeyPath).exists()) {
                sslBuilder = SslContextBuilder.forServer(
                        new File(certChainPath), new File(privateKeyPath));
                log.log(Level.INFO,
                        "HttpReconfigurator terminating TLS with cert chain {0}",
                        new Object[]{certChainPath});
            } else {
                SelfSignedCertificate ssc = new SelfSignedCertificate();
                sslBuilder = SslContextBuilder.forServer(
                        ssc.certificate(), ssc.privateKey());
                log.log(Level.WARNING,
                        "HttpReconfigurator TLS enabled but cert not present yet; "
                                + "using a temporary untrusted self-signed certificate");
            }
            // Prefer native OpenSSL/BoringSSL (netty-tcnative) when available.
            if (OpenSsl.isAvailable()) {
                sslBuilder.sslProvider(SslProvider.OPENSSL);
            }
            sslCtx = sslBuilder.build();
        } else {
            sslCtx = null;
        }

        // Configure the server.
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(
                            new HttpReconfiguratorInitializer(sslCtx, rcf, rcNodeId));

            // Note that we always use the DEFAULT_HTTP_ADDR (0.0.0.0) if the loop-back address
            // (e.g., 127.0.0.1 or localhost) is used so that we can listen incoming Http requests
            // from all interfaces, including non-localhost ones.
            if (sockAddr.getAddress().isLoopbackAddress()) {
                sockAddr = new InetSocketAddress("0.0.0.0", sockAddr.getPort());
            }

            // FIXME: a quick hack to make RC listens to all interface, enabling a nameserver
            //  to contact with the RC using localhost or 127.0.0.1.
            sockAddr = new InetSocketAddress("0.0.0.0", sockAddr.getPort());

            channel = b.bind(sockAddr).sync().channel();
            instances.add(this);
            log.log(Level.INFO, "{0} ready", new Object[]{this});
            System.out.println("HttpReconfigurator ready on " + sockAddr);

            channel.closeFuture().sync();
        } finally {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
        }
    }

    public String toString() {
        return this.rcf + ":HTTP:" + this.channel.localAddress().toString();

    }

    /**
     * @return Local socket address.
     */
    public SocketAddress getListeningAddress() {
        return this.channel.localAddress();
    }

    private boolean closed = false;

    /**
     * Close server and workers gracefully.
     */
    public void close() {
        this.bossGroup.shutdownGracefully();
        this.workerGroup.shutdownGracefully();
        closed = true;
    }

    /**
     * @return True if this server was closed gracefully using {@link #close()}.
     */
    public boolean isClosed() {
        return this.closed;
    }

    /**
     * To close all instances.
     */
    public static void closeAll() {
        for (HttpReconfigurator instance :
            // convert to array to allow removal while iterating
                instances.toArray(new HttpReconfigurator[0]))
            try {
                instance.close();
                instances.remove(instance);
            } catch (Exception | Error e) {
                // ignore and try to close rest
            }
    }

    static class HttpReconfiguratorInitializer extends
            ChannelInitializer<SocketChannel> {

        private final SslContext sslCtx;
        private final ReconfiguratorFunctions rcFunctions;
        private final String rcNodeId;

        HttpReconfiguratorInitializer(SslContext sslCtx,
                                      final ReconfiguratorFunctions rcFunctions,
                                      String rcNodeId) {
            this.sslCtx = sslCtx;
            this.rcFunctions = rcFunctions;
            this.rcNodeId = rcNodeId;
        }

        @Override
        protected void initChannel(SocketChannel ch) throws Exception {
            ChannelPipeline p = ch.pipeline();
            if (sslCtx != null)
                p.addLast(sslCtx.newHandler(ch.alloc()));

            p.addLast(new HttpRequestDecoder());

            // Uncomment if you don't want to handle HttpChunks.
            p.addLast(new HttpObjectAggregator(1048576));

            p.addLast(new HttpResponseEncoder());

            // CORS: allow any origin so the browser dashboard (served from a
            // different origin, e.g. GitHub Pages) can call the control-plane API.
            // Handles preflight (OPTIONS) automatically. Mirrors HttpActiveReplica.
            CorsConfig corsConfig = CorsConfigBuilder.forAnyOrigin().build();
            p.addLast(new CorsHandler(corsConfig));

            p.addLast(new HttpReconfiguratorHandler(rcFunctions, rcNodeId));

        }
    }

    private static final JSONObject toJSONObject(
            Map<String, List<String>> keyValues) throws JSONException {
        JSONObject json = new JSONObject();
        for (String key : keyValues.keySet())
            // replace with last in case key repeats
            json.put(getHTTPKey(key),
                    JSONObject.stringToValue(keyValues.get(key).get(0)));
        return json;
    }

    private static final String missingKeyMessage(String key) {
        return "Malformed request missing key " + key;
    }

    /**
     * {@link ClientReconfigurationPacket} types handled.
     */
    public static final ReconfigurationPacket.PacketType[] types = {
            ReconfigurationPacket.PacketType.CREATE_SERVICE_NAME,
            ReconfigurationPacket.PacketType.DELETE_SERVICE_NAME,
            ReconfigurationPacket.PacketType.REQUEST_ACTIVE_REPLICAS,

            ReconfigurationPacket.PacketType.RECONFIGURE_RC_NODE_CONFIG,
            ReconfigurationPacket.PacketType.RECONFIGURE_ACTIVE_NODE_CONFIG,};

    private static ReconfigurationPacket.PacketType getRequestType(Object val) {
        for (ReconfigurationPacket.PacketType type : types)
            if (val instanceof String && (
                    // string match
                    type.toString().toLowerCase()
                            .equals(val.toString().toLowerCase()) ||
                            // alias match
                            type.equals(HTTPRequestTypes.valueOf(val.toString()
                                    .toUpperCase()).type)))
                return type;
            else if (val instanceof Integer && type.getInt() == (Integer) val)
                return type;
        return null;
    }

    // for case-insensitive, alias-insensitive key match
    private static String getHTTPKey(JSONObject json, HTTPKeys matchKey)
            throws HTTPException {
        String[] keys = JSONObject.getNames(json);
        if (keys != null)
            for (String key : keys)
                if (key.toUpperCase().equals(matchKey.toString().toUpperCase())
                        || key.toUpperCase().equals(
                        matchKey.label.toUpperCase()))
                    return key;
        throw new HTTPException(
                ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                missingKeyMessage(matchKey.toString()) + " in " + json);
    }

    private static String getHTTPKey(String formKey) {
        for (HTTPKeys key : HTTPKeys.values())
            if (key.toString().toUpperCase()
                    .equals(formKey.toString().toUpperCase())
                    || key.label.toUpperCase().equals(formKey.toUpperCase()))
                return key.label;
        return formKey;
    }

    private static final ReconfiguratorRequest toReconfiguratorRequest(
            JSONObject json, Channel channel, String rcNodeId) throws JSONException,
            HTTPException {

        ReconfigurationPacket.PacketType type = getRequestType(json.get(
                // must contain type key, else exception
                getHTTPKey(json, HTTPKeys.TYPE)));

        String name = json.getString(
                // must contain name key, else exception
                getHTTPKey(json, HTTPKeys.NAME));

        if (type == ReconfigurationPacket.PacketType.RECONFIGURE_ACTIVE_NODE_CONFIG
                || type == ReconfigurationPacket.PacketType.RECONFIGURE_RC_NODE_CONFIG)
            return toServerReconfigurationRequest(json, channel, type, name, rcNodeId);

        long requestID = (type == ReconfigurationPacket.PacketType.REQUEST_ACTIVE_REPLICAS ? json
                .optLong(RequestActiveReplicas.Keys.QID.toString(), 0) : 0);

        // else must be ClientReconfigurationPacket; insert necessary fields
        json.put(HTTPKeys.TYPE.label, type.getInt())
                .put(HTTPKeys.NAME.label, name)
                // epoch can be always set to 0
                .put(BasicReconfigurationPacket.Keys.EPOCH.toString(), 0)
                // is_query is always true at this server
                .put(ClientReconfigurationPacket.Keys.IS_QUERY.toString(), true)
                // *some* creator needed for inter-reconfigurator forwarding
                .put(ClientReconfigurationPacket.Keys.CREATOR.toString(),
                        channel.remoteAddress())
                // myReceiver probably not necessary
                .put(ClientReconfigurationPacket.Keys.MY_RECEIVER.toString(),
                        channel.localAddress())
                // request ID
                .put(RequestActiveReplicas.Keys.QID.toString(), requestID);

        if (json.has(HTTPKeys.INITIAL_STATE.label)) {
            json.put(HTTPKeys.INITIAL_STATE.label, json.getString(HTTPKeys.INITIAL_STATE.label));
        }

        ClientReconfigurationPacket crp;
        try {
            crp = (ClientReconfigurationPacket) ReconfigurationPacket
                    .getReconfigurationPacket(json,
                            ClientReconfigurationPacket.unstringer);
        } catch (Exception e) {
            throw new HTTPException(
                    ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                    "Unable to decode request: " + e.getMessage());
        }
        return crp;
    }

    // Build a ClientReconfigurationPacket (CREATE/DELETE/REQUEST_ACTIVE_REPLICAS) for
    // a service from explicit fields, the way toReconfiguratorRequest builds it from
    // query params. Used by the RESTful /api/v2/services/{name} routes.
    private static ClientReconfigurationPacket buildClientReconfigurationPacket(
            PacketType type, String name, String initialState, Channel channel)
            throws JSONException, HTTPException {
        JSONObject json = new JSONObject();
        json.put(HTTPKeys.TYPE.label, type.getInt())
                .put(HTTPKeys.NAME.label, name)
                .put(BasicReconfigurationPacket.Keys.EPOCH.toString(), 0)
                .put(ClientReconfigurationPacket.Keys.IS_QUERY.toString(), true)
                .put(ClientReconfigurationPacket.Keys.CREATOR.toString(),
                        channel.remoteAddress())
                .put(ClientReconfigurationPacket.Keys.MY_RECEIVER.toString(),
                        channel.localAddress())
                .put(RequestActiveReplicas.Keys.QID.toString(), 0);
        if (initialState != null && !initialState.isEmpty()) {
            json.put(HTTPKeys.INITIAL_STATE.label, initialState);
        }
        try {
            return (ClientReconfigurationPacket) ReconfigurationPacket
                    .getReconfigurationPacket(json, ClientReconfigurationPacket.unstringer);
        } catch (Exception e) {
            throw new HTTPException(
                    ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                    "Unable to build request: " + e.getMessage());
        }
    }

    // Build an active-node-config change (add/remove ActiveReplica) from query
    // params, for demand-driven node elasticity. Examples:
    //   add:    /?type=CHANGE_ACTIVES&name=AR_NODES&add_id=AR4&add_host=<ip>&add_port=2000
    //   remove: /?type=CHANGE_ACTIVES&name=AR_NODES&del_id=AR4
    // The reconfigurator integrates/drains the node and reconfigures affected
    // services with state transfer (Reconfigurator.handleReconfigureActiveNodeConfig).
    private static final ReconfiguratorRequest toServerReconfigurationRequest(
            JSONObject json, Channel channel, PacketType type, String name,
            String rcNodeId)
            throws HTTPException, JSONException {
        if (type != ReconfigurationPacket.PacketType.RECONFIGURE_ACTIVE_NODE_CONFIG) {
            throw new HTTPException(
                    ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                    "Only active-replica node config changes are supported over HTTP");
        }
        Map<String, InetSocketAddress> added = new HashMap<>();
        Set<String> deleted = new HashSet<>();
        String addId = json.optString("add_id", "");
        if (!addId.isEmpty()) {
            String host = json.optString("add_host", "");
            int port = json.optInt("add_port", 0);
            if (host.isEmpty() || port <= 0) {
                throw new HTTPException(
                        ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                        "CHANGE_ACTIVES add requires add_host and add_port");
            }
            added.put(addId, new InetSocketAddress(host, port));
        }
        String delId = json.optString("del_id", "");
        if (!delId.isEmpty()) {
            deleted.add(delId);
        }
        if (added.isEmpty() && deleted.isEmpty()) {
            throw new HTTPException(
                    ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                    "CHANGE_ACTIVES requires add_id (+add_host,add_port) or del_id");
        }
        // DEBUG/TEST ONLY: -DHTTP_DEBUG_NULL_ISSUER=true builds the packet with a
        // null initiator/issuer/receiver, the way the original code did. Retained
        // for soak-testing the (rare, timing-sensitive) reconfiguration wedge that
        // was observed on a single reconfigurator; it is NOT a confirmed trigger.
        if (Boolean.getBoolean("HTTP_DEBUG_NULL_ISSUER")) {
            return new ReconfigureActiveNodeConfig<String>(null, added, deleted);
        }
        // Build the packet with a real (non-null) initiator, then round-trip through
        // JSON with the NIO sender/receiver fields populated (the channel's local
        // address) so that creator (getIssuer) and myReceiver (getMyReceiver) are
        // non-null -- exactly as a network-received CHANGE_ACTIVES would be. This is
        // a correctness/hygiene fix: it lets the reconfigurator route the response
        // back to the caller (otherwise it logs "sending response to null") and keeps
        // an HTTP-constructed packet indistinguishable from a wire-received one.
        ReconfigureActiveNodeConfig<String> pkt =
                new ReconfigureActiveNodeConfig<String>(rcNodeId, added, deleted);
        JSONObject j = pkt.toJSONObject();
        InetSocketAddress local = (InetSocketAddress) channel.localAddress();
        String localAddr = local.getAddress().getHostAddress() + ":" + local.getPort();
        j.put(MessageNIOTransport.SNDR_ADDRESS_FIELD, localAddr);
        j.put(MessageNIOTransport.RCVR_ADDRESS_FIELD, localAddr);
        ReconfigureActiveNodeConfig<String> built =
                new ReconfigureActiveNodeConfig<String>(
                        j, new StringifiableDefault<String>(""));
        // Boundary invariant: an externally-submitted server-reconfiguration request
        // should carry a non-null issuer/receiver (needed to route the response to
        // the caller). Asserted under -ea (CI + gpServer) and hard-checked otherwise.
        assert built.getIssuer() != null && built.getMyReceiver() != null
                : "CHANGE_ACTIVES dispatched with null issuer/receiver";
        if (built.getIssuer() == null || built.getMyReceiver() == null) {
            throw new HTTPException(
                    ClientReconfigurationPacket.ResponseCodes.MALFORMED_REQUEST,
                    "CHANGE_ACTIVES requires a non-null issuer/receiver "
                            + "(could not resolve the local channel address)");
        }
        return built;
    }

    static class HttpReconfiguratorHandler extends
            SimpleChannelInboundHandler<Object> {

        private final String rcNodeId;

        private HttpRequest request;
        /**
         * Buffer that stores the response content
         */
        private final StringBuilder buf = new StringBuilder();
        final ReconfiguratorFunctions rcFunctions;

        public HttpReconfiguratorHandler(ReconfiguratorFunctions rcFunctions, String rcNodeId) {
            this.rcFunctions = rcFunctions;
            this.rcNodeId = rcNodeId;
        }

        @Override
        public void channelReadComplete(ChannelHandlerContext ctx) {
            ctx.flush();
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, Object msg) {
            if (msg instanceof HttpRequest) {
                HttpRequest request = this.request = (HttpRequest) msg;
                buf.setLength(0);

                // All HTTP requests for Reconfiguration with '/api/v2/services' prefix
                // are being handled separately. We keep other requests (e.g. /?type=CREATE&name=..)
                // processed by the original handler for backward compatability (that is v1).
                if (this.isV2ApiRequest(request)) {
                    this.handleReconfigurationV2Request(ctx, msg);
                    return;
                }

                // DEPRECATED: the legacy GET /?type=CREATE|DELETE|CHANGE_ACTIVES control
                // API. Superseded by the RESTful /api/v2 endpoints (POST/GET/DELETE
                // /api/v2/services/{name}, POST /api/v2/nodes, DELETE /api/v2/nodes/{id}).
                // Still served for backward compatibility; slated for removal.
                log.log(Level.WARNING,
                        "Deprecated GET control API used (uri={0}); migrate to the RESTful "
                                + "/api/v2 endpoints. The legacy /?type= API will be removed in "
                                + "a future release.",
                        new Object[]{request.uri()});

                ReconfiguratorRequest crp = null;
                try {
                    JSONObject json = toJSONObject(new QueryStringDecoder(
                            request.uri()).parameters());
                    log.log(Level.INFO, "JSON converted from uri is {0}", new Object[]{json});
                    crp = toReconfiguratorRequest(json, ctx.channel(), this.rcNodeId);

                    if (rcFunctions != null) {
                        if (crp instanceof ServerReconfigurationPacket) {
                            // Active-node-config changes (CHANGE_ACTIVES) only have
                            // the 2-arg protocol-task handler, so go through the
                            // fire-and-forget pipeline (dispatch + send coordination)
                            // rather than sendRequest's callback path. Poll
                            // /api/v2/nodes for the result.
                            boolean accepted =
                                    this.rcFunctions.submitServerReconfiguration(crp);
                            buf.append("{\"accepted\":").append(accepted).append("}");
                        } else {
                            crp = (ReconfiguratorRequest) this.rcFunctions
                                    .sendRequest(crp);
                            buf.append(crp.toString());
                        }
                    } else {
                        buf.append(crp.toString());
                    }

                } catch (JSONException | HTTPException e) {
                    //e.printStackTrace();
                    log.log(Level.INFO, "Incurred exception {0} while trying" +
                            " to parse message {1}", new Object[]{e, msg});
                    buf.append(crp != null ? crp.setFailed()
                            .setResponseMessage(e.getMessage()) : "");
                }
                buf.append("\r\n");
            }

            if (msg instanceof HttpContent) {
                HttpContent httpContent = (HttpContent) msg;

                ByteBuf content = httpContent.content();
                if (content.isReadable()) {
                    buf.append("CONTENT: ");
                    buf.append(content.toString(CharsetUtil.UTF_8));
                    buf.append("\r\n");
                    appendDecoderResult(buf, request);
                }

                if (msg instanceof LastHttpContent) {
                    LastHttpContent trailer = (LastHttpContent) msg;
                    if (!trailer.trailingHeaders().isEmpty()) {
                        buf.append("\r\n");
                        for (CharSequence name : trailer.trailingHeaders()
                                .names()) {
                            for (CharSequence value : trailer.trailingHeaders()
                                    .getAll(name)) {
                                buf.append("TRAILING HEADER: ");
                                buf.append(name).append(" = ").append(value)
                                        .append("\r\n");
                            }
                        }
                        buf.append("\r\n");
                    }

                    if (!writeResponse(trailer, ctx)) {
                        // If keep-alive is off, close the connection once the
                        // content is fully written.
                        ctx.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(
                                ChannelFutureListener.CLOSE);
                    }
                }
            }
        }

        private static void appendDecoderResult(StringBuilder buf, HttpObject o) {
            DecoderResult result = o.decoderResult();
            if (result.isSuccess())
                return;

            buf.append(".. WITH DECODER FAILURE: ");
            buf.append(result.cause());
            buf.append("\r\n");
        }

        private boolean isV2ApiRequest(HttpRequest request) {
            return request.uri().startsWith("/api/v2/");
        }

        private void handleReconfigurationV2Request(ChannelHandlerContext ctx, Object msg) {
            // Ignores non HTTP requests that is not self-contained.
            if (!(msg instanceof HttpRequest httpRequest && msg instanceof LastHttpContent)) {
                return;
            }

            HttpContent httpContent = (HttpContent) msg;
            assert this.rcFunctions != null : "Reconfigurator packets handler must be initialized";

            // Parses the sender
            assert ctx.channel().remoteAddress() instanceof InetSocketAddress :
                    "Invalid request sender";
            InetSocketAddress senderAddress = (InetSocketAddress) ctx.channel().remoteAddress();

            // Path without the query string, for the RESTful path matchers below.
            String path = new QueryStringDecoder(httpRequest.uri()).path();

            // All configured node locations (the candidate placement pool) + which
            // are currently running as active replicas. Drives the dashboard map's
            // "potential locations vs. running replicas" view. Read-only, synchronous.
            //  GET /api/v2/nodes
            if (httpRequest.method().equals(HttpMethod.GET)
                    && httpRequest.uri().equals("/api/v2/nodes")) {
                this.writeJsonResponse(this.rcFunctions.getNodeLocationsJson(), ctx);
                return;
            }

            // Parses and handles SetReplicaPlacementRequest
            //  PUT /api/v2/services/{serviceName}/placement
            Pattern pattern = Pattern.compile("^/api/v2/services/[a-zA-Z0-9_-]+/placement$");
            Matcher matcher = pattern.matcher(httpRequest.uri());
            if ((httpRequest.method().equals(HttpMethod.POST) ||
                    httpRequest.method().equals(HttpMethod.PUT))
                    && matcher.matches()) {
                parseAndHandleHttpSetReplicaPlacementRequest(
                        ctx, senderAddress, httpRequest, httpContent);
                return;
            }

            // Parses and handles GetReplicaPlacementRequest
            //  GET /api/v2/services/{serviceName}/placement
            if (httpRequest.method().equals(HttpMethod.GET) && matcher.matches()) {
                parseAndHandleHttpGetReplicaPlacementRequest(
                        ctx, senderAddress, httpRequest, httpContent);
                return;
            }

            // Geo-demand for the dashboard heatmap (read-only; synchronous, no
            // coordination). Returns a JSON array of {lat, lon, count} grid cells.
            //  GET /api/v2/services/{serviceName}/demand
            Pattern demandPattern = Pattern.compile("^/api/v2/services/([a-zA-Z0-9_-]+)/demand$");
            Matcher demandMatcher = demandPattern.matcher(httpRequest.uri());
            if (httpRequest.method().equals(HttpMethod.GET) && demandMatcher.matches()) {
                this.writeJsonResponse(
                        this.rcFunctions.getServiceDemandJson(demandMatcher.group(1)), ctx);
                return;
            }

            // Coordination inference of a cluster-mode service (how many members a write
            // waits for). POST starts a run in the background, GET reads the latest run.
            //  POST /api/v2/services/{serviceName}/inference   (optional JSON body: anchor,
            //                                                   deltaMs, minSamples, roundTimeoutMs)
            //  GET  /api/v2/services/{serviceName}/inference
            Matcher inferenceMatcher = INFERENCE_PATTERN.matcher(path);
            if (inferenceMatcher.matches()) {
                handleHttpInference(ctx, httpRequest.method(), inferenceMatcher.group(1),
                        httpContent.content().toString(StandardCharsets.UTF_8));
                return;
            }

            // Parses and handles SetCoordinatorNodeRequest (for Paxos and PrimaryBackup)
            //  PUT /api/v2/services/{serviceName}/coordinator
            Pattern scnrPattern = Pattern.compile("^/api/v2/services/[a-zA-Z0-9_-]+/coordinator$");
            Matcher scnrMatcher = scnrPattern.matcher(httpRequest.uri());
            if (httpRequest.method().equals(HttpMethod.PUT) && scnrMatcher.matches()) {
                parseAndHandleHttpSetCoordinatorNodeRequest(
                        ctx, senderAddress, httpRequest, httpContent);
                return;
            }

            // RESTful service lifecycle (supersedes the deprecated GET /?type=CREATE|DELETE).
            //  POST   /api/v2/services/{name}   create a service (body: {"initial_state": "..."})
            //  GET    /api/v2/services/{name}   get a service (its active replicas)
            //  DELETE /api/v2/services/{name}   destroy a service
            Pattern svcPattern = Pattern.compile("^/api/v2/services/([a-zA-Z0-9_-]+)$");
            Matcher svcMatcher = svcPattern.matcher(path);
            if (svcMatcher.matches()) {
                String name = svcMatcher.group(1);
                if (httpRequest.method().equals(HttpMethod.POST)) {
                    handleHttpCreateService(ctx, name, httpContent);
                } else if (httpRequest.method().equals(HttpMethod.DELETE)) {
                    handleHttpDestroyService(ctx, name);
                } else if (httpRequest.method().equals(HttpMethod.GET)) {
                    handleHttpGetService(ctx, name);
                } else {
                    this.writeBadRequestResponse(
                            ctx, "Unsupported method for /api/v2/services/{name}.");
                }
                return;
            }

            // RESTful active-replica elasticity (supersedes GET /?type=CHANGE_ACTIVES).
            //  POST   /api/v2/nodes        add an active replica (body: {"id","host","port"})
            //  DELETE /api/v2/nodes/{id}   remove an active replica
            if (httpRequest.method().equals(HttpMethod.POST) && path.equals("/api/v2/nodes")) {
                handleHttpAddNode(ctx, httpContent);
                return;
            }
            Pattern nodePattern = Pattern.compile("^/api/v2/nodes/([a-zA-Z0-9_.-]+)$");
            Matcher nodeMatcher = nodePattern.matcher(path);
            if (httpRequest.method().equals(HttpMethod.DELETE) && nodeMatcher.matches()) {
                handleHttpRemoveNode(ctx, nodeMatcher.group(1));
                return;
            }

            // TODO: list all services -- GET /api/v2/services

            // TODO: handle other kind of reconfigurator requests

            // Handles unknown v2 requests with BadRequestResponse (400).
            this.writeBadRequestResponse(ctx, "Unknown reconfiguration request.");
        }

        private void parseAndHandleHttpSetReplicaPlacementRequest(ChannelHandlerContext ctx,
                                                                  InetSocketAddress senderAddress,
                                                                  HttpRequest httpRequest,
                                                                  HttpContent httpContent) {
            SetReplicaPlacementRequest setReplicaPlacementReq =
                    this.parseSetReplicaPlacementRequest(
                            senderAddress, httpRequest, httpContent);
            if (setReplicaPlacementReq == null) {
                this.writeBadRequestResponse(
                        ctx, "Invalid format for set replica placement request.");
                return;
            }
            this.rcFunctions.sendRequest(setReplicaPlacementReq, response -> {
                assert response instanceof ClientReconfigurationPacket :
                        "Unexpected response type from Reconfigurator: " +
                                response.getClass().getSimpleName();
                ClientReconfigurationPacket crp = (ClientReconfigurationPacket) response;
                this.writeResponse(crp, ctx);
                return null;
            });
        }

        private void parseAndHandleHttpGetReplicaPlacementRequest(ChannelHandlerContext ctx,
                                                                  InetSocketAddress senderAddress,
                                                                  HttpRequest httpRequest,
                                                                  HttpContent httpContent) {
            GetReplicaPlacementRequest getReplicaPlacementReq =
                    this.parseGetReplicaPlacementRequest(
                            senderAddress, httpRequest, httpContent);
            this.rcFunctions.sendRequest(getReplicaPlacementReq, response -> {
                assert response instanceof ClientReconfigurationPacket :
                        "Unexpected response type from Reconfigurator: " +
                                response.getClass().getSimpleName();
                ClientReconfigurationPacket crp = (ClientReconfigurationPacket) response;
                this.writeResponse(crp, ctx);
                return null;
            });
        }

        // returns null if the content is invalid
        private SetReplicaPlacementRequest parseSetReplicaPlacementRequest(InetSocketAddress sender,
                                                                           HttpRequest request,
                                                                           HttpContent content) {
            assert sender != null;
            assert request != null;
            assert content != null;

            // Parse service name in the URI
            // example: /api/v2/services/{name}/placement
            String[] uriComponents = request.uri().split("/");
            assert uriComponents.length == 6 : "Invalid uri for set replica placement request";
            String serviceName = uriComponents[4];

            // Parse active names from the body
            // example: `{"NODES" : ["AR0", "AR2", "AR3"]}`
            // example: `{"NODES" : ["AR0", "AR2", "AR3"], "COORDINATOR": "AR0"}`
            String contentBody = content.content().toString(StandardCharsets.ISO_8859_1);
            Set<String> nodeIds = new HashSet<>();
            String coordinatorId = null;
            try {
                JSONObject contentJson = new JSONObject(contentBody);
                JSONArray nodeIdArray = contentJson.getJSONArray("NODES");
                for (int i = 0; i < nodeIdArray.length(); i++) {
                    String nodeId = nodeIdArray.getString(i);
                    nodeIds.add(nodeId);
                }
                coordinatorId = contentJson.has("COORDINATOR") ?
                        contentJson.getString("COORDINATOR") : null;
            } catch (JSONException e) {
                return null;
            }

            return new SetReplicaPlacementRequest(
                    sender, serviceName, nodeIds, coordinatorId);
        }

        private GetReplicaPlacementRequest parseGetReplicaPlacementRequest(InetSocketAddress sender,
                                                                           HttpRequest request,
                                                                           HttpContent content) {
            assert sender != null;
            assert request != null;
            assert content != null;

            // Parse service name in the URI
            // example: /api/v2/services/{name}/placement
            String[] uriComponents = request.uri().split("/");
            assert uriComponents.length == 6 : "Invalid uri for get replica placement request";
            String serviceName = uriComponents[4];

            return new GetReplicaPlacementRequest(sender, serviceName);
        }

        private void parseAndHandleHttpSetCoordinatorNodeRequest(ChannelHandlerContext ctx,
                                                                 InetSocketAddress senderAddress,
                                                                 HttpRequest httpRequest,
                                                                 HttpContent httpContent) {
            // Example of the expected payload: {"newCoordinatorNodeId": "AR0"}
            String[] uriComponents = httpRequest.uri().split("/");
            assert uriComponents.length == 6 : "Invalid uri for set coordinator node request";
            String serviceName = uriComponents[4];

            String contentBody = httpContent.content().toString(StandardCharsets.ISO_8859_1);
            final String newCoordinatorNodeId;
            try {
                JSONObject contentJson = new JSONObject(contentBody);
                newCoordinatorNodeId = contentJson.getString("newCoordinatorNodeId");
            } catch (JSONException e) {
                this.writeBadRequestResponse(
                        ctx, "Invalid format for set coordinator node request, " +
                                "expecting `newCoordinatorNodeId` inside the json payload.");
                return;
            }

            if (newCoordinatorNodeId == null || newCoordinatorNodeId.trim().isEmpty()) {
                this.writeBadRequestResponse(
                        ctx, "Invalid format for set coordinator node request, " +
                                "expecting `newCoordinatorNodeId` inside the json payload.");
                return;
            }

            SetCoordinatorNodeRequest<String> request = new SetCoordinatorNodeRequest<>(
                    senderAddress, serviceName, rcNodeId, newCoordinatorNodeId);
            this.rcFunctions.sendRequest(request, response -> {
                assert response instanceof ClientReconfigurationPacket :
                        "Unexpected response type from Reconfigurator: " +
                                response.getClass().getSimpleName();
                ClientReconfigurationPacket crp = (ClientReconfigurationPacket) response;
                this.writeResponse(crp, ctx);
                return null;
            });
        }

        // POST /api/v2/services/{name} -- create a service. Optional JSON body
        // {"initial_state": "..."}. Mirrors the legacy GET /?type=CREATE.
        private void handleHttpCreateService(ChannelHandlerContext ctx, String name,
                                             HttpContent httpContent) {
            String initialState = null;
            String body = httpContent.content().toString(StandardCharsets.UTF_8);
            if (body != null && !body.trim().isEmpty()) {
                try {
                    JSONObject j = new JSONObject(body);
                    initialState = j.has(HTTPKeys.INITIAL_STATE.label)
                            ? j.getString(HTTPKeys.INITIAL_STATE.label)
                            : (j.has("initial_state") ? j.getString("initial_state") : null);
                } catch (JSONException e) {
                    this.writeBadRequestResponse(ctx, "Invalid JSON body: " + e.getMessage());
                    return;
                }
            }
            try {
                ClientReconfigurationPacket req = buildClientReconfigurationPacket(
                        PacketType.CREATE_SERVICE_NAME, name, initialState, ctx.channel());
                ClientReconfigurationPacket resp =
                        (ClientReconfigurationPacket) this.rcFunctions.sendRequest(req);
                this.writeCrpResponse(resp, ctx,
                        HttpResponseStatus.CREATED, HttpResponseStatus.CONFLICT);
            } catch (HTTPException | JSONException e) {
                this.writeBadRequestResponse(ctx, e.getMessage());
            }
        }

        // DELETE /api/v2/services/{name} -- destroy a service. Mirrors GET /?type=DELETE.
        private void handleHttpDestroyService(ChannelHandlerContext ctx, String name) {
            try {
                ClientReconfigurationPacket req = buildClientReconfigurationPacket(
                        PacketType.DELETE_SERVICE_NAME, name, null, ctx.channel());
                ClientReconfigurationPacket resp =
                        (ClientReconfigurationPacket) this.rcFunctions.sendRequest(req);
                this.writeCrpResponse(resp, ctx,
                        HttpResponseStatus.OK, HttpResponseStatus.NOT_FOUND);
            } catch (HTTPException | JSONException e) {
                this.writeBadRequestResponse(ctx, e.getMessage());
            }
        }

        // GET /api/v2/services/{name} -- service info (its active replicas). For the
        // richer per-node view use GET /api/v2/services/{name}/placement.
        private void handleHttpGetService(ChannelHandlerContext ctx, String name) {
            try {
                ClientReconfigurationPacket req = buildClientReconfigurationPacket(
                        PacketType.REQUEST_ACTIVE_REPLICAS, name, null, ctx.channel());
                ClientReconfigurationPacket resp =
                        (ClientReconfigurationPacket) this.rcFunctions.sendRequest(req);
                this.writeCrpResponse(resp, ctx,
                        HttpResponseStatus.OK, HttpResponseStatus.NOT_FOUND);
            } catch (HTTPException | JSONException e) {
                this.writeBadRequestResponse(ctx, e.getMessage());
            }
        }

        // POST /api/v2/nodes -- add an active replica. Body: {"id","host","port"}.
        // Mirrors the legacy GET /?type=CHANGE_ACTIVES add.
        private void handleHttpAddNode(ChannelHandlerContext ctx, HttpContent httpContent) {
            String id;
            String host;
            int port;
            try {
                String body = httpContent.content().toString(StandardCharsets.UTF_8);
                JSONObject in = new JSONObject(body == null ? "{}" : body);
                id = in.getString("id");
                host = in.getString("host");
                port = in.getInt("port");
            } catch (JSONException e) {
                this.writeBadRequestResponse(
                        ctx, "POST /api/v2/nodes expects JSON {\"id\",\"host\",\"port\"}.");
                return;
            }
            try {
                JSONObject q = new JSONObject()
                        .put("add_id", id).put("add_host", host).put("add_port", port);
                ReconfiguratorRequest req = toServerReconfigurationRequest(
                        q, ctx.channel(),
                        PacketType.RECONFIGURE_ACTIVE_NODE_CONFIG, id, this.rcNodeId);
                boolean accepted = this.rcFunctions.submitServerReconfiguration(req);
                this.writeJsonResponse("{\"accepted\":" + accepted + "}",
                        accepted ? HttpResponseStatus.ACCEPTED
                                : HttpResponseStatus.INTERNAL_SERVER_ERROR, ctx);
            } catch (HTTPException | JSONException e) {
                this.writeBadRequestResponse(ctx, e.getMessage());
            }
        }

        // DELETE /api/v2/nodes/{id} -- remove an active replica. Mirrors the legacy
        // GET /?type=CHANGE_ACTIVES remove.
        private void handleHttpRemoveNode(ChannelHandlerContext ctx, String id) {
            try {
                JSONObject q = new JSONObject().put("del_id", id);
                ReconfiguratorRequest req = toServerReconfigurationRequest(
                        q, ctx.channel(),
                        PacketType.RECONFIGURE_ACTIVE_NODE_CONFIG, id, this.rcNodeId);
                boolean accepted = this.rcFunctions.submitServerReconfiguration(req);
                this.writeJsonResponse("{\"accepted\":" + accepted + "}",
                        accepted ? HttpResponseStatus.ACCEPTED
                                : HttpResponseStatus.INTERNAL_SERVER_ERROR, ctx);
            } catch (HTTPException | JSONException e) {
                this.writeBadRequestResponse(ctx, e.getMessage());
            }
        }

        // Write a ClientReconfigurationPacket response as JSON, mapping success to
        // successStatus and a failed packet to failureStatus.
        private void writeCrpResponse(ClientReconfigurationPacket crp,
                                      ChannelHandlerContext ctx,
                                      HttpResponseStatus successStatus,
                                      HttpResponseStatus failureStatus) {
            if (crp == null) {
                this.writeJsonResponse(
                        "{\"FAILED\":true}", HttpResponseStatus.INTERNAL_SERVER_ERROR, ctx);
                return;
            }
            this.writeJsonResponse(
                    crp.toString(), crp.isFailed() ? failureStatus : successStatus, ctx);
        }

        private static final Pattern INFERENCE_PATTERN =
                Pattern.compile("^/api/v2/services/([a-zA-Z0-9_-]+)/inference$");

        private void handleHttpInference(ChannelHandlerContext ctx, HttpMethod method,
                                         String serviceName, String body) {
            try {
                if (HttpMethod.POST.equals(method)) {
                    this.writeJsonResponse(
                            this.rcFunctions.startServiceInference(serviceName, body),
                            HttpResponseStatus.ACCEPTED, ctx);
                } else if (HttpMethod.GET.equals(method)) {
                    String status = this.rcFunctions.getServiceInferenceJson(serviceName);
                    if (status == null) {
                        this.writeJsonResponse(inferenceError("no inference was run for "
                                + serviceName), HttpResponseStatus.NOT_FOUND, ctx);
                    } else {
                        this.writeJsonResponse(status, ctx);
                    }
                } else {
                    this.writeJsonResponse(inferenceError("use GET or POST"),
                            HttpResponseStatus.METHOD_NOT_ALLOWED, ctx);
                }
            } catch (IllegalArgumentException e) {
                this.writeJsonResponse(inferenceError(e.getMessage()), BAD_REQUEST, ctx);
            } catch (IllegalStateException e) {
                this.writeJsonResponse(
                        inferenceError(e.getMessage()), HttpResponseStatus.CONFLICT, ctx);
            }
        }

        private static String inferenceError(String message) {
            try {
                return new JSONObject().put("error", String.valueOf(message)).toString();
            } catch (JSONException e) {
                return "{}";
            }
        }

        private void writeBadRequestResponse(ChannelHandlerContext ctx, String errMessage) {
            HttpResponse httpResponse = new DefaultFullHttpResponse(
                    HTTP_1_1,
                    BAD_REQUEST,
                    Unpooled.copiedBuffer(errMessage.getBytes(StandardCharsets.UTF_8)));
            httpResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_PLAIN);
            httpResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, errMessage.length());
            ctx.write(httpResponse);
            ctx.flush();
        }

        // Write a raw JSON string as a 200 application/json response (CORS headers
        // are added by the pipeline's CorsHandler). Used by the geo-demand route.
        private void writeJsonResponse(String json, ChannelHandlerContext ctx) {
            this.writeJsonResponse(json, OK, ctx);
        }

        // Same, with an explicit status (201/202/404/409/... for the RESTful routes).
        private void writeJsonResponse(String json, HttpResponseStatus status,
                                       ChannelHandlerContext ctx) {
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            FullHttpResponse httpResponse = new DefaultFullHttpResponse(
                    HTTP_1_1, status, Unpooled.copiedBuffer(body));
            httpResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON);
            httpResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, body.length);
            ctx.write(httpResponse);
            ctx.flush();
        }

        private void writeResponse(ClientReconfigurationPacket response,
                                   ChannelHandlerContext ctx) {
            // TODO: convert ClientReconfigurationPacket into HttpResponse
            FullHttpResponse httpResponse = new DefaultFullHttpResponse(
                    HTTP_1_1,
                    response.isFailed()
                            ? HttpResponseStatus.INTERNAL_SERVER_ERROR
                            : HttpResponseStatus.OK,
                    Unpooled.copiedBuffer(response.toString().getBytes(StandardCharsets.UTF_8)));
            httpResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_PLAIN);
            httpResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH,
                    httpResponse.content().readableBytes());
            ctx.write(httpResponse);
            ctx.flush();
        }

        private boolean writeResponse(HttpObject currentObj,
                                      ChannelHandlerContext ctx) {
            // Decide whether to close the connection or not.
            boolean keepAlive = HttpUtil.isKeepAlive(request);
            // Build the response object.
            FullHttpResponse response = new DefaultFullHttpResponse(HTTP_1_1,
                    currentObj.decoderResult().isSuccess() ? OK : BAD_REQUEST,
                    Unpooled.copiedBuffer(buf.toString(), CharsetUtil.UTF_8));

            response.headers().set(HttpHeaderNames.CONTENT_TYPE,
                    "text/plain; charset=UTF-8");

            if (keepAlive) {
                // Add 'Content-Length' header only for a keep-alive connection.
                response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH,
                        response.content().readableBytes());
                // Add keep alive header as per:
                // -
                // http://www.w3.org/Protocols/HTTP/1.1/draft-ietf-http-v11-spec-01.html#Connection
                response.headers().set(HttpHeaderNames.CONNECTION,
                        HttpHeaderValues.KEEP_ALIVE);
            }

            // Encode the cookie.
            String cookieString = request.headers().get(HttpHeaderNames.COOKIE);
            if (cookieString != null) {
                Set<Cookie> cookies = ServerCookieDecoder.STRICT
                        .decode(cookieString);
                if (!cookies.isEmpty()) {
                    // Reset the cookies if necessary.
                    for (Cookie cookie : cookies) {
                        response.headers().add(HttpHeaderNames.SET_COOKIE,
                                ServerCookieEncoder.STRICT.encode(cookie));
                    }
                }
            } else {
                // Browser sent no cookie. Add some.
                response.headers().add(HttpHeaderNames.SET_COOKIE,
                        ServerCookieEncoder.STRICT.encode("key1", "value1"));
                response.headers().add(HttpHeaderNames.SET_COOKIE,
                        ServerCookieEncoder.STRICT.encode("key2", "value2"));
            }

            // Write the response.
            ctx.write(response);

            return keepAlive;
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            cause.printStackTrace();
            ctx.close();
        }
    }

    /**
     * @param args
     * @throws CertificateException
     * @throws SSLException
     * @throws InterruptedException
     */
    public static void main(String[] args) throws CertificateException,
            SSLException, InterruptedException {
        new HttpReconfigurator(null, new InetSocketAddress(8080), false);
    }

}
