package edu.umass.cs.xdn;

import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.utils.Config;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.ServerChannel;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollChannelOption;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.epoll.EpollSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Selects the Netty transport used by the ActiveReplica's HTTP frontend and the container
 * forwarder: the JDK NIO transport by default, or the native epoll transport when {@code
 * HTTP_AR_EPOLL=true}, which also enables per-socket {@code SO_BUSY_POLL} when {@code
 * HTTP_AR_BUSY_POLL_US>0}. Both knobs are read from the gigapaxos properties file.
 */
public final class XdnNettyTransport {

  private static final Logger logger = Logger.getLogger(XdnNettyTransport.class.getName());

  private static final boolean USE_EPOLL;
  private static final int BUSY_POLL_US;

  static {
    boolean wantEpoll = Config.getGlobalBoolean(ReconfigurationConfig.RC.HTTP_AR_EPOLL);
    int busyPollUs = Config.getGlobalInt(ReconfigurationConfig.RC.HTTP_AR_BUSY_POLL_US);
    boolean epollOk = wantEpoll && Epoll.isAvailable();
    if (wantEpoll && !epollOk) {
      logger.log(
          Level.WARNING,
          "HTTP_AR_EPOLL requested but native epoll is unavailable, using NIO: {0}",
          String.valueOf(Epoll.unavailabilityCause()));
    }
    USE_EPOLL = epollOk;
    BUSY_POLL_US = epollOk ? Math.max(0, busyPollUs) : 0;
    logger.log(
        Level.INFO,
        "Netty transport: {0}, SO_BUSY_POLL={1}us",
        new Object[] {USE_EPOLL ? "epoll" : "nio", BUSY_POLL_US});
  }

  private XdnNettyTransport() {}

  public static boolean isEpoll() {
    return USE_EPOLL;
  }

  public static int busyPollMicros() {
    return BUSY_POLL_US;
  }

  /** Event loop group of the selected transport; {@code nThreads<=0} means Netty's default. */
  public static EventLoopGroup newEventLoopGroup(int nThreads) {
    int n = Math.max(0, nThreads);
    return USE_EPOLL ? new EpollEventLoopGroup(n) : new NioEventLoopGroup(n);
  }

  public static Class<? extends ServerChannel> serverChannelClass() {
    return USE_EPOLL ? EpollServerSocketChannel.class : NioServerSocketChannel.class;
  }

  public static Class<? extends Channel> socketChannelClass() {
    return USE_EPOLL ? EpollSocketChannel.class : NioSocketChannel.class;
  }

  /** Applies SO_BUSY_POLL to the sockets accepted by a server bootstrap, when enabled. */
  public static ServerBootstrap applyBusyPoll(ServerBootstrap b) {
    if (BUSY_POLL_US > 0) {
      b.childOption(EpollChannelOption.SO_BUSY_POLL, BUSY_POLL_US);
    }
    return b;
  }

  /** Applies SO_BUSY_POLL to the sockets opened by a client bootstrap, when enabled. */
  public static Bootstrap applyBusyPoll(Bootstrap b) {
    if (BUSY_POLL_US > 0) {
      b.option(EpollChannelOption.SO_BUSY_POLL, BUSY_POLL_US);
    }
    return b;
  }
}
