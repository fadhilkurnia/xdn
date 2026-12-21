package edu.umass.cs.xdn.request;

import static org.junit.jupiter.api.Assertions.*;

import edu.umass.cs.clientcentric.VectorTimestamp;
import edu.umass.cs.gigapaxos.interfaces.ClientRequest;
import edu.umass.cs.gigapaxos.interfaces.Replicable;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.nio.interfaces.Geolocation;
import edu.umass.cs.reconfiguration.reconfigurationutils.RequestParseException;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.XdnGigapaxosApp;
import edu.umass.cs.xdn.interfaces.behavior.RequestBehaviorType;
import edu.umass.cs.xdn.proto.XdnHttpRequestProto;
import edu.umass.cs.xdn.service.RequestMatcher;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.*;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfEnvironmentVariable;

public class XdnHttpRequestTest {

  @Test
  public void testHttpRequestId_Random() {
    HttpRequest request = XdnHttpRequestTest.helpCreateDummyHttpRequest();
    HttpContent content = XdnHttpRequestTest.helpCreateDummyHttpContent(128);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNotEquals(httpRequest.getRequestID(), 0);
    assertNotNull(request.headers().get("XDN-Request-ID"));
    assertEquals(
        Long.parseLong(request.headers().get("XDN-Request-ID")), httpRequest.getRequestID());
  }

  @Test
  public void testHttpRequestId_InferHeaderETag() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    String specifiedId = "specified-etag-id";
    request.headers().add(HttpHeaderNames.ETAG, specifiedId);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);

    long expectedInferredId = Objects.hashCode(specifiedId);
    assertEquals(httpRequest.getRequestID(), expectedInferredId);
    assertNotNull(request.headers().get("XDN-Request-ID"));
    assertEquals(Long.parseLong(request.headers().get("XDN-Request-ID")), expectedInferredId);
  }

  @Test
  public void testHttpRequestId_InferHeaderXRequestId() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    String specifiedId = "specified-request-id";
    request.headers().add("X-Request-ID", specifiedId);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);

    long expectedInferredId = Objects.hashCode(specifiedId);
    assertEquals(httpRequest.getRequestID(), expectedInferredId);
    assertNotNull(request.headers().get("XDN-Request-ID"));
    assertEquals(Long.parseLong(request.headers().get("XDN-Request-ID")), expectedInferredId);
  }

  @Test
  public void testHttpRequestId_InferHeaderXdnRequestId() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    String specifiedId = "specified-request-id";
    long expectedInferredId = Objects.hashCode(specifiedId);
    request.headers().add("XDN-Request-ID", expectedInferredId);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);

    assertEquals(httpRequest.getRequestID(), expectedInferredId);
    assertNotNull(request.headers().get("XDN-Request-ID"));
    assertEquals(Long.parseLong(request.headers().get("XDN-Request-ID")), expectedInferredId);
  }

  @Test
  public void testHttpRequestServiceName_InferHeaderXdn() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(16);

    String specifiedServiceName = "dummyServiceName";
    request.headers().remove("XDN");
    request.headers().set("XDN", specifiedServiceName);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);

    assertEquals(httpRequest.getServiceName(), specifiedServiceName);
  }

  @Test
  public void testHttpRequestServiceName_InferQueryParam() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/?_xdnsvc=myservice");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals("myservice", httpRequest.getServiceName());
  }

  @Test
  public void testHttpRequestServiceName_QueryParamBeatsXdnHeader() {
    // Query param should win over a stale XDN header, so a user switches services
    // by clicking a fresh link.
    HttpRequest request = helpCreateQueryParamHttpRequest("/?_xdnsvc=fromQuery");
    request.headers().set("XDN", "fromHeader");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals("fromQuery", httpRequest.getServiceName());
  }

  @Test
  public void testHttpRequestServiceName_InferCookie() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("Cookie", "XDN=fromCookie");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals("fromCookie", httpRequest.getServiceName());
  }

  @Test
  public void testHttpRequestServiceName_HeaderBeatsCookie() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("XDN", "fromHeader");
    request.headers().set("Cookie", "XDN=fromCookie");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals("fromHeader", httpRequest.getServiceName());
  }

  @Test
  public void testHttpRequestServiceName_CookieBeatsHostSubdomain() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("Cookie", "XDN=fromCookie");
    request.headers().set(HttpHeaderNames.HOST, "fromHost.xdn.io");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals("fromCookie", httpRequest.getServiceName());
  }

  @Test
  public void testHttpRequestServiceName_CookieAlongsideTimestampCookie() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("Cookie", "XDN-CC-TS-R=foo=bar; XDN=fromCookie; XDN-CC-TS-W=baz=qux");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals("fromCookie", httpRequest.getServiceName());
  }

  @Test
  public void testNormalizesServiceNameIntoXdnHeader_FromQueryParam() {
    // Critical: after construction, the XDN header must carry the service name,
    // so the request survives serialization/deserialization on Paxos followers.
    HttpRequest request = helpCreateQueryParamHttpRequest("/?_xdnsvc=bookcatalog");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("bookcatalog", request.headers().get("XDN"));
  }

  @Test
  public void testNormalizesServiceNameIntoXdnHeader_FromCookie() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("Cookie", "XDN=fromCookie");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("fromCookie", request.headers().get("XDN"));
  }

  @Test
  public void testNormalizesServiceNameIntoXdnHeader_FromHostSubdomain() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set(HttpHeaderNames.HOST, "fromHost.xdn.io");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("fromHost", request.headers().get("XDN"));
  }

  @Test
  public void testSurvivesSerializationRoundTrip_FromQueryParam() {
    // Regression: batched requests named via _xdnsvc must round-trip through
    // XdnHttpRequest.toBytes() -> createFromString() without losing their name.
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books?_xdnsvc=bookcatalog");
    HttpContent content = helpCreateDummyHttpContent(32);
    XdnHttpRequest original = new XdnHttpRequest(request, content);
    String encoded = original.toString();
    XdnHttpRequest decoded = XdnHttpRequest.createFromString(encoded);
    assertNotNull(decoded);
    assertEquals("bookcatalog", decoded.getServiceName());
    // URI still stripped; container won't see _xdnsvc on the follower either.
    assertEquals("/api/books", decoded.getHttpRequest().uri());
  }

  @Test
  public void testStripXdnReservedQueryParams_OnlyXdnsvc() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books?_xdnsvc=foo");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("/api/books", request.uri());
  }

  @Test
  public void testStripXdnReservedQueryParams_KeepsOtherParams() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books?_xdnsvc=foo&page=2");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("/api/books?page=2", request.uri());
  }

  @Test
  public void testStripXdnReservedQueryParams_XdnsvcAfterOtherParams() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books?page=2&_xdnsvc=foo");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("/api/books?page=2", request.uri());
  }

  @Test
  public void testStripXdnReservedQueryParams_NoXdnParamUnchanged() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books?page=2");
    request.headers().set("XDN", "foo"); // needed for service-name inference
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("/api/books?page=2", request.uri());
  }

  @Test
  public void testStripXdnReservedQueryParams_NoQueryStringUnchanged() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books");
    request.headers().set("XDN", "foo");
    HttpContent content = helpCreateDummyHttpContent(16);
    new XdnHttpRequest(request, content);
    assertEquals("/api/books", request.uri());
  }

  @Test
  public void testHasXdnBrowserSignal() {
    // Query param present
    HttpRequest r1 = helpCreateQueryParamHttpRequest("/?_xdnsvc=foo");
    assertTrue(XdnHttpRequest.hasXdnBrowserSignal(r1));

    // XDN cookie present
    HttpRequest r2 = helpCreateQueryParamHttpRequest("/");
    r2.headers().set("Cookie", "XDN=foo");
    assertTrue(XdnHttpRequest.hasXdnBrowserSignal(r2));

    // Only header — not a browser signal
    HttpRequest r3 = helpCreateQueryParamHttpRequest("/");
    r3.headers().set("XDN", "foo");
    assertFalse(XdnHttpRequest.hasXdnBrowserSignal(r3));

    // Only Host subdomain — not a browser signal
    HttpRequest r4 = helpCreateQueryParamHttpRequest("/");
    r4.headers().set(HttpHeaderNames.HOST, "foo.xdnapp.com");
    assertFalse(XdnHttpRequest.hasXdnBrowserSignal(r4));

    // Neither
    HttpRequest r5 = helpCreateQueryParamHttpRequest("/");
    assertFalse(XdnHttpRequest.hasXdnBrowserSignal(r5));

    // Timestamp cookies present but no XDN cookie
    HttpRequest r6 = helpCreateQueryParamHttpRequest("/");
    r6.headers().set("Cookie", "XDN-CC-TS-R=foo=bar");
    assertFalse(XdnHttpRequest.hasXdnBrowserSignal(r6));
  }

  @Test
  public void testMaybeAddXdnCookieToResponse_SetsCookieWhenFromQueryParam() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/api/books?_xdnsvc=foo");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest xdnRequest = new XdnHttpRequest(request, content);

    HttpResponse response =
        new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.EMPTY_BUFFER);
    xdnRequest.maybeAddXdnCookieToResponse(response);

    List<String> setCookies = response.headers().getAll("Set-Cookie");
    assertEquals(1, setCookies.size());
    assertTrue(
        setCookies.get(0).startsWith("XDN=foo"), "expected Set-Cookie to start with XDN=foo");
    assertTrue(setCookies.get(0).contains("Path=/"), "expected Set-Cookie to contain Path=/");
  }

  @Test
  public void testMaybeAddXdnCookieToResponse_NoCookieWhenFromHeader() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("XDN", "foo");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest xdnRequest = new XdnHttpRequest(request, content);

    HttpResponse response =
        new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.EMPTY_BUFFER);
    xdnRequest.maybeAddXdnCookieToResponse(response);

    assertTrue(response.headers().getAll("Set-Cookie").isEmpty());
  }

  @Test
  public void testMaybeAddXdnCookieToResponse_NoCookieWhenFromCookie() {
    HttpRequest request = helpCreateQueryParamHttpRequest("/");
    request.headers().set("Cookie", "XDN=foo");
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest xdnRequest = new XdnHttpRequest(request, content);

    HttpResponse response =
        new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.EMPTY_BUFFER);
    xdnRequest.maybeAddXdnCookieToResponse(response);

    assertTrue(response.headers().getAll("Set-Cookie").isEmpty());
  }

  @Test
  public void testHttpRequestServiceName_InferHeaderHost() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(16);

    String specifiedServiceName = "dummyServiceName1";
    String hostName = String.format("%s.xdn.io", specifiedServiceName);
    request.headers().remove("XDN");
    request.headers().remove(HttpHeaderNames.HOST);
    request.headers().set(HttpHeaderNames.HOST, hostName);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertEquals(httpRequest.getServiceName(), specifiedServiceName);

    specifiedServiceName = "dummyServiceName2";
    hostName = String.format("%s.xdnapp.com", specifiedServiceName);
    request.headers().remove("XDN");
    request.headers().remove(HttpHeaderNames.HOST);
    request.headers().set(HttpHeaderNames.HOST, hostName);
    httpRequest = new XdnHttpRequest(request, content);
    assertEquals(httpRequest.getServiceName(), specifiedServiceName);
  }

  @Test
  public void testRequestSerialization() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    String encodedRequest = httpRequest.toString();
    assertNotNull(encodedRequest);
    assertEquals(encodedRequest, new String(httpRequest.toBytes(), StandardCharsets.ISO_8859_1));
    assertEquals(
        XdnRequest.getQuickPacketTypeFromEncodedPacket(encodedRequest),
        XdnRequestType.XDN_SERVICE_HTTP_REQUEST);
  }

  @Test
  public void testParseRequestIdQuickly() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    String encoded = httpRequest.toString();

    Long quickId = XdnHttpRequest.parseRequestIdQuickly(encoded);
    assertNotNull(quickId);
    assertEquals(httpRequest.getRequestID(), quickId);
  }

  @Test
  public void testParseRequestIdQuicklyMalformed() {
    assertNull(XdnHttpRequest.parseRequestIdQuickly("bad"));
  }

  @Test
  public void testDoesHasResponseAndParseHttpResponse_True() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(32);
    XdnHttpRequest xdnRequest = new XdnHttpRequest(request, content);

    HttpResponse response =
        new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1,
            HttpResponseStatus.OK,
            Unpooled.wrappedBuffer("hello".getBytes(StandardCharsets.UTF_8)));
    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain");
    response.headers().set(HttpHeaderNames.CONTENT_LENGTH, 5);
    xdnRequest.setHttpResponse(response);

    // The default wire form strips the locally-computed response (see
    // XdnHttpRequest#toBytes); only the explicit toBytes(true) opt-in carries it.
    assertFalse(XdnHttpRequest.doesHasResponse(xdnRequest.toString()));

    String encoded = new String(xdnRequest.toBytes(true), StandardCharsets.ISO_8859_1);
    assertTrue(XdnHttpRequest.doesHasResponse(encoded));

    HttpResponse decodedResponse = XdnHttpRequest.parseHttpResponse(encoded);
    assertNotNull(decodedResponse);
    assertEquals(
        decodedResponse.getClass().getSimpleName(), DefaultFullHttpResponse.class.getSimpleName());
    assertEquals(HttpResponseStatus.OK, decodedResponse.status());
    assertEquals("text/plain", decodedResponse.headers().get(HttpHeaderNames.CONTENT_TYPE));
    assertEquals("5", decodedResponse.headers().get(HttpHeaderNames.CONTENT_LENGTH));
    assertEquals(
        "hello",
        ((DefaultFullHttpResponse) decodedResponse).content().toString(StandardCharsets.UTF_8));
  }

  @Test
  public void testDoesHasResponseAndParseHttpResponse_False() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(16);
    XdnHttpRequest xdnRequest = new XdnHttpRequest(request, content);

    String encoded = xdnRequest.toString();
    assertFalse(XdnHttpRequest.doesHasResponse(encoded));
    assertNull(XdnHttpRequest.parseHttpResponse(encoded));
  }

  @Test
  public void testRequestSerializationDeserialization() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    String encoded = httpRequest.toString();

    XdnHttpRequest decodedHttpRequest = XdnHttpRequest.createFromString(encoded);
    assertNotNull(decodedHttpRequest);
    assertEquals(decodedHttpRequest, httpRequest);
    assertEquals(decodedHttpRequest.getRequestID(), httpRequest.getRequestID());
  }

  @Test
  public void testRequestSerializationDeserialization_AppRequestParser()
      throws RequestParseException {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);

    // serialize the request
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    String encoded = httpRequest.toString();

    // This test only uses XdnGigapaxosApp as an AppRequestParser, but its constructor eagerly
    // builds the configured state-diff recorder. The default (FUSELOG) needs the native
    // /usr/local/bin/fuselog binary, absent in CI; pin RSYNC so the parser-only construction works
    // without it (rsync is present on the runners, and this test never uses the recorder).
    Config.register(new String[] {"XDN_PB_STATEDIFF_RECORDER_TYPE=RSYNC"});
    String[] args = {"AR0"};
    Replicable app = new XdnGigapaxosApp(args);
    assertFalse(app.getRequestTypes().isEmpty());

    // parse/deserialize the request
    Request decodedRequest = app.getRequest(encoded);

    // check the equality
    assertInstanceOf(XdnHttpRequest.class, decodedRequest);
    assertInstanceOf(ClientRequest.class, decodedRequest);
    assertEquals(decodedRequest, httpRequest);
    assertEquals(decodedRequest.getRequestType(), httpRequest.getRequestType());
    assertEquals(((ClientRequest) decodedRequest).getRequestID(), httpRequest.getRequestID());
  }

  @Test
  @DisabledIfEnvironmentVariable(named = "RUNNER_ENVIRONMENT", matches = "github-hosted")
  public void testBenchmarkAgainstJsonEncoding_Serialization() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(1024);

    final int repetitions = 1000000;
    XdnHttpRequest protobufHttpRequest = new XdnHttpRequest(request, content);
    XdnJsonHttpRequest jsonHttpRequest =
        new XdnJsonHttpRequest("dummyServiceName", request, content);

    int byteLenProtobuf = 0;
    long startTime = System.nanoTime();
    for (int i = 0; i < repetitions; i++) {
      String encodedProtobuf = protobufHttpRequest.toString();
      byteLenProtobuf = encodedProtobuf.length();
    }
    long estimatedTimeProtobuf = (System.nanoTime() - startTime) / repetitions;

    int byteLenJson = 0;
    startTime = System.nanoTime();
    for (int i = 0; i < repetitions; i++) {
      String encodedJson = jsonHttpRequest.toString();
      byteLenJson = encodedJson.length();
    }
    long estimatedTimeJson = (System.nanoTime() - startTime) / repetitions;

    System.out.println("-----------");
    System.out.println(">>> estimated time (protobuf) : " + estimatedTimeProtobuf + " ns");
    System.out.println(">>> estimated time (json)     : " + estimatedTimeJson + " ns");
    System.out.println("-----------");
    System.out.println(">>> encoded size (protobuf)   : " + byteLenProtobuf + " bytes");
    System.out.println(">>> encoded size (json)       : " + byteLenJson + " bytes");

    assertTrue(byteLenProtobuf <= byteLenJson);
    assertTrue(estimatedTimeProtobuf <= estimatedTimeJson);
  }

  @Test
  @DisabledIfEnvironmentVariable(named = "RUNNER_ENVIRONMENT", matches = "github-hosted")
  public void testBenchmarkAgainstJsonEncoding_Deserialization() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(1024);

    final int repetitions = 1000000;
    XdnHttpRequest protobufHttpRequest = new XdnHttpRequest(request, content);
    String encodedProtobuf = protobufHttpRequest.toString();

    XdnJsonHttpRequest jsonHttpRequest =
        new XdnJsonHttpRequest("dummyServiceName", request, content);
    String encodedJson = jsonHttpRequest.toString();

    long startTime = System.nanoTime();
    boolean isNullProtobuf = false;
    for (int i = 0; i < repetitions; i++) {
      XdnHttpRequest decoded = XdnHttpRequest.createFromString(encodedProtobuf);
      isNullProtobuf = decoded == null;
    }
    long estimatedTimeProtobuf = (System.nanoTime() - startTime) / repetitions;

    startTime = System.nanoTime();
    boolean isNullJson = false;
    for (int i = 0; i < repetitions; i++) {
      XdnJsonHttpRequest decoded = XdnJsonHttpRequest.createFromString(encodedJson);
      isNullJson = decoded == null;
    }
    long estimatedTimeJson = (System.nanoTime() - startTime) / repetitions;

    System.out.println("-----------");
    System.out.println(">>> estimated time (protobuf) : " + estimatedTimeProtobuf + " ns");
    System.out.println(">>> estimated time (json)     : " + estimatedTimeJson + " ns");
    System.out.println("-----------");
    System.out.println(">>> is null? (protobuf)       : " + isNullProtobuf);
    System.out.println(">>> is null? (json)           : " + isNullJson);

    assertTrue(estimatedTimeProtobuf <= estimatedTimeJson);
    assertFalse(isNullProtobuf);
    assertFalse(isNullJson);
  }

  @Test
  public void testSetResponseTimestamp() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(256);
    HttpResponse response = this.helpCreateDummyHttpResponse();
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    httpRequest.setHttpResponse(response);

    // Test setting write timestamp
    String timestampType = "W";
    VectorTimestamp writeTimestamp =
        new VectorTimestamp(List.of(new String[] {"AR0", "AR1", "AR2"}));
    httpRequest.setLastTimestamp(timestampType, writeTimestamp);

    String observedCookie = httpRequest.getHttpResponse().headers().get("Set-Cookie");
    String expectedTimestampInsideCookieValue =
        String.format(
            "%s=%s", XdnHttpRequest.XDN_TIMESTAMP_COOKIE_PREFIX + timestampType, writeTimestamp);
    assertTrue(observedCookie.contains(expectedTimestampInsideCookieValue));

    // Test setting read timestamp
    timestampType = "R";
    VectorTimestamp readTimestamp =
        new VectorTimestamp(List.of(new String[] {"AR0", "AR1", "AR2"}));
    readTimestamp.updateNodeTimestamp("AR0", 100);
    httpRequest.setLastTimestamp(timestampType, readTimestamp);

    List<String> observedCookies = httpRequest.getHttpResponse().headers().getAll("Set-Cookie");
    expectedTimestampInsideCookieValue =
        String.format(
            "%s=%s", XdnHttpRequest.XDN_TIMESTAMP_COOKIE_PREFIX + timestampType, readTimestamp);
    boolean isExist = false;
    for (String s : observedCookies) {
      if (s.contains(expectedTimestampInsideCookieValue)) isExist = true;
    }
    assertTrue(isExist);
  }

  @Disabled("Disabled due to the ongoing development")
  @Test
  public void testGetRequestTimestamp() {
    throw new RuntimeException("unimplemented");
  }

  @Disabled("Disabled due to the ongoing development")
  @Test
  public void testBehavioralReadOnlyRequest() {
    throw new RuntimeException("unimplemented");
  }

  @Disabled("Disabled due to the ongoing development")
  @Test
  public void testBehavioralReadModifyWriteRequest() {
    throw new RuntimeException("unimplemented");
  }

  @Disabled("Disabled due to the ongoing development")
  @Test
  public void testBehavioralWriteOnlyRequest() {
    throw new RuntimeException("unimplemented");
  }

  @Test
  public void testClientGeolocation_Absent() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNull(httpRequest.getClientGeolocation());
  }

  @Test
  public void testClientGeolocation_CommaFormat() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "39.9526,-75.1652");
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNotNull(httpRequest.getClientGeolocation());
    assertEquals(39.9526, httpRequest.getClientGeolocation().latitude(), 1e-9);
    assertEquals(-75.1652, httpRequest.getClientGeolocation().longitude(), 1e-9);
  }

  @Test
  public void testClientGeolocation_SemicolonSpaceFormat() {
    // The eval latency proxy emits "lat; lon"; XdnHttpRequest normalizes it
    // to "lat,lon" before calling Geolocation.parse.
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "39.9526; -75.1652");
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNotNull(httpRequest.getClientGeolocation());
    assertEquals(39.9526, httpRequest.getClientGeolocation().latitude(), 1e-9);
    assertEquals(-75.1652, httpRequest.getClientGeolocation().longitude(), 1e-9);
  }

  @Test
  public void testClientGeolocation_Empty() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "");
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNull(httpRequest.getClientGeolocation());
  }

  @Test
  public void testClientGeolocation_MalformedNonNumeric() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "abc,def");
    // Must not throw; Geolocation.parse returns null on bad input.
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNull(httpRequest.getClientGeolocation());
  }

  @Test
  public void testClientGeolocation_MalformedOutOfRange() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "100,200");
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNull(httpRequest.getClientGeolocation());
  }

  @Test
  public void testClientGeolocation_MalformedWrongCardinality() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "42.0");
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, content);
    assertNull(httpRequest.getClientGeolocation());
  }

  @Test
  public void testClientGeolocation_HeaderSurvivesConstruction() {
    // The constructor must leave the raw header in place so followers that
    // deserialize the proto see it and re-parse into the same typed value.
    // Stripping happens later, at the forwarder boundary in XdnGigapaxosApp.
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "39.9526,-75.1652");
    new XdnHttpRequest(request, content);
    assertEquals("39.9526,-75.1652", request.headers().get("X-Client-Location"));
  }

  @Test
  public void testClientGeolocation_SurvivesProtoRoundTrip() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "39.9526,-75.1652");
    XdnHttpRequest original = new XdnHttpRequest(request, content);

    byte[] bytes = original.toBytes();
    XdnHttpRequest rehydrated =
        XdnHttpRequest.createFromString(new String(bytes, StandardCharsets.ISO_8859_1));

    assertNotNull(rehydrated);
    assertNotNull(rehydrated.getClientGeolocation());
    assertEquals(39.9526, rehydrated.getClientGeolocation().latitude(), 1e-9);
    assertEquals(-75.1652, rehydrated.getClientGeolocation().longitude(), 1e-9);
  }

  @Test
  public void testClientGeolocation_ProtoUsesTypedFieldNotHeader() throws Exception {
    // Direct gate on the wire-size win: the typed field must be populated,
    // and the raw X-Client-Location header must NOT appear in request_headers.
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    request.headers().add("X-Client-Location", "39.9526,-75.1652");
    XdnHttpRequest xdnReq = new XdnHttpRequest(request, content);

    byte[] bytes = xdnReq.toBytes();
    // Strip the 4-byte packet-type prefix that XdnHttpRequest prepends in toBytes().
    byte[] protoBytes = Arrays.copyOfRange(bytes, Integer.BYTES, bytes.length);
    XdnHttpRequestProto.XdnHttpRequest proto =
        XdnHttpRequestProto.XdnHttpRequest.parseFrom(protoBytes);

    assertTrue(proto.hasClientGeolocation());
    assertEquals(39.9526, proto.getClientGeolocation().getLatitude(), 1e-9);
    assertEquals(-75.1652, proto.getClientGeolocation().getLongitude(), 1e-9);

    for (XdnHttpRequestProto.XdnHttpRequest.Header h : proto.getRequestHeadersList()) {
      assertFalse(
          "X-Client-Location".equalsIgnoreCase(h.getName()),
          "X-Client-Location must not be carried in request_headers; found: " + h.getName());
    }
  }

  @Test
  public void testClientGeolocation_AbsentRoundTrip() throws Exception {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(64);
    XdnHttpRequest original = new XdnHttpRequest(request, content);

    byte[] bytes = original.toBytes();
    byte[] protoBytes = Arrays.copyOfRange(bytes, Integer.BYTES, bytes.length);
    XdnHttpRequestProto.XdnHttpRequest proto =
        XdnHttpRequestProto.XdnHttpRequest.parseFrom(protoBytes);
    assertFalse(proto.hasClientGeolocation());

    XdnHttpRequest rehydrated =
        XdnHttpRequest.createFromString(new String(bytes, StandardCharsets.ISO_8859_1));
    assertNotNull(rehydrated);
    assertNull(rehydrated.getClientGeolocation());
  }

  @Test
  public void testClientGeolocation_BackwardCompatHeaderFallback() {
    // Simulate an old-binary sender: proto has no client_geolocation field,
    // but carries X-Client-Location in request_headers. The new decode path
    // must still populate the typed value from the header.
    XdnHttpRequestProto.XdnHttpRequest proto =
        XdnHttpRequestProto.XdnHttpRequest.newBuilder()
            .setRequestId(12345L)
            .setProtocolVersion(XdnHttpRequestProto.XdnHttpRequest.HttpProtocolVersion.HTTP_1_1)
            .setRequestMethod(XdnHttpRequestProto.XdnHttpRequest.HttpMethod.GET)
            .setRequestUri("/")
            .addRequestHeaders(
                XdnHttpRequestProto.XdnHttpRequest.Header.newBuilder()
                    .setName("XDN")
                    .setValue("dummyServiceName")
                    .build())
            .addRequestHeaders(
                XdnHttpRequestProto.XdnHttpRequest.Header.newBuilder()
                    .setName("X-Client-Location")
                    .setValue("42.3736,-71.1097")
                    .build())
            .build();

    byte[] protoBytes = proto.toByteArray();
    byte[] packetTypePrefix = new byte[Integer.BYTES];
    java.nio.ByteBuffer.wrap(packetTypePrefix)
        .putInt(edu.umass.cs.xdn.request.XdnRequestType.XDN_SERVICE_HTTP_REQUEST.getInt());
    byte[] wire = new byte[Integer.BYTES + protoBytes.length];
    System.arraycopy(packetTypePrefix, 0, wire, 0, Integer.BYTES);
    System.arraycopy(protoBytes, 0, wire, Integer.BYTES, protoBytes.length);

    XdnHttpRequest rehydrated =
        XdnHttpRequest.createFromString(new String(wire, StandardCharsets.ISO_8859_1));
    assertNotNull(rehydrated);
    Geolocation geo = rehydrated.getClientGeolocation();
    assertNotNull(geo);
    assertEquals(42.3736, geo.latitude(), 1e-9);
    assertEquals(-71.1097, geo.longitude(), 1e-9);
  }

  @Test
  public void testIsWrite_LongestPrefixWins() {
    List<RequestMatcher> matchers =
        List.of(
            new RequestMatcher(null, "/", List.of("GET"), RequestBehaviorType.READ_ONLY),
            new RequestMatcher(null, "/", List.of("POST"), RequestBehaviorType.READ_MODIFY_WRITE),
            new RequestMatcher(null, "/search", List.of("POST"), RequestBehaviorType.READ_ONLY),
            new RequestMatcher(
                null, "/visit", List.of("GET"), RequestBehaviorType.READ_MODIFY_WRITE));

    assertFalse(helpIsWrite(HttpMethod.GET, "/books", matchers));
    assertTrue(helpIsWrite(HttpMethod.GET, "/visit", matchers));
    assertTrue(helpIsWrite(HttpMethod.POST, "/books", matchers));
    assertFalse(helpIsWrite(HttpMethod.POST, "/search", matchers));
    assertTrue(helpIsWrite(HttpMethod.DELETE, "/books", matchers)); // matches nothing
  }

  private static boolean helpIsWrite(HttpMethod method, String uri, List<RequestMatcher> matchers) {
    HttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, method, uri);
    request.headers().set("XDN", "dummyservice");
    XdnHttpRequest httpRequest = new XdnHttpRequest(request, helpCreateDummyHttpContent(8));
    httpRequest.setRequestMatchers(matchers);
    return httpRequest.isWrite();
  }

  private static HttpRequest helpCreateDummyHttpRequest() {
    String serviceName = "dummyServiceName";
    return new DefaultHttpRequest(
        HttpVersion.HTTP_1_1,
        HttpMethod.POST,
        "/?name=alice-book-catalog&qval=qwerty",
        new DefaultHttpHeaders()
            .add("header-1", "value-1")
            .add("header-1", "value-2")
            .add("header-1", "value-3")
            .add("header-a", "value-a")
            .add("header-b", "value-b")
            .add("Random-1", "a,b,c")
            .add("Random-2", "a:b:c")
            .add("XDN", serviceName)
            .add("Random-Char", "=,;:\"'`")
            .add("Content-Type", "multipart/mixed; boundary=gc0p4Jq0MYt08"));
  }

  // Minimal HTTP request for service-name inference tests. Caller controls
  // XDN header / Cookie / Host entirely; no default XDN header is set.
  private static HttpRequest helpCreateQueryParamHttpRequest(String uri) {
    return new DefaultHttpRequest(
        HttpVersion.HTTP_1_1, HttpMethod.GET, uri, new DefaultHttpHeaders());
  }

  private static HttpContent helpCreateDummyHttpContent(int contentLength) {
    String randomHttpBody = helpCreateRandomString(contentLength);
    return new DefaultHttpContent(
        Unpooled.copiedBuffer(randomHttpBody.getBytes(StandardCharsets.UTF_8)));
  }

  private HttpResponse helpCreateDummyHttpResponse() {
    String randomHttpBody = helpCreateRandomString(128);
    return new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1,
        HttpResponseStatus.OK,
        Unpooled.copiedBuffer(randomHttpBody.getBytes()));
  }

  private static String helpCreateRandomString(int length) {
    String AlphaNumericString = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvxyz0123456789";
    StringBuilder sb = new StringBuilder(length);
    for (int i = 0; i < length; ++i) {
      int ch = (int) (AlphaNumericString.length() * Math.random());
      sb.append(AlphaNumericString.charAt(ch));
    }
    return sb.toString();
  }

  public static XdnHttpRequest helpCreateDummyRequest() {
    HttpRequest request = helpCreateDummyHttpRequest();
    HttpContent content = helpCreateDummyHttpContent(128);
    return new XdnHttpRequest(request, content);
  }
}
