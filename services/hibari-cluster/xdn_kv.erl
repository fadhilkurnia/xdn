%%% xdn_kv: the uniform HTTP KV contract, served from INSIDE the Hibari node.
%%%
%%% Hibari speaks UBF/EBF/Thrift over TCP, not HTTP, so the usual pattern in
%%% services/*-http (a small Go shim beside the member) would mean writing a
%%% UBF client. Instead this module serves HTTP from inside the Hibari release
%%% and calls brick_simple directly. It stays honest in the way that matters
%%% for the measurement: it only ever talks to the CO-LOCATED node.
%%%
%%%   GET  /          -> 200 "ok hibari"   (XDN's entry-port gate)
%%%   PUT  /kv/{key}  -> brick_simple:set(tab1, Key, Body)
%%%   GET  /kv/{key}  -> brick_simple:get(tab1, Key), 404 on key_not_exist
%%%
%%% A raw gen_tcp loop rather than inets httpd: this is the same choice
%%% services/antidote-http made ("escript gen_tcp HTTP loop"), and it avoids
%%% inets' mod_* response-tuple semantics entirely. {packet, http_bin} lets
%%% the emulator parse the request line and headers.
%%%
%%% The listener comes up immediately and /kv/* answers 503 until the table is
%%% reachable: XDN's AR gates service registration on the entry port
%%% answering within 60 s, while brick bootstrap takes longer than that.
%%%
%%% NOTE: brick_simple is Hibari's CLIENT library and routes each operation to
%%% the brick that owns the key, so a write accepted here may be forwarded to
%%% the chain head on another node. That is Hibari's own behaviour, not shim
%%% routing.
-module(xdn_kv).
-export([start/1, accept_loop/1, handle/1]).

-define(TABLE, tab1).

start(Port) ->
    spawn(fun() -> listen(Port, 0) end),
    ok.

listen(_Port, N) when N > 600 ->
    error_logger:error_msg("xdn_kv: giving up binding listener~n");
listen(Port, N) ->
    case gen_tcp:listen(Port, [binary,
                               {packet, http_bin},
                               {active, false},
                               {reuseaddr, true},
                               {backlog, 256}]) of
        {ok, LSock} ->
            error_logger:info_msg("xdn_kv: listening on ~p~n", [Port]),
            accept_loop(LSock);
        {error, Reason} ->
            error_logger:warning_msg("xdn_kv: listen failed ~p~n", [Reason]),
            timer:sleep(1000),
            listen(Port, N + 1)
    end.

accept_loop(LSock) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            spawn(fun() -> handle(Sock) end),
            accept_loop(LSock);
        {error, _} ->
            timer:sleep(100),
            accept_loop(LSock)
    end.

%% One connection, MANY requests. Keep-alive is not a nicety here: XDN's HTTP
%% frontend holds a persistent connection to the container's entry port, and
%% the bandwidth profiler samples kernel tcp_info counters per connection on a
%% cadence. Answering "Connection: close" makes every request a fresh short
%% lived socket that opens and closes between two samples, so its bytes are
%% never observed -- the client edges came out ~1 KB instead of ~50 KB. This is
%% the same undercount the campaign's earlier "forwarder keep-alive fix"
%% addressed; a shim must not reintroduce it.
handle(Sock) ->
    case serve_one(Sock) of
        keep -> handle(Sock);
        _ -> catch gen_tcp:close(Sock)
    end.

serve_one(Sock) ->
    try
        inet:setopts(Sock, [{packet, http_bin}]),
        {Method, Path} = read_request(Sock),
        Len = read_headers(Sock, 0),
        Body = read_body(Sock, Len),
        {Code, Resp} = route(Method, strip_query(Path), Body),
        reply(Sock, Code, Resp),
        keep
    catch
        _:_ -> close
    end.

read_request(Sock) ->
    {ok, {http_request, Method, Uri, _Vsn}} = gen_tcp:recv(Sock, 0, 120000),
    Path = case Uri of
               {abs_path, P} -> P;
               {absoluteURI, _, _, _, P} -> P;
               P when is_binary(P) -> P;
               P when is_list(P) -> list_to_binary(P)
           end,
    {to_method(Method), Path}.

to_method(M) when is_atom(M) -> atom_to_list(M);
to_method(M) when is_binary(M) -> binary_to_list(M);
to_method(M) when is_list(M) -> M.

%% collect Content-Length, discard the rest
read_headers(Sock, Len) ->
    case gen_tcp:recv(Sock, 0, 15000) of
        {ok, http_eoh} ->
            Len;
        {ok, {http_header, _, 'Content-Length', _, V}} ->
            read_headers(Sock, to_int(V));
        {ok, {http_header, _, _F, _, _V}} ->
            read_headers(Sock, Len);
        _ ->
            Len
    end.

to_int(V) when is_binary(V) -> list_to_integer(binary_to_list(V));
to_int(V) when is_list(V) -> list_to_integer(V);
to_int(V) when is_integer(V) -> V.

read_body(_Sock, 0) -> <<>>;
read_body(Sock, Len) ->
    inet:setopts(Sock, [{packet, raw}]),
    case gen_tcp:recv(Sock, Len, 15000) of
        {ok, Bin} -> Bin;
        _ -> <<>>
    end.

strip_query(Path) ->
    case binary:split(Path, <<"?">>) of
        [P | _] -> P
    end.

route("GET", <<"/">>, _) ->
    {200, <<"ok hibari">>};
route(Method, <<"/kv/", Key/binary>>, Body) when Key =/= <<>> ->
    kv(Method, Key, Body);
route(_, _, _) ->
    {404, <<"not found">>}.

kv("PUT", Key, Body)  -> set(Key, Body);
kv("POST", Key, Body) -> set(Key, Body);
kv("GET", Key, _)     -> fetch(Key);
kv(_, _, _)           -> {405, <<"method not allowed">>}.

%% brick_simple:set/3 answers {ok, Timestamp}; older docs say plain ok, so
%% accept both.
set(Key, Body) ->
    try brick_simple:set(?TABLE, Key, Body) of
        {ok, _TS}       -> {200, <<"OK">>};
        ok              -> {200, <<"OK">>};
        {error, Reason} -> {500, fmt(Reason)};
        Other           -> {500, fmt(Other)}
    catch
        %% table not bootstrapped yet, or the client app is not up
        _:_ -> {503, <<"warming up">>}
    end.

%% brick_simple:get/2 answers {ok, Timestamp, Value}.
fetch(Key) ->
    try brick_simple:get(?TABLE, Key) of
        {ok, _TS, Val}  -> {200, Val};
        {ok, {_TS, Val}} -> {200, Val};
        key_not_exist   -> {404, <<"not found">>};
        {error, Reason} -> {500, fmt(Reason)};
        Other           -> {500, fmt(Other)}
    catch
        _:_ -> {503, <<"warming up">>}
    end.

fmt(T) -> list_to_binary(lists:flatten(io_lib:format("~p", [T]))).

reply(Sock, Code, Body0) ->
    Body = if is_binary(Body0) -> Body0; true -> iolist_to_binary(Body0) end,
    Hdr = iolist_to_binary(
            ["HTTP/1.1 ", integer_to_list(Code), " ", reason(Code), "\r\n",
             "Content-Type: application/octet-stream\r\n",
             "Content-Length: ", integer_to_list(byte_size(Body)), "\r\n",
             "Connection: keep-alive\r\n\r\n"]),
    inet:setopts(Sock, [{packet, raw}]),
    gen_tcp:send(Sock, [Hdr, Body]).

reason(200) -> "OK";
reason(400) -> "Bad Request";
reason(404) -> "Not Found";
reason(405) -> "Method Not Allowed";
reason(500) -> "Internal Server Error";
reason(503) -> "Service Unavailable";
reason(_)   -> "OK".
