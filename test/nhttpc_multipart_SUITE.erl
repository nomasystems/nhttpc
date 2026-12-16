-module(nhttpc_multipart_SUITE).

-moduledoc """
`nhttpc_multipart`: the octets of a form against fixed vectors, the file
iterator, and the same uploads over HTTP/1.1, HTTP/2 and HTTP/3 against
`nhttpc_form_handler`. A pooled HTTP/1.1 connection takes iodata only, so
its group has no file part.
""".

-include_lib("stdlib/include/assert.hrl").
-include_lib("triq/include/triq.hrl").

%%%-----------------------------------------------------------------------------
%%% EXPORTS - CT
%%%-----------------------------------------------------------------------------
-export([
    all/0,
    end_per_group/2,
    end_per_suite/1,
    groups/0,
    init_per_group/2,
    init_per_suite/1,
    suite/0
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - FORM
%%%-----------------------------------------------------------------------------
-export([
    data_and_raw_parts/1,
    default_boundary_is_new_for_each_form/1,
    fields_are_iodata/1,
    file_part_is_a_sized_stream/1,
    filename_of_a_path/1,
    invalid_boundary/1,
    invalid_fields/1,
    names_use_the_whatwg_escapes/1,
    no_parts/1,
    prop_file_form_equals_the_encoder/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - FILE
%%%-----------------------------------------------------------------------------
-export([
    chunk_size_bounds_each_read/1,
    directory_and_device_are_errors/1,
    empty_file_has_no_empty_chunk/1,
    grown_file_stops_the_iterator/1,
    iterator_holds_no_open_file/1,
    iterator_starts_again/1,
    missing_file/1,
    removed_file_stops_the_iterator/1,
    shrunk_file_stops_the_iterator/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - WIRE
%%%-----------------------------------------------------------------------------
-export([
    fields_arrive/1,
    fields_follow_a_redirect/1,
    file_arrives_with_its_length/1,
    file_follows_a_redirect/1,
    grown_file_fails_the_request/1,
    large_file_is_bounded_in_memory/1,
    shrunk_file_fails_the_request/1
]).

%%%-----------------------------------------------------------------------------
%%% MACROS
%%%-----------------------------------------------------------------------------
-define(BOUNDARY, <<"nhttpc-test-boundary">>).
-define(FILE_SIZE, 200000).
%% Above the stream window of the server on HTTP/2 and HTTP/3. The server
%% runs its handler before the source can end.
-define(CHANGED_FILE_SIZE, 4194304).
-define(LARGE_FILE_SIZE, 67108864).
-define(MAX_BODY, 134217728).
-define(CHUNK, 65536).
%% The process that runs the source holds a few chunks. On oneshot HTTP/3
%% that process owns the QUIC connection too, with a send buffer of 1048576
%% octets and the flight that waits for an ACK.
-define(MEMORY_BOUND, 8 * ?CHUNK).
-define(H3_MEMORY_BOUND, 64 * ?CHUNK).
-define(REQUEST_TIMEOUT_MS, 60000).
-define(WAIT_MS, 15000).
-define(PROPERTY_RUNS, 200).

%%%-----------------------------------------------------------------------------
%%% CT CALLBACKS
%%%-----------------------------------------------------------------------------

suite() ->
    [{timetrap, {minutes, 3}}].

all() ->
    [{group, Group} || {Group, _Opts, _Cases} <- groups()].

groups() ->
    Files = [
        fields_arrive,
        file_arrives_with_its_length,
        grown_file_fails_the_request,
        shrunk_file_fails_the_request,
        large_file_is_bounded_in_memory
    ],
    [
        {form, [], [
            fields_are_iodata,
            data_and_raw_parts,
            file_part_is_a_sized_stream,
            filename_of_a_path,
            names_use_the_whatwg_escapes,
            default_boundary_is_new_for_each_form,
            no_parts,
            invalid_boundary,
            invalid_fields,
            prop_file_form_equals_the_encoder
        ]},
        {file, [], [
            missing_file,
            directory_and_device_are_errors,
            chunk_size_bounds_each_read,
            empty_file_has_no_empty_chunk,
            grown_file_stops_the_iterator,
            shrunk_file_stops_the_iterator,
            removed_file_stops_the_iterator,
            iterator_starts_again,
            iterator_holds_no_open_file
        ]},
        {http1_oneshot, [], Files ++ [fields_follow_a_redirect, file_follows_a_redirect]},
        {http1_pool, [], [fields_arrive, fields_follow_a_redirect]},
        {http2_oneshot, [], Files ++ [fields_follow_a_redirect, file_follows_a_redirect]},
        {http2_pool, [], Files ++ [fields_follow_a_redirect]},
        {http3_oneshot, [], Files ++ [fields_follow_a_redirect, file_follows_a_redirect]},
        {http3_pool, [], Files ++ [fields_follow_a_redirect]}
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started([ssl, telemetry, nhttpc]),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(Group, Config) when Group =:= form; Group =:= file ->
    Config;
init_per_group(http1_oneshot, Config) ->
    start_oneshot(http1_1, Config);
init_per_group(http1_pool, Config) ->
    start_pool(multipart_http1, http1_1, Config);
init_per_group(http2_oneshot, Config) ->
    start_oneshot(http2, Config);
init_per_group(http2_pool, Config) ->
    start_pool(multipart_http2, http2, Config);
init_per_group(http3_oneshot, Config) ->
    [{memory_bound, ?H3_MEMORY_BOUND} | start_oneshot(http3, Config)];
init_per_group(http3_pool, Config) ->
    start_pool(multipart_http3, http3, Config).

end_per_group(Group, _Config) when Group =:= form; Group =:= file ->
    ok;
end_per_group(_Group, Config) ->
    case proplists:get_value(pool, Config) of
        undefined -> ok;
        Pool -> ok = nhttpc:stop(Pool)
    end,
    nhttpc_test_server:stop(proplists:get_value(server, Config)).

%%%-----------------------------------------------------------------------------
%%% FORM
%%%-----------------------------------------------------------------------------

fields_are_iodata(_Config) ->
    {ok, ContentType, Body} = nhttpc_multipart:form(
        [{field, <<"a">>, <<"1">>}, {field, <<"b">>, ["tw", <<"o">>]}], #{boundary => ?BOUNDARY}
    ),
    ?assertEqual(<<"multipart/form-data; boundary=nhttpc-test-boundary">>, ContentType),
    ?assertEqual(
        <<
            "--nhttpc-test-boundary\r\n"
            "content-disposition: form-data; name=\"a\"\r\n\r\n"
            "1\r\n"
            "--nhttpc-test-boundary\r\n"
            "content-disposition: form-data; name=\"b\"\r\n\r\n"
            "two\r\n"
            "--nhttpc-test-boundary--\r\n"
        >>,
        iolist_to_binary(Body)
    ).

data_and_raw_parts(_Config) ->
    {ok, _ContentType, Body} = nhttpc_multipart:form(
        [
            {data, <<"d">>, <<"x">>, #{}},
            {data, <<"e">>, <<"y">>, #{
                filename => <<"e.json">>, content_type => <<"application/json">>
            }},
            {part, [{<<"content-disposition">>, <<"form-data; name=\"raw\"">>}], <<"z">>}
        ],
        #{boundary => ?BOUNDARY}
    ),
    ?assertEqual(
        <<
            "--nhttpc-test-boundary\r\n"
            "content-disposition: form-data; name=\"d\"\r\n"
            "content-type: application/octet-stream\r\n\r\n"
            "x\r\n"
            "--nhttpc-test-boundary\r\n"
            "content-disposition: form-data; name=\"e\"; filename=\"e.json\"\r\n"
            "content-type: application/json\r\n\r\n"
            "y\r\n"
            "--nhttpc-test-boundary\r\n"
            "content-disposition: form-data; name=\"raw\"\r\n\r\n"
            "z\r\n"
            "--nhttpc-test-boundary--\r\n"
        >>,
        iolist_to_binary(Body)
    ).

file_part_is_a_sized_stream(Config) ->
    Path = write_file(Config, "sized.txt", <<"file octets">>),
    {ok, _ContentType, {stream, Iterator, #{size := Size}}} = nhttpc_multipart:form(
        [
            {field, <<"a">>, <<"1">>},
            {file, <<"f">>, Path, #{}},
            {file, <<"g">>, Path, #{filename => <<"g.csv">>, content_type => <<"text/csv">>}}
        ],
        #{boundary => ?BOUNDARY}
    ),
    Expected = <<
        "--nhttpc-test-boundary\r\n"
        "content-disposition: form-data; name=\"a\"\r\n\r\n"
        "1\r\n"
        "--nhttpc-test-boundary\r\n"
        "content-disposition: form-data; name=\"f\"; filename=\"sized.txt\"\r\n"
        "content-type: application/octet-stream\r\n\r\n"
        "file octets\r\n"
        "--nhttpc-test-boundary\r\n"
        "content-disposition: form-data; name=\"g\"; filename=\"g.csv\"\r\n"
        "content-type: text/csv\r\n\r\n"
        "file octets\r\n"
        "--nhttpc-test-boundary--\r\n"
    >>,
    ?assertEqual({ok, Expected}, octets(Iterator)),
    ?assertEqual(byte_size(Expected), Size).

filename_of_a_path(Config) ->
    Latin = write_file(Config, [16#f1 | ".txt"], <<"x">>),
    ?assertNotEqual(nomatch, binary:match(form_octets(Latin), <<"; filename=\"ñ.txt\""/utf8>>)),
    Plain = write_file(Config, "plain.txt", <<"x">>),
    ?assertNotEqual(
        nomatch,
        binary:match(form_octets(unicode:characters_to_binary(Plain)), <<"filename=\"plain.txt\"">>)
    ).

%% WHATWG HTML Section 4.10.22.8: a double quote, CR and LF are escaped, and
%% a backslash is not. A lone CR or LF in a name becomes CRLF first.
names_use_the_whatwg_escapes(_Config) ->
    {ok, _ContentType, Body} = nhttpc_multipart:form(
        [{data, <<"a\"b\r\nc\nd\\">>, <<>>, #{filename => <<"q\"r\rs\nt\\">>}}],
        #{boundary => ?BOUNDARY}
    ),
    ?assertEqual(
        <<
            "--nhttpc-test-boundary\r\n"
            "content-disposition: form-data; "
            "name=\"a%22b%0D%0Ac%0D%0Ad\\\"; filename=\"q%22r%0Ds%0At\\\"\r\n"
            "content-type: application/octet-stream\r\n\r\n"
            "\r\n"
            "--nhttpc-test-boundary--\r\n"
        >>,
        iolist_to_binary(Body)
    ).

default_boundary_is_new_for_each_form(_Config) ->
    Parts = [{field, <<"a">>, <<"1">>}],
    {ok, First, Body} = nhttpc_multipart:form(Parts),
    {ok, Second, _Body} = nhttpc_multipart:form(Parts),
    ?assertNotEqual(First, Second),
    {ok, Boundary} = nhttp_multipart:boundary(First),
    Opening = <<"--", Boundary/binary, "\r\n">>,
    ?assertEqual({0, byte_size(Opening)}, binary:match(iolist_to_binary(Body), Opening)).

no_parts(_Config) ->
    ?assertEqual({error, {multipart_error, no_parts}}, nhttpc_multipart:form([])).

invalid_boundary(_Config) ->
    Parts = [{field, <<"a">>, <<"1">>}],
    lists:foreach(
        fun(Boundary) ->
            ?assertEqual(
                {error, {multipart_error, invalid_boundary}},
                nhttpc_multipart:form(Parts, #{boundary => Boundary})
            )
        end,
        [<<>>, <<"a\r\nb">>, <<"ends with a space ">>, binary:copy(<<"a">>, 71)]
    ).

invalid_fields(Config) ->
    Path = write_file(Config, "invalid_field.txt", <<"x">>),
    Invalid = [
        {<<"content-disposition">>, {field, <<"nul", 0>>, <<"1">>}},
        {<<"content-type">>, {data, <<"a">>, <<"1">>, #{content_type => <<"a/b\r\nx: y">>}}},
        {<<"content-type">>, {file, <<"a">>, Path, #{content_type => <<"a/b\r\nx: y">>}}},
        {<<"x-a">>, {part, [{<<"x-a">>, <<"1\r\nx-b: 2">>}], <<"1">>}},
        {<<"x a">>, {part, [{<<"x a">>, <<"1">>}], <<"1">>}}
    ],
    lists:foreach(
        fun({Field, Part}) ->
            Expected = {error, {multipart_error, {invalid_field, Field}}},
            ?assertEqual(Expected, nhttpc_multipart:form([Part])),
            ?assertEqual(Expected, nhttpc_multipart:form([{file, <<"f">>, Path, #{}}, Part]))
        end,
        Invalid
    ).

%% A form with files gives the octets of the encoder of nhttp_lib for the
%% same parts in memory, and its size is the number of those octets.
prop_file_form_equals_the_encoder(Config) ->
    Property = ?FORALL(
        {Parts, ChunkSize},
        {non_empty(list(gen_part())), choose(1, 40)},
        begin
            {Form, InMemory} = lists:unzip([
                materialize(Config, N, Part)
             || {N, Part} <- lists:enumerate(Parts)
            ]),
            {ok, Expected} = nhttp_multipart:encode(?BOUNDARY, InMemory),
            {ok, _ContentType, Body} = nhttpc_multipart:form(Form, #{
                boundary => ?BOUNDARY, chunk_size => ChunkSize
            }),
            {HasFile, Octets, Size} =
                case Body of
                    {stream, Iterator, #{size := Announced}} ->
                        {ok, Read} = octets(Iterator),
                        {true, Read, Announced};
                    _ ->
                        {false, iolist_to_binary(Body), iolist_size(Body)}
                end,
            HasFile =:= lists:keymember(file, 1, Parts) andalso
                Octets =:= iolist_to_binary(Expected) andalso
                Size =:= byte_size(Octets)
        end
    ),
    case triq:check(Property, ?PROPERTY_RUNS) of
        true -> ok;
        Failure -> ct:fail({property_failed, Failure})
    end.

%%%-----------------------------------------------------------------------------
%%% FILE
%%%-----------------------------------------------------------------------------

missing_file(Config) ->
    Path = path(Config, "no_such_file"),
    ?assertEqual(
        {error, {multipart_error, {file, Path, enoent}}},
        nhttpc_multipart:form([{file, <<"f">>, Path, #{}}])
    ).

directory_and_device_are_errors(Config) ->
    Dir = proplists:get_value(priv_dir, Config),
    ?assertEqual(
        {error, {multipart_error, {file, Dir, eisdir}}},
        nhttpc_multipart:form([{file, <<"f">>, Dir, #{}}])
    ),
    ?assertEqual(
        {error, {multipart_error, {file, "/dev/null", eftype}}},
        nhttpc_multipart:form([{file, <<"f">>, "/dev/null", #{}}])
    ).

%% The file is an exact multiple of the chunk size, so the last read ends at
%% the end of the file.
chunk_size_bounds_each_read(Config) ->
    Path = write_file(Config, "chunks.bin", <<"aaaabbbbcccc">>),
    {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form(
        [{file, <<"f">>, Path, #{}}], #{chunk_size => 4}
    ),
    {[_Head | Chunks], fin} = chunks(Iterator),
    ?assertEqual([<<"aaaa">>, <<"bbbb">>, <<"cccc">>], lists:droplast(Chunks)).

empty_file_has_no_empty_chunk(Config) ->
    Path = write_file(Config, "empty.bin", <<>>),
    {ok, _ContentType, {stream, Iterator, #{size := Size}}} = nhttpc_multipart:form(
        [{file, <<"f">>, Path, #{}}, {file, <<"g">>, Path, #{}}]
    ),
    {Chunks, fin} = chunks(Iterator),
    ?assertNot(lists:member(<<>>, Chunks)),
    ?assertEqual(Size, iolist_size(Chunks)),
    ok = file:write_file(Path, <<"x">>),
    ?assertMatch({[_Head], {error, {file_size_changed, Path}}}, chunks(Iterator)).

grown_file_stops_the_iterator(Config) ->
    Path = write_file(Config, "grown.bin", <<"aaaabbbb">>),
    {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form(
        [{file, <<"f">>, Path, #{}}], #{chunk_size => 4}
    ),
    ok = file:write_file(Path, <<"c">>, [append]),
    {Chunks, Last} = chunks(Iterator),
    ?assertEqual({error, {file_size_changed, Path}}, Last),
    ?assertMatch([_Head, <<"aaaa">>], Chunks).

shrunk_file_stops_the_iterator(Config) ->
    lists:foreach(
        fun(Left) ->
            Path = write_file(Config, "shrunk.bin", <<"aaaabbbbcc">>),
            {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form(
                [{file, <<"f">>, Path, #{}}], #{chunk_size => 4}
            ),
            ok = file:write_file(Path, Left),
            {Chunks, Last} = chunks(Iterator),
            ?assertEqual({Left, {error, {file_size_changed, Path}}}, {Left, Last}),
            ?assertEqual(byte_size(Left) div 4, length(Chunks) - 1)
        end,
        [<<>>, <<"aaa">>, <<"aaaa">>, <<"aaaabb">>, <<"aaaabbbb">>, <<"aaaabbbbc">>]
    ).

removed_file_stops_the_iterator(Config) ->
    Path = write_file(Config, "removed.bin", <<"aaaa">>),
    {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form([
        {file, <<"f">>, Path, #{}}
    ]),
    ok = file:delete(Path),
    ?assertMatch({[_Head], {error, {file_open, enoent}}}, chunks(Iterator)).

%% A oneshot request that is redirected or retried calls the source again.
iterator_starts_again(Config) ->
    Path = write_file(Config, "again.bin", rand:bytes(100)),
    {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form(
        [{file, <<"f">>, Path, #{}}], #{chunk_size => 7}
    ),
    {ok, _Chunk, _Abandoned} = Iterator(),
    ?assertEqual(octets(Iterator), octets(Iterator)).

%% OTP closes a raw file when its owner exits and not when the owner drops
%% it, so a source that the request abandons must hold no open file.
iterator_holds_no_open_file(Config) ->
    case filelib:is_dir("/proc/self/fd") of
        false ->
            {skip, "no /proc/self/fd on this system"};
        true ->
            Path = write_file(Config, "open.bin", <<"aaaabbbb">>),
            {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form(
                [{file, <<"f">>, Path, #{}}], #{chunk_size => 4}
            ),
            {ok, _Head, Next} = Iterator(),
            {ok, Fd} = file:open(Path, [read, raw]),
            ?assertEqual(1, open_count(Path)),
            ok = file:close(Fd),
            {ok, <<"aaaa">>, _Abandoned} = Next(),
            ?assertEqual(0, open_count(Path))
    end.

%%%-----------------------------------------------------------------------------
%%% WIRE
%%%-----------------------------------------------------------------------------

fields_arrive(Config) ->
    {ok, ContentType, Body} = nhttpc_multipart:form([
        {field, <<"quote\" and\r\nline">>, <<"value">>},
        {data, <<"data">>, rand:bytes(1000), #{filename => <<"d.bin">>}}
    ]),
    Expected = iolist_to_binary(Body),
    {ok, #{status := 200, headers := Headers, body := Received}} = send_form(
        Config, <<"/form">>, ContentType, Body
    ),
    ?assertEqual(Expected, Received),
    ?assertNotEqual(
        nomatch, binary:match(Received, <<"form-data; name=\"quote%22 and%0D%0Aline\"">>)
    ),
    ?assertEqual(ContentType, header(<<"x-request-type">>, Headers)).

file_arrives_with_its_length(Config) ->
    Content = rand:bytes(?FILE_SIZE),
    Path = write_file(Config, "wire.bin", Content),
    Parts = [
        {field, <<"before">>, <<"1">>},
        {file, <<"f">>, Path, #{}},
        {file, <<"f">>, write_file(Config, "wire_empty.bin", <<>>), #{}},
        {field, <<"after">>, <<"2">>}
    ],
    {ok, ContentType, {stream, Iterator, #{size := Size}} = Body} = nhttpc_multipart:form(Parts),
    {ok, Expected} = octets(Iterator),
    {ok, #{status := 200, headers := Headers}} = send_form(
        Config, <<"/form">>, ContentType, Body
    ),
    ?assertEqual(digest(Expected), header(<<"x-digest">>, Headers)),
    ?assertEqual(integer_to_binary(Size), header(<<"x-received">>, Headers)),
    ?assertEqual(integer_to_binary(Size), header(<<"x-request-length">>, Headers)),
    ?assertEqual(ContentType, header(<<"x-request-type">>, Headers)),
    ?assertNotEqual(nomatch, binary:match(Expected, Content)).

grown_file_fails_the_request(Config) ->
    changed_file_fails_the_request(Config, fun(Path) ->
        file:write_file(Path, <<"x">>, [append])
    end).

shrunk_file_fails_the_request(Config) ->
    changed_file_fails_the_request(Config, fun(Path) ->
        {ok, Fd} = file:open(Path, [read, write, raw]),
        {ok, _Position} = file:position(Fd, ?CHANGED_FILE_SIZE div 2),
        ok = file:truncate(Fd),
        file:close(Fd)
    end).

large_file_is_bounded_in_memory(Config) ->
    Path = write_file(
        Config, "large.bin", binary:copy(<<"0123456789abcdef">>, ?LARGE_FILE_SIZE div 16)
    ),
    {ok, ContentType, {stream, Iterator, #{size := Size} = Opts}} = nhttpc_multipart:form(
        [{file, <<"f">>, Path, #{}}], #{chunk_size => ?CHUNK}
    ),
    Digest = iterator_digest(Iterator, crypto:hash_init(md5)),
    Peak = atomics:new(1, []),
    Body = {stream, sampled(Iterator, Peak), Opts},
    Test = self(),
    Started = erlang:monotonic_time(millisecond),
    {_Caller, MRef} = spawn_monitor(fun() ->
        exit({result, send_form(Config, <<"/form">>, ContentType, Body, Test)})
    end),
    {ok, #{status := 200, headers := Headers}} =
        receive
            {'DOWN', MRef, process, _Pid, {result, Result}} -> Result
        end,
    Elapsed = erlang:monotonic_time(millisecond) - Started,
    ok = file:delete(Path),
    ct:pal("64 MiB file part: peak ~p octets, ~p ms", [atomics:get(Peak, 1), Elapsed]),
    ?assertEqual(integer_to_binary(Size), header(<<"x-received">>, Headers)),
    ?assertEqual(Digest, header(<<"x-digest">>, Headers)),
    ?assert(atomics:get(Peak, 1) >= ?CHUNK),
    ?assert(atomics:get(Peak, 1) < proplists:get_value(memory_bound, Config, ?MEMORY_BOUND)).

%% RFC 9110 Section 15.4.8: a 307 keeps the method and the body.
fields_follow_a_redirect(Config) ->
    {ok, ContentType, Body} = nhttpc_multipart:form([{field, <<"a">>, <<"1">>}]),
    Expected = iolist_to_binary(Body),
    ?assertMatch(
        {ok, #{status := 200, body := Expected}},
        send_form(Config, <<"/redirect">>, ContentType, Body)
    ).

file_follows_a_redirect(Config) ->
    Path = write_file(Config, "redirect.bin", rand:bytes(?FILE_SIZE)),
    {ok, ContentType, {stream, Iterator, _Opts} = Body} = nhttpc_multipart:form([
        {file, <<"f">>, Path, #{}}
    ]),
    {ok, Expected} = octets(Iterator),
    {ok, #{status := 200, headers := Headers}} = send_form(
        Config, <<"/redirect">>, ContentType, Body
    ),
    ?assertEqual(digest(Expected), header(<<"x-digest">>, Headers)).

%% A server that loses the stream reports `aborted`. A server that loses the
%% connection can end the handler before it reports.
changed_file_fails_the_request(Config, Change) ->
    Path = write_file(Config, "changed.bin", rand:bytes(?CHANGED_FILE_SIZE)),
    {ok, ContentType, Body} = nhttpc_multipart:form([{file, <<"f">>, Path, #{}}]),
    ok = Change(Path),
    ?assertEqual(
        {error, {body_error, {iterator, {file_size_changed, Path}}}},
        send_form(Config, <<"/form">>, ContentType, Body)
    ),
    Handler =
        receive
            {form, Pid, started} -> Pid
        after ?WAIT_MS -> ct:fail("the request never reached the handler")
        end,
    MRef = monitor(process, Handler),
    receive
        {form, _Pid, {complete, Octets}} -> ct:fail({complete_body, Octets});
        {form, _Pid, aborted} -> ok;
        {'DOWN', MRef, process, Handler, _Reason} -> ok
    after ?WAIT_MS -> ct:fail("the body never ended")
    end.

%%%-----------------------------------------------------------------------------
%%% SERVER AND CLIENT
%%%-----------------------------------------------------------------------------

-spec start_oneshot(nhttp_lib:version(), [tuple()]) -> [tuple()].
start_oneshot(Version, Config) ->
    {Server, Port} = start_server(Version),
    Opts = #{via => oneshot, versions => [Version], tls => tls()},
    [{server, Server}, {port, Port}, {request_opts, Opts} | Config].

-spec start_pool(atom(), nhttp_lib:version(), [tuple()]) -> [tuple()].
start_pool(Pool, Version, Config) ->
    {Server, Port} = start_server(Version),
    {ok, Sup} = nhttpc:start_link(Pool, #{
        host => <<"127.0.0.1">>,
        port => Port,
        size => 1,
        max_overflow => 0,
        versions => [Version],
        tls => tls()
    }),
    unlink(Sup),
    ok = nhttpc_pool:wait_ready(Pool, ?WAIT_MS),
    Opts = #{via => {pool, Pool}},
    [{server, Server}, {port, Port}, {pool, Pool}, {request_opts, Opts} | Config].

-spec start_server(nhttp_lib:version()) -> {pid(), inet:port_number()}.
start_server(Version) ->
    {ok, Server} = nhttp:start_link(#{
        port => 0,
        handler => nhttpc_form_handler,
        versions => [Version],
        max_body_size => ?MAX_BODY,
        tls => #{certfile => conf("server.pem"), keyfile => conf("server.key")}
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    {Server, Port}.

-spec tls() -> nhttpc:tls_opts().
tls() ->
    #{cacertfile => conf("ca.pem")}.

-spec conf(file:filename()) -> file:filename().
conf(Name) ->
    filename:join([code:lib_dir(nhttpc), "test", "conf", Name]).

send_form(Config, Path, ContentType, Body) ->
    send_form(Config, Path, ContentType, Body, self()).

-spec send_form([tuple()], binary(), binary(), nhttpc_stream_send:body(), pid()) ->
    {ok, nhttp_lib:response()} | {error, nhttpc:error()}.
send_form(Config, Path, ContentType, Body, Observer) ->
    Port = integer_to_binary(proplists:get_value(port, Config)),
    Url = <<"https://127.0.0.1:", Port/binary, Path/binary>>,
    Opts = proplists:get_value(request_opts, Config),
    nhttpc:post(Url, Body, Opts#{
        headers => [
            {<<"content-type">>, ContentType},
            {<<"x-observer">>, list_to_binary(pid_to_list(Observer))}
        ],
        timeouts => #{request => ?REQUEST_TIMEOUT_MS}
    }).

-spec header(binary(), nhttp_lib:headers()) -> binary().
header(Name, Headers) ->
    nhttp_headers:get(Name, Headers, <<"none">>).

%%%-----------------------------------------------------------------------------
%%% FILES AND ITERATORS
%%%-----------------------------------------------------------------------------

-spec path([tuple()], string()) -> file:filename().
path(Config, Name) ->
    filename:join(proplists:get_value(priv_dir, Config), Name).

-spec write_file([tuple()], string(), binary()) -> file:filename().
write_file(Config, Name, Content) ->
    Path = path(Config, Name),
    ok = file:write_file(Path, Content),
    Path.

-doc "The number of file descriptors of the node that are open on `Path`.".
-spec open_count(file:filename()) -> non_neg_integer().
open_count(Path) ->
    {ok, Fds} = file:list_dir("/proc/self/fd"),
    Target = filename:absname(Path),
    length([Fd || Fd <- Fds, file:read_link(filename:join("/proc/self/fd", Fd)) =:= {ok, Target}]).

-spec form_octets(file:filename_all()) -> binary().
form_octets(Path) ->
    {ok, _ContentType, {stream, Iterator, _Opts}} = nhttpc_multipart:form([
        {file, <<"f">>, Path, #{}}
    ]),
    {ok, Octets} = octets(Iterator),
    Octets.

-spec octets(nhttpc:iterator()) -> {ok, binary()} | {error, nhttpc:body_reason()}.
octets(Iterator) ->
    case chunks(Iterator) of
        {Chunks, fin} -> {ok, iolist_to_binary(Chunks)};
        {_Chunks, {error, _} = Error} -> Error
    end.

-spec chunks(nhttpc:iterator()) -> {[iodata()], fin | {error, nhttpc:body_reason()}}.
chunks(Iterator) ->
    chunks(Iterator, []).

chunks(Iterator, Acc) ->
    case Iterator() of
        {ok, Chunk, Next} -> chunks(Next, [Chunk | Acc]);
        Last -> {lists:reverse(Acc), Last}
    end.

-spec digest(binary()) -> binary().
digest(Octets) ->
    binary:encode_hex(crypto:hash(md5, Octets)).

-spec iterator_digest(nhttpc:iterator(), crypto:hash_state()) -> binary().
iterator_digest(Iterator, State) ->
    case Iterator() of
        {ok, Chunk, Next} -> iterator_digest(Next, crypto:hash_update(State, Chunk));
        fin -> binary:encode_hex(crypto:hash_final(State))
    end.

-doc "The iterator, with the octets that its process holds recorded after each call.".
-spec sampled(nhttpc:iterator(), atomics:atomics_ref()) -> nhttpc:iterator().
sampled(Iterator, Peak) ->
    fun() ->
        Result = Iterator(),
        true = erlang:garbage_collect(),
        {memory, Heap} = erlang:process_info(self(), memory),
        {binary, Bins} = erlang:process_info(self(), binary),
        Sizes = #{Id => Size || {Id, Size, _RefCount} <- Bins},
        Held = Heap + lists:sum(maps:values(Sizes)),
        ok = atomics:put(Peak, 1, max(Held, atomics:get(Peak, 1))),
        case Result of
            {ok, Chunk, Next} -> {ok, Chunk, sampled(Next, Peak)};
            Last -> Last
        end
    end.

%%%-----------------------------------------------------------------------------
%%% GENERATORS
%%%-----------------------------------------------------------------------------

gen_part() ->
    oneof([
        {field, gen_name(), binary()},
        {data, gen_name(), binary(), gen_file_opts()},
        {file, gen_name(), binary(), gen_file_opts()}
    ]).

gen_file_opts() ->
    oneof([#{}, #{content_type => <<"text/plain">>}, ?LET(N, gen_name(), #{filename => N})]).

gen_name() ->
    ?LET(Octets, list(elements("aZ0 .\"\\\r\n%;=" ++ [16#c3, 16#b1])), list_to_binary(Octets)).

-doc """
The part for `nhttpc_multipart:form/2`, with the octets of a file part in
file `N`, and the same part with its body in memory.
""".
materialize(_Config, _N, {field, Name, Value} = Part) ->
    {ok, Headers} = nhttp_form_data:headers(Name, #{}),
    {Part, {Headers, Value}};
materialize(_Config, _N, {data, Name, Body, Opts} = Part) ->
    {ok, Headers} = nhttp_form_data:headers(
        Name, maps:merge(#{content_type => <<"application/octet-stream">>}, Opts)
    ),
    {Part, {Headers, Body}};
materialize(Config, N, {file, Name, Content, Opts}) ->
    File = "prop_" ++ integer_to_list(N),
    Path = write_file(Config, File, Content),
    {ok, Headers} = nhttp_form_data:headers(
        Name, maps:merge(#{filename => list_to_binary(File)}, Opts)
    ),
    {{file, Name, Path, Opts}, {Headers, Content}}.
