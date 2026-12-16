-module(nhttpc_sse_SUITE).

-moduledoc """
Tests for `nhttpc_sse`, the decoder for `text/event-stream` bodies.

Each case of the `rules` group checks one parsing rule of the WHATWG HTML
Living Standard, section "Server-sent events". Each case feeds the body
in one piece and one octet at a time, and the two results must be equal.

The `wpt` group ports the `format-*` vectors of the `eventsource/`
directory of web-platform-tests (https://github.com/web-platform-tests/wpt),
commit `dceba56e6d52701232753717b96faff9284158f5`. A vector body is the
body that the upstream server script makes: `message.py` gives the
message, then `\n\n` unless `newline=none`, then `\n`. `last-event-id.py`,
`last-event-id2.py` and `content-in-chunks.py` give their bodies as they
are. The vectors leave out the `EventSource` behaviour of the upstream
tests: reconnection, redirects and the `Last-Event-ID` request header.

The vectors are under the license of web-platform-tests:

    The 3-Clause BSD License

    Copyright © web-platform-tests contributors

    Redistribution and use in source and binary forms, with or without
    modification, are permitted provided that the following conditions
    are met:

    1. Redistributions of source code must retain the above copyright
       notice, this list of conditions and the following disclaimer.
    2. Redistributions in binary form must reproduce the above copyright
       notice, this list of conditions and the following disclaimer in
       the documentation and/or other materials provided with the
       distribution.
    3. Neither the name of the copyright holder nor the names of its
       contributors may be used to endorse or promote products derived
       from this software without specific prior written permission.

    THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
    "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
    LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
    A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
    HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
    SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
    LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
    DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
    THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
    (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
    OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
""".

-include_lib("stdlib/include/assert.hrl").
-include_lib("triq/include/triq.hrl").

-export([
    all/0,
    groups/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_group/2,
    end_per_group/2
]).

-export([
    line_end_lf/1,
    line_end_cr/1,
    line_end_crlf/1,
    cr_at_chunk_end_then_lf/1,
    cr_at_chunk_end_then_empty_chunk_then_lf/1,
    cr_at_chunk_end_then_other/1,
    bom_stripped/1,
    bom_stripped_once/1,
    bom_only_at_stream_start/1,
    bom_prefix_without_rest/1,
    comment_ignored/1,
    field_without_colon/1,
    one_leading_space_removed/1,
    event_sets_type/1,
    data_lines_joined/1,
    empty_data_line/1,
    id_sets_last_event_id/1,
    id_with_nul_ignored/1,
    id_after_space_with_nul_ignored/1,
    empty_id_resets/1,
    id_without_colon_resets/1,
    retry_digits/1,
    retry_leading_zero/1,
    retry_not_digits_ignored/1,
    retry_empty_ignored/1,
    unknown_field_ignored/1,
    field_name_case_sensitive/1,
    blank_line_without_data_gives_nothing/1,
    blank_line_without_data_resets_type/1,
    type_reset_after_dispatch/1,
    id_persists_across_events/1,
    items_in_stream_order/1,
    incomplete_event_not_given/1,
    id_without_blank_line_not_committed/1,
    id_committed_by_blank_line_without_data/1,
    empty_chunk/1,
    is_event_stream/1
]).

-export([
    wpt_format_bom/1,
    wpt_format_bom_2/1,
    wpt_format_bom_split/1,
    wpt_format_bom_utf_16/1,
    wpt_format_comments/1,
    wpt_format_data_before_final_empty_line/1,
    wpt_format_field_data/1,
    wpt_format_field_event/1,
    wpt_format_field_event_empty/1,
    wpt_format_field_id/1,
    wpt_format_field_id_2/1,
    wpt_format_field_id_3/1,
    wpt_format_field_id_null/1,
    wpt_format_field_parsing/1,
    wpt_format_field_retry/1,
    wpt_format_field_retry_bogus/1,
    wpt_format_field_retry_bogus_2/1,
    wpt_format_field_retry_empty/1,
    wpt_format_field_unknown/1,
    wpt_format_leading_space/1,
    wpt_format_newlines/1,
    wpt_format_null_character/1,
    wpt_format_utf_8/1,
    wpt_format_mime_bogus/1,
    wpt_format_mime_trailing_semicolon/1,
    wpt_format_mime_valid_bogus/1
]).

-export([
    prop_cut_points_do_not_change_items/1,
    prop_encoded_events_round_trip/1,
    prop_encoder_rejects_what_a_field_cannot_carry/1
]).

-export([
    data_over_bound/1,
    data_at_bound/1,
    line_without_end_over_bound/1,
    comment_without_end_over_bound/1,
    bound_is_per_event/1,
    default_bound/1
]).

-export([
    oneshot_http1_decodes_each_event/1,
    oneshot_http1_keepalive_outlives_request_timeout/1,
    oneshot_http1_silence_reaches_request_timeout/1,
    oneshot_http2_decodes_each_event/1,
    pool_http2_decodes_each_event/1,
    pool_http2_cancel_keeps_the_connection/1
]).

-define(BOM, 16#EF, 16#BB, 16#BF).
-define(ELLIPSIS, 16#E2, 16#80, 16#A6).
-define(WAIT_MS, 5000).
-define(QUIET_MS, 200).
-define(MAX_FIELD_PARTS, 12).

all() ->
    [
        {group, rules},
        {group, wpt},
        {group, properties},
        {group, limits},
        {group, streams_http1},
        {group, streams_http2}
    ].

groups() ->
    [
        {rules, [parallel], [
            line_end_lf,
            line_end_cr,
            line_end_crlf,
            cr_at_chunk_end_then_lf,
            cr_at_chunk_end_then_empty_chunk_then_lf,
            cr_at_chunk_end_then_other,
            bom_stripped,
            bom_stripped_once,
            bom_only_at_stream_start,
            bom_prefix_without_rest,
            comment_ignored,
            field_without_colon,
            one_leading_space_removed,
            event_sets_type,
            data_lines_joined,
            empty_data_line,
            id_sets_last_event_id,
            id_with_nul_ignored,
            id_after_space_with_nul_ignored,
            empty_id_resets,
            id_without_colon_resets,
            retry_digits,
            retry_leading_zero,
            retry_not_digits_ignored,
            retry_empty_ignored,
            unknown_field_ignored,
            field_name_case_sensitive,
            blank_line_without_data_gives_nothing,
            blank_line_without_data_resets_type,
            type_reset_after_dispatch,
            id_persists_across_events,
            items_in_stream_order,
            incomplete_event_not_given,
            id_without_blank_line_not_committed,
            id_committed_by_blank_line_without_data,
            empty_chunk,
            is_event_stream
        ]},
        {wpt, [parallel], [
            wpt_format_bom,
            wpt_format_bom_2,
            wpt_format_bom_split,
            wpt_format_bom_utf_16,
            wpt_format_comments,
            wpt_format_data_before_final_empty_line,
            wpt_format_field_data,
            wpt_format_field_event,
            wpt_format_field_event_empty,
            wpt_format_field_id,
            wpt_format_field_id_2,
            wpt_format_field_id_3,
            wpt_format_field_id_null,
            wpt_format_field_parsing,
            wpt_format_field_retry,
            wpt_format_field_retry_bogus,
            wpt_format_field_retry_bogus_2,
            wpt_format_field_retry_empty,
            wpt_format_field_unknown,
            wpt_format_leading_space,
            wpt_format_newlines,
            wpt_format_null_character,
            wpt_format_utf_8,
            wpt_format_mime_bogus,
            wpt_format_mime_trailing_semicolon,
            wpt_format_mime_valid_bogus
        ]},
        {properties, [], [
            prop_cut_points_do_not_change_items,
            prop_encoded_events_round_trip,
            prop_encoder_rejects_what_a_field_cannot_carry
        ]},
        {limits, [parallel], [
            data_over_bound,
            data_at_bound,
            line_without_end_over_bound,
            comment_without_end_over_bound,
            bound_is_per_event,
            default_bound
        ]},
        {streams_http1, [], [
            oneshot_http1_decodes_each_event,
            oneshot_http1_keepalive_outlives_request_timeout,
            oneshot_http1_silence_reaches_request_timeout
        ]},
        {streams_http2, [], [
            oneshot_http2_decodes_each_event,
            pool_http2_decodes_each_event,
            pool_http2_cancel_keeps_the_connection
        ]}
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started([ssl, telemetry, nhttpc]),
    ConfDir = filename:join([code:lib_dir(nhttpc), "test", "conf"]),
    [
        {certfile, filename:join(ConfDir, "server.pem")},
        {keyfile, filename:join(ConfDir, "server.key")}
        | Config
    ].

end_per_suite(_Config) ->
    ok.

init_per_group(streams_http1, Config) ->
    {ok, Server} = nhttp:start_link(sse_h1, #{
        port => 0,
        handler => nhttp_test_handler,
        versions => [http1_1]
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    [{server, Server}, {base_url, base_url(<<"http">>, Port)} | Config];
init_per_group(streams_http2, Config) ->
    {ok, Server} = nhttp:start_link(sse_h2, #{
        port => 0,
        handler => nhttp_test_handler,
        versions => [http2],
        tls => #{
            certfile => proplists:get_value(certfile, Config),
            keyfile => proplists:get_value(keyfile, Config)
        }
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    [{server, Server}, {port, Port}, {base_url, base_url(<<"https">>, Port)} | Config];
init_per_group(_Group, Config) ->
    Config.

end_per_group(Group, Config) when Group =:= streams_http1; Group =:= streams_http2 ->
    nhttpc_test_server:stop(proplists:get_value(server, Config));
end_per_group(_Group, _Config) ->
    ok.

line_end_lf(_Config) ->
    check(<<"data: a\n\n">>, [msg(<<"a">>)]).

line_end_cr(_Config) ->
    check(<<"data: a\r\r">>, [msg(<<"a">>)]).

line_end_crlf(_Config) ->
    check(<<"data: a\r\n\r\n">>, [msg(<<"a">>)]).

cr_at_chunk_end_then_lf(_Config) ->
    {Items, _} = feed([<<"data: a\r">>, <<"\ndata: b\r">>, <<"\n\r">>, <<"\n">>]),
    ?assertEqual([msg(<<"a\nb">>)], Items).

cr_at_chunk_end_then_empty_chunk_then_lf(_Config) ->
    {Items, _} = feed([<<"data: a\r">>, <<>>, <<"\n">>, <<"\r">>, <<>>, <<"\ndata: b\n\n">>]),
    ?assertEqual([msg(<<"a">>), msg(<<"b">>)], Items).

cr_at_chunk_end_then_other(_Config) ->
    {Items, _} = feed([<<"data: a\r">>, <<"\r">>]),
    ?assertEqual([msg(<<"a">>)], Items).

bom_stripped(_Config) ->
    check(<<?BOM, "data: a\n\n">>, [msg(<<"a">>)]).

bom_stripped_once(_Config) ->
    check(<<?BOM, ?BOM, "data: a\n\ndata: b\n\n">>, [msg(<<"b">>)]).

bom_only_at_stream_start(_Config) ->
    check(<<"data: a\n\n", ?BOM, "data: b\n\ndata: c\n\n">>, [msg(<<"a">>), msg(<<"c">>)]).

bom_prefix_without_rest(_Config) ->
    check(<<16#EF, 16#BB, "data: a\n\ndata: b\n\n">>, [msg(<<"b">>)]),
    check(<<16#EF, "\ndata: a\n\n">>, [msg(<<"a">>)]).

comment_ignored(_Config) ->
    check(<<": comment\ndata: a\n: data: b\n\n">>, [msg(<<"a">>)]).

field_without_colon(_Config) ->
    check(<<"data\n\n">>, [msg(<<>>)]),
    check(<<"event\ndata: a\n\n">>, [msg(<<"a">>)]).

one_leading_space_removed(_Config) ->
    check(<<"data:  a\ndata:b\ndata:\tc\n\n">>, [msg(<<" a\nb\n\tc">>)]).

event_sets_type(_Config) ->
    check(<<"event: first\nevent: update\ndata: a\n\n">>, [ev(<<"update">>, <<"a">>, <<>>)]).

data_lines_joined(_Config) ->
    check(<<"data: a\ndata: b\ndata: c\n\n">>, [msg(<<"a\nb\nc">>)]).

empty_data_line(_Config) ->
    check(<<"data:\n\ndata:\ndata:\n\n">>, [msg(<<>>), msg(<<"\n">>)]).

id_sets_last_event_id(_Config) ->
    D = check(<<"id: 7\ndata: a\n\n">>, [ev(<<"message">>, <<"a">>, <<"7">>)]),
    ?assertEqual(<<"7">>, nhttpc_sse:last_event_id(D)).

id_with_nul_ignored(_Config) ->
    D = check(
        <<"id: 1\ndata: a\n\nid: 2", 0, "\ndata: b\n\n">>,
        [ev(<<"message">>, <<"a">>, <<"1">>), ev(<<"message">>, <<"b">>, <<"1">>)]
    ),
    ?assertEqual(<<"1">>, nhttpc_sse:last_event_id(D)).

id_after_space_with_nul_ignored(_Config) ->
    D = check(<<"id: 1\nid:  ", 0, "\ndata: a\n\n">>, [ev(<<"message">>, <<"a">>, <<"1">>)]),
    ?assertEqual(<<"1">>, nhttpc_sse:last_event_id(D)).

empty_id_resets(_Config) ->
    D = check(
        <<"id: 1\ndata: a\n\nid:\ndata: b\n\n">>,
        [ev(<<"message">>, <<"a">>, <<"1">>), msg(<<"b">>)]
    ),
    ?assertEqual(<<>>, nhttpc_sse:last_event_id(D)).

id_without_colon_resets(_Config) ->
    D = check(
        <<"id: 1\ndata: a\n\nid\ndata: b\n\n">>,
        [ev(<<"message">>, <<"a">>, <<"1">>), msg(<<"b">>)]
    ),
    ?assertEqual(<<>>, nhttpc_sse:last_event_id(D)).

retry_digits(_Config) ->
    check(<<"retry: 2500\n">>, [{retry, 2500}]),
    check(<<"retry:0\n">>, [{retry, 0}]),
    check(<<"retry: 123456789012345678901234567890\n">>, [
        {retry, 123456789012345678901234567890}
    ]).

retry_leading_zero(_Config) ->
    check(<<"retry: 03000\n">>, [{retry, 3000}]).

retry_not_digits_ignored(_Config) ->
    check(<<"retry: 10x\nretry: -1\nretry: 1.5\nretry:  10\nretry: 1 \n">>, []).

retry_empty_ignored(_Config) ->
    check(<<"retry:\nretry\nretry: \n">>, []).

unknown_field_ignored(_Config) ->
    check(<<"foo: bar\nlastEventId: 9\ndata: a\n\n">>, [msg(<<"a">>)]).

field_name_case_sensitive(_Config) ->
    D = check(<<"Data: a\nEVENT: x\nId: 1\nRetry: 5\ndata: b\n\n">>, [msg(<<"b">>)]),
    ?assertEqual(<<>>, nhttpc_sse:last_event_id(D)).

blank_line_without_data_gives_nothing(_Config) ->
    check(<<"\n\n\r\n\r\r">>, []).

blank_line_without_data_resets_type(_Config) ->
    check(<<"event: x\n\ndata: a\n\n">>, [msg(<<"a">>)]).

type_reset_after_dispatch(_Config) ->
    check(<<"event: x\ndata: a\n\ndata: b\n\n">>, [ev(<<"x">>, <<"a">>, <<>>), msg(<<"b">>)]).

id_persists_across_events(_Config) ->
    check(
        <<"id: 1\ndata: a\n\ndata: b\n\n">>,
        [ev(<<"message">>, <<"a">>, <<"1">>), ev(<<"message">>, <<"b">>, <<"1">>)]
    ).

items_in_stream_order(_Config) ->
    check(
        <<"retry: 1\ndata: a\n\nretry: 2\ndata: b\nretry: 3\n\n">>,
        [{retry, 1}, msg(<<"a">>), {retry, 2}, {retry, 3}, msg(<<"b">>)]
    ).

incomplete_event_not_given(_Config) ->
    check(<<"data: a\n\ndata: b\n">>, [msg(<<"a">>)]),
    check(<<"data: a\n\ndata: b">>, [msg(<<"a">>)]).

id_without_blank_line_not_committed(_Config) ->
    D = check(<<"id: 1\ndata: a\n\nid: 2\n">>, [ev(<<"message">>, <<"a">>, <<"1">>)]),
    ?assertEqual(<<"1">>, nhttpc_sse:last_event_id(D)).

id_committed_by_blank_line_without_data(_Config) ->
    D = check(<<"id: 1\n\n">>, []),
    ?assertEqual(<<"1">>, nhttpc_sse:last_event_id(D)).

empty_chunk(_Config) ->
    D0 = nhttpc_sse:new(),
    ?assertMatch({ok, [], _}, nhttpc_sse:decode(<<>>, D0)),
    {ok, [], D1} = nhttpc_sse:decode(<<"data: a\n">>, D0),
    {ok, [], D2} = nhttpc_sse:decode(<<>>, D1),
    ?assertMatch({ok, [{event, #{data := <<"a">>}}], _}, nhttpc_sse:decode(<<"\n">>, D2)).

is_event_stream(_Config) ->
    ?assert(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"text/event-stream">>}])),
    ?assert(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"Text/Event-Stream">>}])),
    ?assert(
        nhttpc_sse:is_event_stream([{<<"content-type">>, <<"text/event-stream; charset=utf-8">>}])
    ),
    ?assertNot(nhttpc_sse:is_event_stream([])),
    ?assertNot(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"text/plain">>}])),
    ?assertNot(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"text/event-stream/x">>}])),
    ?assertNot(
        nhttpc_sse:is_event_stream([
            {<<"content-type">>, <<"text/event-stream">>},
            {<<"content-type">>, <<"text/event-stream">>}
        ])
    ).

wpt_format_bom(_Config) ->
    check_message(
        <<?BOM, "data:1\n\n", ?BOM, "data:2\n\ndata:3">>,
        [msg(<<"1">>), msg(<<"3">>)]
    ).

wpt_format_bom_2(_Config) ->
    check_message(
        <<?BOM, ?BOM, "data:1\n\ndata:2\n\ndata:3">>,
        [msg(<<"2">>), msg(<<"3">>)]
    ).

wpt_format_bom_split(_Config) ->
    Chunks = [<<16#EF>>, <<16#BB, 16#BF, "data:1\n\ndata:2\n\n">>],
    Expected = [msg(<<"1">>), msg(<<"2">>)],
    {Items, _} = feed(Chunks),
    ?assertEqual(Expected, Items),
    check(iolist_to_binary(Chunks), Expected).

wpt_format_bom_utf_16(_Config) ->
    check_message(<<16#FF, 16#FE, "data:1\n\ndata:2">>, [msg(<<"2">>)]),
    check_message(<<16#FE, 16#FF, "data:1\n\ndata:2">>, [msg(<<"2">>)]).

wpt_format_comments(_Config) ->
    Long = binary:copy(<<"x">>, 2048),
    Message = <<
        "data:1\r:",
        0,
        "\n:\r\ndata:2\n:",
        Long/binary,
        "\rdata:3\n:data:fail\r:",
        Long/binary,
        "\ndata:4\n"
    >>,
    check_message_no_newline(Message, [msg(<<"1\n2\n3\n4">>)]).

wpt_format_data_before_final_empty_line(_Config) ->
    D = check_message_no_newline(
        <<"retry:1000\ndata:test1\n\nid:test\ndata:test2">>,
        [{retry, 1000}, msg(<<"test1">>)]
    ),
    ?assertEqual(<<>>, nhttpc_sse:last_event_id(D)).

wpt_format_field_data(_Config) ->
    check_message(
        <<"data:\n\ndata\ndata\n\ndata:test">>,
        [msg(<<>>), msg(<<"\n">>), msg(<<"test">>)]
    ).

wpt_format_field_event(_Config) ->
    check_message(
        <<"event:test\ndata:x\n\ndata:x">>,
        [ev(<<"test">>, <<"x">>, <<>>), msg(<<"x">>)]
    ).

wpt_format_field_event_empty(_Config) ->
    check_message(<<"event: \ndata:data">>, [msg(<<"data">>)]).

wpt_format_field_id(_Config) ->
    check_last_event_id_body(<<?ELLIPSIS>>, <<?ELLIPSIS>>).

wpt_format_field_id_2(_Config) ->
    check_last_event_id_body(<<?ELLIPSIS>>, <<?ELLIPSIS>>).

wpt_format_field_id_3(_Config) ->
    D1 = check(
        <<"id: 1\ndata: 1\n\ndata: 2\n\nid: 2\ndata:3\n\ndata:4\n\n">>,
        [
            ev(<<"message">>, <<"1">>, <<"1">>),
            ev(<<"message">>, <<"2">>, <<"1">>),
            ev(<<"message">>, <<"3">>, <<"2">>),
            ev(<<"message">>, <<"4">>, <<"2">>)
        ]
    ),
    ?assertEqual(<<"2">>, nhttpc_sse:last_event_id(D1)),
    Reset = [ev(<<"message">>, <<"1">>, <<"1">>), msg(<<"2">>), msg(<<"3">>)],
    D2 = check(<<"id: 1\ndata: 1\n\nid:\ndata:2\n\ndata:3\n\n">>, Reset),
    ?assertEqual(<<>>, nhttpc_sse:last_event_id(D2)),
    D3 = check(<<"id: 1\ndata: 1\n\nid\ndata:2\n\ndata:3\n\n">>, Reset),
    ?assertEqual(<<>>, nhttpc_sse:last_event_id(D3)).

wpt_format_field_id_null(_Config) ->
    lists:foreach(
        fun(IdValue) -> check_last_event_id_body(IdValue, <<>>) end,
        [<<0, 0>>, <<"x", 0>>, <<0, "x">>, <<"x", 0, "x">>, <<" ", 0>>]
    ).

wpt_format_field_parsing(_Config) ->
    Message = <<
        "data:",
        0,
        "\ndata:  2\rData:1\ndata",
        0,
        ":2\ndata:1\r",
        0,
        "data:4\nda-ta:3\rdata_5\ndata:3\rdata:\r\n data:32\ndata:4\n"
    >>,
    check_message_no_newline(Message, [msg(<<0, "\n 2\n1\n3\n\n4">>)]).

wpt_format_field_retry(_Config) ->
    check_message(<<"retry:03000\ndata:x">>, [{retry, 3000}, msg(<<"x">>)]).

wpt_format_field_retry_bogus(_Config) ->
    check_message(<<"retry:3000\nretry:1000x\ndata:x">>, [{retry, 3000}, msg(<<"x">>)]).

wpt_format_field_retry_bogus_2(_Config) ->
    check_message(<<"retry:1000\nretry:5000x\ndata:x">>, [{retry, 1000}, msg(<<"x">>)]).

wpt_format_field_retry_empty(_Config) ->
    check_message(<<"retry\ndata:test">>, [msg(<<"test">>)]).

wpt_format_field_unknown(_Config) ->
    check_message(
        <<"data:test\n data\ndata\nfoobar:xxx\njustsometext\n:thisisacommentyay\ndata:test">>,
        [msg(<<"test\n\ntest">>)]
    ).

wpt_format_leading_space(_Config) ->
    check_message(<<"data:\ttest\rdata: \ndata:test">>, [msg(<<"\ttest\n\ntest">>)]).

wpt_format_newlines(_Config) ->
    check_message_no_newline(<<"data:test\r\ndata\ndata:test\r\n\r">>, [
        msg(<<"test\n\ntest">>)
    ]).

wpt_format_null_character(_Config) ->
    check_message(<<"data:", 0, "\n\n">>, [msg(<<0>>)]).

wpt_format_utf_8(_Config) ->
    ?assert(
        nhttpc_sse:is_event_stream([
            {<<"content-type">>, <<"text/event-stream;charset=windows-1252">>}
        ])
    ),
    check_message(<<"data:ok", ?ELLIPSIS>>, [msg(<<"ok", ?ELLIPSIS>>)]).

wpt_format_mime_bogus(_Config) ->
    ?assertNot(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"x bogus">>}])).

wpt_format_mime_trailing_semicolon(_Config) ->
    ?assert(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"text/event-stream;">>}])).

wpt_format_mime_valid_bogus(_Config) ->
    ?assertNot(nhttpc_sse:is_event_stream([{<<"content-type">>, <<"text/x-bogus">>}])).

prop_cut_points_do_not_change_items(_Config) ->
    WithEvents = counters:new(1, []),
    Prop = ?FORALL(
        {Tokens, Cuts},
        {list(token()), list(int(0, 8))},
        begin
            Bin = iolist_to_binary(Tokens),
            {Whole, DWhole} = feed([Bin]),
            {Pieces, DPieces} = feed(cut(Bin, Cuts)),
            case lists:keymember(event, 1, Whole) of
                true -> counters:add(WithEvents, 1, 1);
                false -> ok
            end,
            Whole =:= Pieces andalso
                nhttpc_sse:last_event_id(DWhole) =:= nhttpc_sse:last_event_id(DPieces)
        end
    ),
    NumTests = 500,
    ?assert(triq:check(Prop, NumTests)),
    ?assert(counters:get(WithEvents, 1) > NumTests div 2).

prop_encoded_events_round_trip(_Config) ->
    WithCr = counters:new(1, []),
    Prop = ?FORALL(
        {Events, Cuts},
        {list(encoder_input()), list(int(0, 8))},
        begin
            Bin = iolist_to_binary([encode(Event) || Event <- Events]),
            {Expected, LastId} = decoded(Events),
            {Whole, DWhole} = feed([Bin]),
            {Pieces, DPieces} = feed(cut(Bin, Cuts)),
            case lists:any(fun({_, _, Data}) -> has_octet([$\r], Data) end, Events) of
                true -> counters:add(WithCr, 1, 1);
                false -> ok
            end,
            Whole =:= Expected andalso
                Pieces =:= Expected andalso
                nhttpc_sse:last_event_id(DWhole) =:= LastId andalso
                nhttpc_sse:last_event_id(DPieces) =:= LastId
        end
    ),
    NumTests = 500,
    ?assert(triq:check(Prop, NumTests)),
    ?assert(counters:get(WithCr, 1) > NumTests div 2).

prop_encoder_rejects_what_a_field_cannot_carry(_Config) ->
    Type = ?FORALL(
        {Before, Octet, After},
        {octets(), elements([$\r, $\n]), octets()},
        nhttp_sse:event([Before, Octet, After], <<"x">>) =:= {error, invalid_event_type}
    ),
    Id = ?FORALL(
        {Before, Octet, After},
        {octets(), elements([$\r, $\n, 0]), octets()},
        nhttp_sse:id([Before, Octet, After]) =:= {error, invalid_id}
    ),
    ?assert(triq:check(Type)),
    ?assert(triq:check(Id)).

data_over_bound(_Config) ->
    D = nhttpc_sse:new(#{max_event_size => 16}),
    Body = <<"data: 0123456789\ndata: 12345\n\n">>,
    ?assertEqual({error, {sse_error, {event_too_large, 16}}}, nhttpc_sse:decode(Body, D)),
    ?assertEqual({error, {sse_error, {event_too_large, 16}}}, feed_octets(Body, D)).

data_at_bound(_Config) ->
    D = nhttpc_sse:new(#{max_event_size => 16}),
    Body = <<"data:0123456789\ndata:1234\n\n">>,
    ?assertMatch(
        {ok, [{event, #{data := <<"0123456789\n1234">>}}], _},
        nhttpc_sse:decode(Body, D)
    ).

line_without_end_over_bound(_Config) ->
    D = nhttpc_sse:new(#{max_event_size => 16}),
    {ok, [], D1} = nhttpc_sse:decode(<<"data: 0123456789">>, D),
    ?assertEqual({error, {sse_error, {event_too_large, 16}}}, nhttpc_sse:decode(<<"x">>, D1)),
    ?assertEqual(
        {error, {sse_error, {event_too_large, 16}}}, feed_octets(<<"data: 0123456789x">>, D)
    ).

comment_without_end_over_bound(_Config) ->
    D = nhttpc_sse:new(#{max_event_size => 16}),
    {ok, [], D1} = nhttpc_sse:decode(<<"data: abc\n">>, D),
    ?assertEqual(
        {error, {sse_error, {event_too_large, 16}}}, nhttpc_sse:decode(<<": 01234567890">>, D1)
    ).

bound_is_per_event(_Config) ->
    D = nhttpc_sse:new(#{max_event_size => 16}),
    Event = <<"data: 0123456789\n\n">>,
    Body = binary:copy(Event, 100),
    {ok, Items, _} = nhttpc_sse:decode(Body, D),
    ?assertEqual(lists:duplicate(100, msg(<<"0123456789">>)), Items),
    {ok, Items, _} = feed_octets(Body, D).

default_bound(_Config) ->
    Data = binary:copy(<<"x">>, 1048575),
    D = nhttpc_sse:new(),
    ?assertMatch(
        {ok, [{event, #{data := Data}}], _},
        nhttpc_sse:decode(<<"data:", Data/binary, "\n\n">>, D)
    ),
    ?assertEqual(
        {error, {sse_error, {event_too_large, 1048576}}},
        nhttpc_sse:decode(<<"data:", Data/binary, "x\n\n">>, D)
    ).

oneshot_http1_decodes_each_event(Config) ->
    H = open(Config, <<"/sse?events=5&interval=10">>, #{}),
    {{done, normal}, Items, D} = collect(H),
    ?assertEqual(ticks(1, 5), Items),
    ?assertEqual(<<"5">>, nhttpc_sse:last_event_id(D)).

oneshot_http1_keepalive_outlives_request_timeout(Config) ->
    Start = erlang:monotonic_time(millisecond),
    H = open(Config, <<"/sse?events=2&interval=2000&keepalive=50">>, #{
        timeouts => #{request => 500}
    }),
    {{done, normal}, Items, _} = collect(H),
    ?assertEqual(ticks(1, 2), Items),
    ?assert(erlang:monotonic_time(millisecond) - Start >= 2000).

oneshot_http1_silence_reaches_request_timeout(Config) ->
    H = open(Config, <<"/sse?events=2&interval=2000">>, #{timeouts => #{request => 500}}),
    {Terminal, Items, _} = collect(H),
    ?assertEqual(ticks(1, 1), Items),
    ?assertEqual({error, {timeout, body}}, Terminal).

oneshot_http2_decodes_each_event(Config) ->
    H = open(Config, <<"/sse?events=5&interval=10">>, #{versions => [http2]}),
    {{done, normal}, Items, D} = collect(H),
    ?assertEqual(ticks(1, 5), Items),
    ?assertEqual(<<"5">>, nhttpc_sse:last_event_id(D)).

pool_http2_decodes_each_event(Config) ->
    Pool = sse_pool_decode,
    ok = start_pool(Pool, Config),
    H = open(Config, <<"/sse?events=5&interval=10">>, #{via => {pool, Pool}}),
    {{done, normal}, Items, D} = collect(H),
    ?assertEqual(ticks(1, 5), Items),
    ?assertEqual(<<"5">>, nhttpc_sse:last_event_id(D)),
    ok = nhttpc:stop(Pool).

pool_http2_cancel_keeps_the_connection(Config) ->
    Pool = sse_pool_cancel,
    ok = start_pool(Pool, Config),
    [Conn] = pool_connections(Pool),
    H = open(Config, <<"/sse?events=100000&interval=10">>, #{via => {pool, Pool}}),
    {Items, _} = take(H, nhttpc_sse:new(), 3, []),
    ?assertEqual(ticks(1, 3), Items),
    ?assertEqual([1], live_streams(Pool)),
    ok = nhttpc:cancel(H),
    ?assertEqual(quiet, quiet(H)),
    ok = wait_live_streams(Pool, [0], 50),
    {ok, Req} = nhttpc:url(get, url(Config, <<"/sse?events=2">>)),
    {ok, #{status := 200, body := Body}} = nhttpc:request(Req, #{via => {pool, Pool}}),
    {ok, Decoded, _} = nhttpc_sse:decode(Body, nhttpc_sse:new()),
    ?assertEqual(ticks(1, 2), Decoded),
    ?assertEqual([Conn], pool_connections(Pool)),
    ok = nhttpc:stop(Pool).

open(Config, Path, Opts) ->
    {ok, Req0} = nhttpc:url(get, url(Config, Path)),
    Req = Req0#{
        headers => [
            {<<"accept">>, <<"text/event-stream">>},
            {<<"accept-encoding">>, <<"identity">>}
        ]
    },
    StreamOpts = maps:merge(
        #{max_response_size => infinity, tls => #{verify => verify_none}},
        Opts
    ),
    {ok, H} = nhttpc:stream(Req, StreamOpts),
    receive
        {nhttpc, H, {headers, 200, Headers}} ->
            ?assert(nhttpc_sse:is_event_stream(Headers)),
            H
    after ?WAIT_MS -> ct:fail(no_headers)
    end.

collect(H) ->
    collect(H, nhttpc_sse:new(), []).

collect(H, D0, Acc) ->
    receive
        {nhttpc, H, {data, <<>>, _}} ->
            collect(H, D0, Acc);
        {nhttpc, H, {data, Chunk, _}} ->
            {ok, Items, D} = nhttpc_sse:decode(Chunk, D0),
            ok = nhttpc:consume(H, byte_size(Chunk)),
            collect(H, D, [Items | Acc]);
        {nhttpc, H, {pause, _}} ->
            collect(H, D0, Acc);
        {nhttpc, H, {resume, _}} ->
            collect(H, D0, Acc);
        {nhttpc, H, {done, _} = Done} ->
            {Done, lists:append(lists:reverse(Acc)), D0};
        {nhttpc, H, {error, _} = Error} ->
            {Error, lists:append(lists:reverse(Acc)), D0}
    after ?WAIT_MS -> ct:fail(stream_stalled)
    end.

take(_H, D, N, Acc) when length(Acc) >= N ->
    {lists:sublist(Acc, N), D};
take(H, D0, N, Acc) ->
    receive
        {nhttpc, H, {data, Chunk, more}} ->
            {ok, Items, D} = nhttpc_sse:decode(Chunk, D0),
            ok = nhttpc:consume(H, byte_size(Chunk)),
            take(H, D, N, Acc ++ Items)
    after ?WAIT_MS -> ct:fail(stream_stalled)
    end.

quiet(H) ->
    receive
        {nhttpc, H, Event} -> {unexpected, Event}
    after ?QUIET_MS -> quiet
    end.

ticks(From, To) ->
    [
        ev(
            <<"tick">>,
            <<"event ", (integer_to_binary(N))/binary, "\nsecond line">>,
            integer_to_binary(N)
        )
     || N <- lists:seq(From, To)
    ].

start_pool(Pool, Config) ->
    {ok, Sup} = nhttpc:start_link(Pool, #{
        host => <<"127.0.0.1">>,
        port => proplists:get_value(port, Config),
        size => 1,
        max_overflow => 0,
        tls => #{verify => verify_none},
        versions => [http2]
    }),
    unlink(Sup),
    wait_connections(Pool, 50).

wait_connections(Pool, 0) ->
    ct:fail({no_pool_connection, Pool});
wait_connections(Pool, Tries) ->
    case pool_connections(Pool) of
        [_] ->
            ok;
        [] ->
            timer:sleep(20),
            wait_connections(Pool, Tries - 1)
    end.

pool_connections(Pool) ->
    [Pid || {Pid, _Slots} <- registry_rows(Pool)].

live_streams(Pool) ->
    [nhttpc_stream_slots:live(Slots) || {_Pid, Slots} <- registry_rows(Pool)].

wait_live_streams(Pool, Expected, 0) ->
    ct:fail({live_streams, Pool, Expected, live_streams(Pool)});
wait_live_streams(Pool, Expected, Tries) ->
    case live_streams(Pool) of
        Expected ->
            ok;
        _ ->
            timer:sleep(20),
            wait_live_streams(Pool, Expected, Tries - 1)
    end.

registry_rows(Pool) ->
    Sup = nhttpc_pool:lookup_sup(Pool),
    [Tab] = [
        T
     || T <- ets:all(), ets:info(T, owner) =:= Sup, ets:info(T, name) =:= nhttpc_registry
    ],
    tuple_to_list(nhttpc_registry:get_multiplexed_conns(Tab)).

base_url(Scheme, Port) ->
    <<Scheme/binary, "://127.0.0.1:", (integer_to_binary(Port))/binary>>.

url(Config, Path) ->
    BaseUrl = proplists:get_value(base_url, Config),
    <<BaseUrl/binary, Path/binary>>.

token() ->
    elements([
        <<"data">>,
        <<"event">>,
        <<"id">>,
        <<"retry">>,
        <<":">>,
        <<" ">>,
        <<"\r">>,
        <<"\n">>,
        <<"\r\n">>,
        <<0>>,
        <<"x">>,
        <<"7">>,
        <<?BOM>>,
        <<16#EF>>,
        <<"data: x\n">>,
        <<"data:\r\n">>,
        <<"event: e\r">>,
        <<"id: 7\n">>,
        <<"retry: 10\n">>,
        <<": keepalive\n">>,
        <<"\n\n">>,
        <<"\r\r">>,
        <<"\r\n\r\n">>
    ]).

octets() ->
    ?LET(
        Parts,
        resize(
            ?MAX_FIELD_PARTS,
            list(
                oneof([byte(), elements([$\r, $\n, <<"\r\n">>, <<"\n\r">>, $\s, $:, 0, <<?BOM>>])])
            )
        ),
        iolist_to_binary(Parts)
    ).

encoder_input() ->
    {oneof([none, id_value()]), oneof([none, type_value()]), octets()}.

type_value() ->
    ?LET(Octets, octets(), without([$\r, $\n], Octets)).

id_value() ->
    ?LET(Octets, octets(), without([$\r, $\n, 0], Octets)).

without(Excluded, Octets) ->
    <<<<C>> || <<C>> <= Octets, not lists:member(C, Excluded)>>.

has_octet(Wanted, Octets) ->
    without(Wanted, Octets) =/= Octets.

encode({none, Type, Data}) ->
    encode_event(Type, Data);
encode({Id, Type, Data}) ->
    {ok, IdField} = nhttp_sse:id(Id),
    [IdField, encode_event(Type, Data)].

encode_event(none, Data) ->
    nhttp_sse:event(Data);
encode_event(Type, Data) ->
    {ok, Event} = nhttp_sse:event(Type, Data),
    Event.

decoded(Events) ->
    lists:mapfoldl(fun decoded/2, <<>>, Events).

decoded({none, Type, Data}, LastId) ->
    {ev(decoded_type(Type), iolist_to_binary(line_ends_to_lf(Data)), LastId), LastId};
decoded({Id, Type, Data}, _LastId) ->
    decoded({none, Type, Data}, Id).

decoded_type(none) -> <<"message">>;
decoded_type(<<>>) -> <<"message">>;
decoded_type(Type) -> Type.

line_ends_to_lf(<<"\r\n", Rest/binary>>) -> [$\n | line_ends_to_lf(Rest)];
line_ends_to_lf(<<$\r, Rest/binary>>) -> [$\n | line_ends_to_lf(Rest)];
line_ends_to_lf(<<C, Rest/binary>>) -> [C | line_ends_to_lf(Rest)];
line_ends_to_lf(<<>>) -> [].

cut(Bin, []) ->
    [Bin];
cut(Bin, [N | Cuts]) when N >= byte_size(Bin) ->
    [Bin | cut(<<>>, Cuts)];
cut(Bin, [N | Cuts]) ->
    <<Piece:N/binary, Rest/binary>> = Bin,
    [Piece | cut(Rest, Cuts)].

check_message(Message, Expected) ->
    check(<<Message/binary, "\n\n\n">>, Expected).

check_message_no_newline(Message, Expected) ->
    check(<<Message/binary, "\n">>, Expected).

check_last_event_id_body(IdValue, ExpectedId) ->
    D = check(
        <<"id: ", IdValue/binary, "\nretry: 200\ndata: hello\n\n">>,
        [{retry, 200}, ev(<<"message">>, <<"hello">>, ExpectedId)]
    ),
    ?assertEqual(ExpectedId, nhttpc_sse:last_event_id(D)).

check(Body, Expected) ->
    {Whole, DWhole} = feed([Body]),
    ?assertEqual(Expected, Whole),
    {ok, Octets, DOctets} = feed_octets(Body, nhttpc_sse:new()),
    ?assertEqual(Expected, Octets),
    ?assertEqual(nhttpc_sse:last_event_id(DWhole), nhttpc_sse:last_event_id(DOctets)),
    DWhole.

feed(Chunks) ->
    {ok, Items, D} = feed_chunks(Chunks, nhttpc_sse:new(), []),
    {Items, D}.

feed_octets(Body, D) ->
    feed_chunks([<<C>> || <<C>> <= Body], D, []).

feed_chunks([], D, Acc) ->
    {ok, lists:append(lists:reverse(Acc)), D};
feed_chunks([Chunk | Chunks], D0, Acc) ->
    case nhttpc_sse:decode(Chunk, D0) of
        {ok, Items, D} -> feed_chunks(Chunks, D, [Items | Acc]);
        {error, _} = Error -> Error
    end.

msg(Data) ->
    ev(<<"message">>, Data, <<>>).

ev(Type, Data, Id) ->
    {event, #{type => Type, data => Data, id => Id}}.
