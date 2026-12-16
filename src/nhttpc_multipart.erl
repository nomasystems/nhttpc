-module(nhttpc_multipart).

-moduledoc """
Builds a `multipart/form-data` request body (RFC 7578) from fields, files
and raw parts.

```erlang
{ok, ContentType, Body} = nhttpc_multipart:form([
    {field, <<"title">>, <<"Report">>},
    {file, <<"report">>, "/data/report.pdf", #{content_type => <<"application/pdf">>}},
    {data, <<"meta">>, <<"{}">>, #{filename => <<"meta.json">>}}
]),
{ok, Resp} = nhttpc:post(Url, Body, #{headers => [{<<"content-type">>, ContentType}]}).
```

## Parts

- `{field, Name, Value}` is a form field. It has no `content-type`. The
  value goes out as given.
- `{file, Name, Path, Opts}` is a file. `filename` defaults to the last
  segment of `Path`.
- `{data, Name, Body, Opts}` is a file part with its octets in memory. It
  has a `filename` only when `Opts` gives one.
- `{part, Headers, Body}` is a part with the header fields of the caller.
  The field names are lowercase.

`content_type` defaults to `application/octet-stream` for a file part and a
data part.

## The body

A form without a file part is iodata. `retry` and redirects work with it on
every path.

A form with a file part is `{stream, Iterator, #{size => Size}}`, so the
request has a `content-length`. See "Streaming uploads" in `nhttpc` for the
paths that take such a body. Pooled HTTP/1.1 and a `oneshot` `stream/2` do
not.

`form/2` reads the size of each file. The iterator reads a file when the
request reaches its part, `chunk_size` octets at a time. It opens the file
for each read and closes it after the read, so a request that stops in the
middle of a file leaves no file open. A file that the iterator cannot read
to its end, or that has another size, stops the request, and the body does
not end:

- `{body_error, {iterator, {file_size_changed, Path}}}`
- `{body_error, {iterator, {file_open, Reason}}}`
- `{body_error, {iterator, {file_read, Reason}}}`

The iterator compares sizes only. Do not write to a file during its upload.
A change that keeps the size can send a mix of the old and the new octets.

## Names and filenames

The `content-disposition` field has the form that browsers send (WHATWG
HTML Section 4.10.22.8). `"`, CR and LF become `%22`, `%0D` and `%0A`, and
no other octet changes. A name or a filename that holds `\` does not read
back as it was sent through a receiver that follows the RFC, because that
receiver reads `\` as an escape. Browsers send the same octets.

## Boundary

The default boundary has 192 random bits. A boundary from `opts/0` must not
occur in the octets of a part. The function does not check that.
""".

-include_lib("kernel/include/file.hrl").

%%%-----------------------------------------------------------------------------
%% EXPORTS - API
%%%-----------------------------------------------------------------------------
-export([
    form/1,
    form/2
]).

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-export_type([
    file_opts/0,
    opts/0,
    part/0
]).

-type part() ::
    {field, Name :: binary(), Value :: iodata()}
    | {file, Name :: binary(), Path :: file:filename_all(), file_opts()}
    | {data, Name :: binary(), Body :: iodata(), file_opts()}
    | {part, nhttp_lib:headers(), Body :: iodata()}.

-type file_opts() :: #{filename => binary(), content_type => binary()}.

-doc "`chunk_size` is the read size of a file part, 65536 octets by default.".
-type opts() :: #{boundary => binary(), chunk_size => pos_integer()}.

-type file_source() :: {file, file:filename_all(), Size :: non_neg_integer()}.

-type source() :: {octets, iodata()} | file_source().

-type reason() :: nhttpc:multipart_reason() | nhttp_multipart:field_error().

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(DEFAULT_CHUNK_SIZE, 65536).
-define(FILE_CONTENT_TYPE, <<"application/octet-stream">>).

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-doc "Build a form with the default options. See `form/2`.".
-spec form([part()]) ->
    {ok, ContentType :: binary(), nhttpc_stream_send:body()} | {error, nhttpc:error()}.
form(Parts) ->
    form(Parts, #{}).

-doc """
Build a form. The result has the value of the `content-type` request field
and the request body. An error is `{multipart_error, Reason}`:

- `no_parts`: the list of parts is empty.
- `invalid_boundary`: the boundary is not 1 to 70 `bchars` (RFC 2046
  Section 5.1.1), or it ends in a space.
- `{invalid_field, FieldName}`: a header field of a part has an octet that
  a field cannot carry.
- `{file, Path, Reason}`: the size of the file is not available. `Reason` is
  `eisdir` for a directory, and `eftype` for another file that is not a
  regular file.
""".
-spec form([part()], opts()) ->
    {ok, ContentType :: binary(), nhttpc_stream_send:body()} | {error, nhttpc:error()}.
form(Parts, #{boundary := Boundary} = Opts) ->
    form(Parts, Boundary, maps:get(chunk_size, Opts, ?DEFAULT_CHUNK_SIZE));
form(Parts, Opts) ->
    form(Parts, Opts#{boundary => nhttp_multipart:new_boundary()}).

%%%-----------------------------------------------------------------------------
%% INTERNAL - FORM
%%%-----------------------------------------------------------------------------
-spec form([part()], binary(), pos_integer()) ->
    {ok, binary(), nhttpc_stream_send:body()} | {error, nhttpc:error()}.
form(Parts, Boundary, ChunkSize) when is_integer(ChunkSize), ChunkSize > 0 ->
    maybe
        {ok, ContentType} ?= content_type(Boundary),
        {ok, Resolved} ?= resolve(Parts, []),
        {ok, Sources} ?= sources(Boundary, first, Resolved, [], []),
        {ok, ContentType, body(Sources, ChunkSize)}
    else
        {error, Reason} -> nhttpc_error:multipart_error(public_reason(Reason))
    end.

-spec body([source(), ...], pos_integer()) -> nhttpc_stream_send:body().
body([{octets, Octets}], _ChunkSize) ->
    Octets;
body(Sources, ChunkSize) ->
    Size = lists:sum([source_size(Source) || Source <- Sources]),
    {stream, iterator(Sources, ChunkSize), #{size => Size}}.

-spec content_type(binary()) -> {ok, binary()} | {error, invalid_boundary}.
content_type(Boundary) ->
    case nhttp_multipart:content_type(<<"form-data">>, Boundary) of
        {ok, ContentType} -> {ok, ContentType};
        {error, invalid_boundary} -> {error, invalid_boundary}
    end.

-spec public_reason(reason()) -> nhttpc:multipart_reason().
public_reason({invalid_field, _Why, FieldName}) -> {invalid_field, FieldName};
public_reason(Reason) -> Reason.

-spec source_size(source()) -> non_neg_integer().
source_size({octets, Octets}) -> iolist_size(Octets);
source_size({file, _Path, Size}) -> Size.

-doc """
The octets of the body in order. The delimiters, the header blocks and the
bodies in memory between two files are one source.
""".
-spec sources(
    binary(), nhttp_multipart:position(), [{nhttp_lib:headers(), source()}], iodata(), [source()]
) ->
    {ok, [source(), ...]} | {error, reason()}.
sources(_Boundary, first, [], _Octets, _Sources) ->
    {error, no_parts};
sources(Boundary, next, [], Octets, Sources) ->
    maybe
        {ok, Close} ?= nhttp_multipart:close(Boundary),
        {ok, lists:reverse(Sources, [{octets, [Octets | Close]}])}
    end;
sources(Boundary, Position, [{Headers, Source} | Parts], Octets, Sources) ->
    maybe
        {ok, Head} ?= nhttp_multipart:part_head(Boundary, Position, Headers),
        case Source of
            {octets, Body} ->
                sources(Boundary, next, Parts, [Octets, Head, Body], Sources);
            {file, _Path, _Size} ->
                sources(Boundary, next, Parts, [], [Source, {octets, [Octets | Head]} | Sources])
        end
    end.

%%%-----------------------------------------------------------------------------
%% INTERNAL - PARTS
%%%-----------------------------------------------------------------------------
-spec resolve([part()], [{nhttp_lib:headers(), source()}]) ->
    {ok, [{nhttp_lib:headers(), source()}]} | {error, reason()}.
resolve([], Acc) ->
    {ok, lists:reverse(Acc)};
resolve([Part | Parts], Acc) ->
    maybe
        {ok, Headers, Source} ?= resolve_part(Part),
        resolve(Parts, [{Headers, Source} | Acc])
    end.

-spec resolve_part(part()) -> {ok, nhttp_lib:headers(), source()} | {error, reason()}.
resolve_part({field, Name, Value}) ->
    maybe
        {ok, Headers} ?= nhttp_form_data:headers(Name, #{}),
        {ok, Headers, {octets, Value}}
    end;
resolve_part({data, Name, Body, Opts}) ->
    maybe
        {ok, Headers} ?= nhttp_form_data:headers(Name, with_content_type(Opts)),
        {ok, Headers, {octets, Body}}
    end;
resolve_part({file, Name, Path, Opts}) ->
    maybe
        {ok, Source} ?= file_source(Path),
        {ok, Filename} ?= filename(Path, Opts),
        {ok, Headers} ?=
            nhttp_form_data:headers(Name, (with_content_type(Opts))#{filename => Filename}),
        {ok, Headers, Source}
    end;
resolve_part({part, Headers, Body}) ->
    {ok, Headers, {octets, Body}}.

-spec file_source(file:filename_all()) -> {ok, file_source()} | {error, reason()}.
file_source(Path) ->
    case file:read_file_info(Path, [raw, {time, posix}]) of
        {ok, #file_info{type = regular, size = Size}} when is_integer(Size) ->
            {ok, {file, Path, Size}};
        {ok, #file_info{type = directory}} ->
            {error, {file, Path, eisdir}};
        {ok, #file_info{}} ->
            {error, {file, Path, eftype}};
        {error, Reason} ->
            {error, {file, Path, Reason}}
    end.

-spec filename(file:filename_all(), file_opts()) -> {ok, binary()} | {error, reason()}.
filename(_Path, #{filename := Filename}) ->
    {ok, Filename};
filename(Path, #{}) ->
    case filename:basename(Path) of
        Filename when is_binary(Filename) ->
            {ok, Filename};
        Chars ->
            case unicode:characters_to_binary(Chars) of
                Filename when is_binary(Filename) -> {ok, Filename};
                {_Error, _Encoded, _Rest} -> {error, {file, Path, badarg}}
            end
    end.

-spec with_content_type(file_opts()) -> file_opts().
with_content_type(Opts) ->
    maps:merge(#{content_type => ?FILE_CONTENT_TYPE}, Opts).

%%%-----------------------------------------------------------------------------
%% INTERNAL - ITERATOR
%%%-----------------------------------------------------------------------------
-spec iterator([source()], pos_integer()) -> nhttpc_stream_send:stream_iterator().
iterator([], _ChunkSize) ->
    fun() -> fin end;
iterator([{octets, Octets} | Sources], ChunkSize) ->
    fun() -> {ok, Octets, iterator(Sources, ChunkSize)} end;
iterator([{file, Path, Size} | Sources], ChunkSize) ->
    Next = iterator(Sources, ChunkSize),
    fun() -> file_chunk(Path, 0, Size, ChunkSize, Next) end.

-doc """
The chunk of the file at `Offset`, with `Left` octets to go. The read of the
last chunk asks for one octet more than the file had, so a file that grew
fails before its last chunk goes out. An empty file gives no chunk.
""".
-spec file_chunk(
    file:filename_all(),
    non_neg_integer(),
    non_neg_integer(),
    pos_integer(),
    nhttpc_stream_send:stream_iterator()
) -> nhttpc_stream_send:stream_chunk().
file_chunk(Path, Offset, Left, ChunkSize, Next) when Left > ChunkSize ->
    case read(Path, Offset, ChunkSize) of
        {ok, Chunk} when byte_size(Chunk) =:= ChunkSize ->
            Rest = fun() ->
                file_chunk(Path, Offset + ChunkSize, Left - ChunkSize, ChunkSize, Next)
            end,
            {ok, Chunk, Rest};
        Other ->
            stop(Path, Other)
    end;
file_chunk(Path, Offset, Left, _ChunkSize, Next) ->
    case read(Path, Offset, Left + 1) of
        eof when Left =:= 0 -> Next();
        {ok, Chunk} when byte_size(Chunk) =:= Left -> {ok, Chunk, Next};
        Other -> stop(Path, Other)
    end.

-spec stop(file:filename_all(), {ok, binary()} | eof | {error, nhttpc:body_reason()}) ->
    {error, nhttpc:body_reason()}.
stop(_Path, {error, Reason}) -> {error, Reason};
stop(Path, eof) -> {error, {file_size_changed, Path}};
stop(Path, {ok, _Chunk}) -> {error, {file_size_changed, Path}}.

-doc """
Read from a file that is open only for this call. OTP closes a raw file
when its owner exits, not when the owner drops it, and the process that
runs the iterator can outlive a request that stopped.
""".
-spec read(file:filename_all(), non_neg_integer(), pos_integer()) ->
    {ok, binary()} | eof | {error, nhttpc:body_reason()}.
read(Path, Offset, Length) ->
    case file:open(Path, [read, raw, binary]) of
        {ok, Fd} ->
            Result = file:pread(Fd, Offset, Length),
            read_result(Result, file:close(Fd));
        {error, Reason} ->
            {error, {file_open, Reason}}
    end.

-spec read_result(
    {ok, binary()} | eof | {error, nhttpc:file_reason()}, ok | {error, nhttpc:file_reason()}
) ->
    {ok, binary()} | eof | {error, nhttpc:body_reason()}.
read_result({error, Reason}, _Closed) -> {error, {file_read, Reason}};
read_result(_Result, {error, Reason}) -> {error, {file_read, Reason}};
read_result(Result, ok) -> Result.
